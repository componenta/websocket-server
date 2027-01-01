<?php

declare(strict_types=1);

use Componenta\Clock\MonotonicClock;
use Componenta\WebSocket\Application\Error\WebSocketErrorContextFactory;
use Componenta\WebSocket\Application\Error\WebSocketErrorContextInterface;
use Componenta\WebSocket\Application\Error\WebSocketErrorPhase;
use Componenta\WebSocket\Application\SafeWebSocketApplicationInvoker;
use Componenta\WebSocket\Application\WebSocketApplicationInterface;
use Componenta\WebSocket\Config\WebSocketOptions;
use Componenta\WebSocket\Config\WebSocketOptionsInterface;
use Componenta\WebSocket\Connection\ConnectionFactory;
use Componenta\WebSocket\Connection\ConnectionInterface;
use Componenta\WebSocket\Connection\ConnectionState;
use Componenta\WebSocket\Connection\PendingConnectionFactory;
use Componenta\WebSocket\Connection\PendingConnectionFactoryInterface;
use Componenta\WebSocket\Loop\RevoltEventLoop;
use Componenta\WebSocket\Protocol\CloseCode;
use Componenta\WebSocket\Protocol\CloseInfo;
use Componenta\WebSocket\Protocol\CloseInitiator;
use Componenta\WebSocket\Protocol\Frame;
use Componenta\WebSocket\Protocol\FrameCodec;
use Componenta\WebSocket\Protocol\FrameCodecInterface;
use Componenta\WebSocket\Protocol\Handshake\Handshake;
use Componenta\WebSocket\Protocol\Message;
use Componenta\WebSocket\Protocol\MessageAssemblerFactory;
use Componenta\WebSocket\Protocol\Opcode;
use Componenta\WebSocket\Socket\SocketListenerFactoryInterface;
use Componenta\WebSocket\Socket\SocketListenerInterface;
use Componenta\WebSocket\Socket\SocketReadResult;
use Componenta\WebSocket\Socket\SocketReadStatus;
use Componenta\WebSocket\Socket\StreamSocket;
use Componenta\WebSocket\Socket\StreamSocketInterface;
use Componenta\WebSocket\Socket\StreamSocketListener;
use Componenta\WebSocket\Transport\Server;
use PHPUnit\Framework\MockObject\Runtime\PropertyHook;
use Revolt\EventLoop;
use Revolt\EventLoop\Suspension;

function suspendRevoltHandler(?Suspension &$waiting): void
{
    $waiting = EventLoop::getSuspension();
    try {
        $waiting->suspend();
    } finally {
        $waiting = null;
    }
}

/** @template T @param Closure(): (T|null) $result @return T */
function awaitRevoltTestResult(Closure $result): mixed
{
    $deadline = hrtime(true) + 1_500_000_000;
    while (($value = $result()) === null) {
        if (hrtime(true) >= $deadline) {
            throw new RuntimeException('Timed out waiting for the Revolt WebSocket test.');
        }
        $wait = EventLoop::getSuspension();
        EventLoop::delay(0.002, $wait->resume(...));
        $wait->suspend();
    }

    return $value;
}

final class RevoltTestPeer
{
    private readonly StreamSocket $socket;
    private readonly FrameCodec $codec;
    private string $buffer = '';

    public function __construct(string $address, string $peer)
    {
        $stream = stream_socket_client('tcp://' . $address, timeout: 1.0);
        $this->socket = new StreamSocket($stream, $address);
        $this->codec = new FrameCodec();
        $this->socket->write("GET /ws?{$peer} HTTP/1.1\r\nHost: {$address}\r\nConnection: Upgrade\r\n"
            . "Upgrade: websocket\r\nSec-WebSocket-Version: 13\r\n"
            . "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n");
    }

    public function awaitUpgrade(): void
    {
        $response = awaitRevoltTestResult(function (): ?string {
            $this->buffer .= $this->socket->read(8192)->bytes;
            $end = strpos($this->buffer, "\r\n\r\n");
            if ($end === false) {
                return null;
            }
            $response = substr($this->buffer, 0, $end + 4);
            $this->buffer = substr($this->buffer, $end + 4);
            return $response;
        });
        expect($response)->toStartWith('HTTP/1.1 101 ');
    }

    public function send(Opcode $opcode, string $payload): void
    {
        $this->socket->write($this->codec->encode(new Frame($opcode, $payload), masked: true));
    }

    public function awaitFrame(): Frame
    {
        return awaitRevoltTestResult(function (): ?Frame {
            $read = $this->socket->read(8192);
            $this->buffer .= $read->bytes;
            $frame = $this->codec->decode($this->buffer, expectMasked: false);
            if ($frame === null && in_array($read->status, [SocketReadStatus::CLOSED, SocketReadStatus::ERROR], true)) {
                throw new RuntimeException('Peer closed before the expected frame arrived.');
            }
            return $frame;
        });
    }

    public function close(): void
    {
        $this->socket->close();
    }
}

/** @return array{Server, string} */
function revoltTestServer(
    WebSocketOptions $options,
    FrameCodecInterface $codec = new FrameCodec(),
    ?PendingConnectionFactoryInterface $pending = null,
): array {
    $stream = stream_socket_server('tcp://127.0.0.1:0');
    $address = stream_socket_get_name($stream, false);
    $factory = new class(new StreamSocketListener($stream)) implements SocketListenerFactoryInterface {
        public function __construct(private readonly SocketListenerInterface $listener) {}

        public function listen(WebSocketOptionsInterface $options): SocketListenerInterface
        {
            return $this->listener;
        }
    };
    $clock = new MonotonicClock();
    $errors = new WebSocketErrorContextFactory();
    $server = new Server(
        $options, $factory, new RevoltEventLoop($clock), new Handshake($options),
        new ConnectionFactory($codec, $options, new MessageAssemblerFactory()),
        $pending ?? new PendingConnectionFactory($clock), new SafeWebSocketApplicationInvoker($errors), $errors, $clock,
    );

    return [$server, $address];
}

final class RevoltTestApplication implements WebSocketApplicationInterface
{
    public array $closed = [];
    public array $errors = [];

    public function __construct(
        private readonly ?Closure $onConnect = null,
        private readonly ?Closure $onMessage = null,
        private readonly ?Closure $onDisconnect = null,
        private readonly ?Closure $onFailure = null,
    ) {}

    public function connected(ConnectionInterface $connection): void
    {
        $this->onConnect?->__invoke($connection);
    }

    public function received(ConnectionInterface $connection, Message $message): void
    {
        $this->onMessage?->__invoke($connection, $message);
    }

    public function disconnected(ConnectionInterface $connection, CloseInfo $close): void
    {
        $this->closed[$connection->request->target][] = $close;
        $this->onDisconnect?->__invoke($connection);
    }

    public function failed(WebSocketErrorContextInterface $context): void
    {
        $this->errors[] = $context;
        $this->onFailure?->__invoke($context);
    }
}

it('keeps client input ordered across Fiber suspension while another client echoes', function (bool $onConnect, bool $throws) {
    [$server, $address] = revoltTestServer(new WebSocketOptions(heartbeatIntervalMs: 0, shutdownDrainTimeoutMs: 0));
    $waiting = null;
    $messages = [];
    $suspend = static function () use (&$waiting): void { suspendRevoltHandler($waiting); };
    $app = new RevoltTestApplication(
        static function (ConnectionInterface $connection) use ($onConnect, $suspend): void {
            if ($onConnect && $connection->request->target === '/ws?a') {
                $suspend();
            }
        },
        static function (ConnectionInterface $connection, Message $message) use (&$messages, $onConnect, $throws, $suspend): void {
            $messages[] = $message->payload;
            $connection->sendText('echo:' . $message->payload);
            if (!$onConnect && $message->payload === 'a1') {
                $suspend();
                if ($throws) {
                    throw new RuntimeException('application failed');
                }
            }
        },
    );
    EventLoop::defer(static fn () => $server->run($app));
    $a = $b = null;
    try {
        $a = new RevoltTestPeer($address, 'a');
        $a->awaitUpgrade();
        $a->send(Opcode::TEXT, 'a1');
        awaitRevoltTestResult(static function () use (&$waiting) { return $waiting; });
        $a->send(Opcode::TEXT, 'a2');

        $b = new RevoltTestPeer($address, 'b');
        $b->awaitUpgrade();
        $b->send(Opcode::TEXT, 'b');
        expect($b->awaitFrame()->payload)->toBe('echo:b')
            ->and($messages)->toBe($onConnect ? ['b'] : ['a1', 'b']);

        $resume = $waiting;
        $waiting = null;
        $resume->resume();
        expect($a->awaitFrame()->payload)->toBe('echo:a1');
        $next = $a->awaitFrame();
        if ($throws) {
            expect($next->opcode)->toBe(Opcode::CLOSE)
                ->and(unpack('n', $next->payload)[1])->toBe(1011)
                ->and($messages)->toBe(['a1', 'b'])
                ->and($app->errors[0]->error->getMessage())->toBe('application failed');
        } else {
            expect($next->payload)->toBe('echo:a2')
                ->and($messages)->toBe($onConnect ? ['b', 'a1', 'a2'] : ['a1', 'b', 'a2'])
                ->and($app->errors)->toBe([]);
        }
    } finally {
        $waiting?->resume();
        $server->stop();
        $a?->close();
        $b?->close();
        EventLoop::run();
    }
})->with([
    'connected suspends' => [true, false],
    'received suspends with a queued reply' => [false, false],
    'received suspends and throws' => [false, true],
]);

it('releases closed peers and loop registrations across repeated handler suspensions', function (): void {
    $initial = EventLoop::getIdentifiers();
    [$server, $address] = revoltTestServer(new WebSocketOptions(
        maxConnections: 1, heartbeatIntervalMs: 0, shutdownDrainTimeoutMs: 0,
    ));
    $handles = [];
    $pending = 0;
    $app = new RevoltTestApplication(
        onConnect: static function (ConnectionInterface $connection) use (&$handles): void {
            $handles[] = WeakReference::create($connection);
        },
        onMessage: static function (ConnectionInterface $connection, Message $message) use (&$pending): void {
            ++$pending;
            try {
                $resume = EventLoop::getSuspension();
                EventLoop::defer($resume->resume(...));
                $resume->suspend();
                $connection->send($message);
            } finally {
                --$pending;
            }
        },
    );
    EventLoop::defer(static fn () => $server->run($app));
    $peer = null;
    try {
        for ($i = 0; $i < 12; ++$i) {
            $peer = new RevoltTestPeer($address, (string) $i);
            $peer->awaitUpgrade();
            for ($n = 0; $n < 3; ++$n) {
                $peer->send(Opcode::TEXT, "$i/$n");
                expect($peer->awaitFrame()->payload)->toBe("$i/$n");
            }
            $peer->send(Opcode::CLOSE, '');
            expect($peer->awaitFrame()->opcode)->toBe(Opcode::CLOSE);
            $peer->close();
            expect($app->closed["/ws?$i"])->toHaveCount(1)
                ->and($pending)->toBe(0);
        }
        expect($app->errors)->toBe([])
            ->and($handles)->toHaveCount(12);
        foreach ($handles as $handle) {
            expect($handle->get())->toBeNull();
        }
    } finally {
        $server->stop();
        $peer?->close();
        EventLoop::run();
    }
    expect(EventLoop::getIdentifiers())->toBe($initial);
});

it('keeps a suspended handler alive while another peer misses its heartbeat', function (bool $onConnect): void {
    [$server, $address] = revoltTestServer(new WebSocketOptions(
        heartbeatIntervalMs: 20, pongTimeoutMs: 150, shutdownDrainTimeoutMs: 0,
    ));
    $waiting = null;
    $suspend = static function (ConnectionInterface $connection) use (&$waiting): void {
        if ($connection->request->target === '/ws?busy') {
            suspendRevoltHandler($waiting);
            $connection->sendText('resumed');
        }
    };
    $app = new RevoltTestApplication(
        onConnect: $onConnect ? $suspend : null,
        onMessage: $onConnect ? null : $suspend,
    );
    EventLoop::defer(static fn () => $server->run($app));
    $busy = $silent = null;
    try {
        $busy = new RevoltTestPeer($address, 'busy');
        $busy->awaitUpgrade();
        if (!$onConnect) {
            $ping = $busy->awaitFrame();
            expect($ping->opcode)->toBe(Opcode::PING);
            $busy->send(Opcode::TEXT, 'work');
        }
        awaitRevoltTestResult(static function () use (&$waiting) { return $waiting; });
        if (!$onConnect) {
            // The Pong is on the wire, but the handler still owns the decoder.
            $busy->send(Opcode::PONG, $ping->payload);
        }

        $silent = new RevoltTestPeer($address, 'silent');
        $silent->awaitUpgrade();
        expect($silent->awaitFrame()->opcode)->toBe(Opcode::PING);
        $timeout = awaitRevoltTestResult(static fn () => $app->closed['/ws?silent'][0] ?? null);
        expect($timeout->reason)->toBe('WebSocket pong timeout.')
            ->and($app->closed)->not->toHaveKey('/ws?busy');

        $resume = $waiting;
        $waiting = null;
        $resume->resume();
        expect($busy->awaitFrame()->payload)->toBe('resumed')
            ->and($busy->awaitFrame()->opcode)->toBe(Opcode::PING)
            ->and($app->errors)->toBe([]);
    } finally {
        $waiting?->resume();
        $server->stop();
        $busy?->close();
        $silent?->close();
        EventLoop::run();
    }
})->with(['connected' => true, 'received with an outstanding Ping' => false]);

it('continues heartbeats when a timed out peer suspends in disconnected', function (): void {
    [$server, $address] = revoltTestServer(new WebSocketOptions(
        heartbeatIntervalMs: 20, pongTimeoutMs: 100, shutdownDrainTimeoutMs: 0,
    ));
    $waiting = null;
    $app = new RevoltTestApplication(
        onDisconnect: static function (ConnectionInterface $connection) use (&$waiting): void {
            if ($connection->request->target === '/ws?first') {
                suspendRevoltHandler($waiting);
            }
        },
    );
    EventLoop::defer(static fn () => $server->run($app));
    $first = $second = null;
    try {
        $first = new RevoltTestPeer($address, 'first');
        $first->awaitUpgrade();
        expect($first->awaitFrame()->opcode)->toBe(Opcode::PING);
        awaitRevoltTestResult(static function () use (&$waiting) { return $waiting; });

        $second = new RevoltTestPeer($address, 'second');
        $second->awaitUpgrade();
        expect($second->awaitFrame()->opcode)->toBe(Opcode::PING);
        $timeout = awaitRevoltTestResult(static fn () => $app->closed['/ws?second'][0] ?? null);
        expect($timeout->reason)->toBe('WebSocket pong timeout.')
            ->and($app->closed['/ws?first'])->toHaveCount(1)
            ->and($app->errors)->toBe([]);
    } finally {
        $waiting?->resume();
        $server->stop();
        $first?->close();
        $second?->close();
        EventLoop::run();
    }
});

function revoltFailingRead(Closure $createStub, SocketReadResult|Throwable|null &$readFailure): PendingConnectionFactoryInterface
{
    $factory = new PendingConnectionFactory(new MonotonicClock());
    $pending = $createStub(PendingConnectionFactoryInterface::class);
    $pending->method('create')->willReturnCallback(static function (StreamSocketInterface $socket) use ($createStub, $factory, &$readFailure) {
        if ($readFailure !== null) {
            return $factory->create($socket);
        }
        $first = $createStub(StreamSocketInterface::class);
        foreach (['resource', 'remoteAddress', 'id'] as $name) {
            $first->method(PropertyHook::get($name))->willReturn($socket->$name);
        }
        $first->method('write')->willReturnCallback($socket->write(...));
        $first->method('close')->willReturnCallback($socket->close(...));
        $first->method('read')->willReturnCallback(static function (int $limit) use ($socket, &$readFailure) {
            if ($readFailure instanceof Throwable) {
                throw $readFailure;
            }
            return $readFailure ?? $socket->read($limit);
        });
        return $factory->create($first);
    });
    return $pending;
}

it('retires a failed socket read before its reporter suspends and admits the next client', function (bool $throws): void {
    $failure = new RuntimeException('Read failed.');
    $readFailure = null;
    [$server, $address] = revoltTestServer(new WebSocketOptions(
        maxConnections: 1, heartbeatIntervalMs: 0, shutdownDrainTimeoutMs: 0,
    ), pending: revoltFailingRead($this->createStub(...), $readFailure));
    $waiting = null;
    $app = new RevoltTestApplication(
        onMessage: static fn (ConnectionInterface $connection, Message $message) => $connection->send($message),
        onFailure: static function () use (&$waiting): void { suspendRevoltHandler($waiting); },
    );
    EventLoop::defer(static fn () => $server->run($app));
    $first = $second = null;
    try {
        $first = new RevoltTestPeer($address, 'first');
        $first->awaitUpgrade();
        $readFailure = $throws ? $failure : new SocketReadResult(SocketReadStatus::ERROR, reason: 'Read failed.');
        $first->send(Opcode::TEXT, 'trigger read');
        awaitRevoltTestResult(static function () use (&$waiting) { return $waiting; });

        $second = new RevoltTestPeer($address, 'second');
        $second->awaitUpgrade();
        $second->send(Opcode::TEXT, 'still here');
        expect($second->awaitFrame()->payload)->toBe('still here');

        $error = $app->errors[0];
        expect($error->phase)->toBe(WebSocketErrorPhase::READ)
            ->and($error->connection->state)->toBe(ConnectionState::CLOSED)
            ->and($error->connection->sendText('late')->accepted)->toBeFalse()
            ->and($error->error->getMessage())->toBe('Read failed.');
        if ($throws) {
            expect($error->error)->toBe($failure);
        }
    } finally {
        $waiting?->resume();
        $server->stop();
        $first?->close();
        $second?->close();
        EventLoop::run();
    }
    expect($app->errors)->toHaveCount(1)
        ->and($app->closed['/ws?first'])->toHaveCount(1);
})->with(['typed read error' => false, 'thrown read error' => true]);

it('preserves a shutdown read failure when its reporter outlives the drain deadline', function (): void {
    $readFailure = null;
    [$server, $address] = revoltTestServer(new WebSocketOptions(
        heartbeatIntervalMs: 0, shutdownDrainTimeoutMs: 175,
    ), pending: revoltFailingRead($this->createStub(...), $readFailure));
    $waiting = null;
    $returned = false;
    $app = new RevoltTestApplication(
        onFailure: static function () use (&$waiting): void { suspendRevoltHandler($waiting); },
    );
    EventLoop::defer(static function () use ($server, $app, &$returned): void {
        $server->run($app);
        $returned = true;
    });
    $peer = null;
    try {
        $peer = new RevoltTestPeer($address, 'drain');
        $peer->awaitUpgrade();
        $server->stop();
        $close = $peer->awaitFrame();
        expect($close->opcode)->toBe(Opcode::CLOSE);
        $readFailure = new SocketReadResult(SocketReadStatus::ERROR, reason: 'Shutdown read failed.');
        $peer->send(Opcode::CLOSE, $close->payload);
        awaitRevoltTestResult(static function () use (&$waiting) { return $waiting; });
        awaitRevoltTestResult(static function () use (&$returned): ?bool { return $returned ?: null; });
        expect($app->errors)->toHaveCount(1)
            ->and($app->errors[0]->phase)->toBe(WebSocketErrorPhase::SHUTDOWN)
            ->and($app->errors[0]->connection->closeInfo->initiator)->toBe(CloseInitiator::TRANSPORT);
    } finally {
        $waiting?->resume();
        $server->stop();
        $peer?->close();
        EventLoop::run();
    }
    expect($app->closed['/ws?drain'])->toHaveCount(1)
        ->and($app->closed['/ws?drain'][0]->reason)->toBe('Shutdown read failed.');
});

it('sends an error Close on a writable stream while the reporter is suspended', function (
    string $stage, int $code, WebSocketErrorPhase $phase,
): void {
    [$server, $address] = revoltTestServer(new WebSocketOptions(
        maxOutgoingBufferSize: 32, heartbeatIntervalMs: 0, closeHandshakeTimeoutMs: 150, shutdownDrainTimeoutMs: 0,
    ));
    $waiting = null;
    $failure = static fn () => throw new RuntimeException('Handler failed.');
    $app = new RevoltTestApplication(
        onConnect: $stage === 'connected' ? $failure : null,
        onMessage: $stage === 'received' ? $failure : null,
        onFailure: static function () use (&$waiting): void { suspendRevoltHandler($waiting); },
    );
    EventLoop::defer(static fn () => $server->run($app));
    $peer = null;
    try {
        $peer = new RevoltTestPeer($address, 'bad');
        $peer->awaitUpgrade();
        if ($stage === 'Pong overflow') {
            $peer->send(Opcode::PING, str_repeat('p', 32));
        } elseif ($stage !== 'connected') {
            $peer->send(Opcode::TEXT, $stage === 'received' ? 'message' : "\x80");
        }
        awaitRevoltTestResult(static function () use (&$waiting) { return $waiting; });
        $close = $peer->awaitFrame();
        expect($close->opcode)->toBe(Opcode::CLOSE)
            ->and(unpack('n', $close->payload)[1])->toBe($code)
            ->and($app->errors[0]->phase)->toBe($phase);
    } finally {
        $waiting?->resume();
        $server->stop();
        $peer?->close();
        EventLoop::run();
    }
    expect($app->errors)->toHaveCount(1)
        ->and($app->closed['/ws?bad'])->toHaveCount(1);
})->with([
    ['invalid text', CloseCode::INVALID_PAYLOAD_DATA, WebSocketErrorPhase::READ],
    ['Pong overflow', CloseCode::INTERNAL_ERROR, WebSocketErrorPhase::READ],
    ['connected', CloseCode::INTERNAL_ERROR, WebSocketErrorPhase::APPLICATION],
    ['received', CloseCode::INTERNAL_ERROR, WebSocketErrorPhase::APPLICATION],
]);

it('isolates a failed control write before suspending its error reporter', function (bool $ping): void {
    $failure = new RuntimeException('Control frame encoder failed.');
    $codec = $this->createStub(FrameCodecInterface::class);
    $codec->method('encodedSize')->willThrowException($failure);
    [$server, $address] = revoltTestServer(new WebSocketOptions(
        heartbeatIntervalMs: $ping ? 20 : 0, idleTimeoutMs: $ping ? 0 : 20, shutdownDrainTimeoutMs: 0,
    ), $codec);
    $waiting = null;
    $app = new RevoltTestApplication(
        onFailure: static function () use (&$waiting): void {
            if ($waiting === null) {
                suspendRevoltHandler($waiting);
            }
        },
    );
    EventLoop::defer(static fn () => $server->run($app));
    $first = $second = null;
    try {
        $first = new RevoltTestPeer($address, 'first');
        $first->awaitUpgrade();
        awaitRevoltTestResult(static function () use (&$waiting) { return $waiting; });
        $second = new RevoltTestPeer($address, 'second');
        $second->awaitUpgrade();
        awaitRevoltTestResult(static fn () => $app->closed['/ws?second'][0] ?? null);
        expect($app->errors)->toHaveCount(2)
            ->and($app->errors[0]->error)->toBe($failure)
            ->and($app->errors[0]->connection->request->target)->toBe('/ws?first')
            ->and($app->errors[1]->connection->request->target)->toBe('/ws?second');
    } finally {
        $waiting?->resume();
        $server->stop();
        $first?->close();
        $second?->close();
        EventLoop::run();
    }
    expect($app->closed['/ws?first'])->toHaveCount(1);
})->with(['Ping' => true, 'idle Close' => false]);

it('releases all sockets on shutdown even when the first disconnect suspends', function (int $timeout): void {
    [$server, $address] = revoltTestServer(new WebSocketOptions(heartbeatIntervalMs: 0, shutdownDrainTimeoutMs: $timeout));
    $connections = [];
    $waiting = null;
    $returned = false;
    $app = new RevoltTestApplication(
        onConnect: static function (ConnectionInterface $connection) use (&$connections): void {
            $connections[] = $connection;
        },
        onDisconnect: static function (ConnectionInterface $connection) use (&$waiting): void {
            if ($connection->request->target === '/ws?a') {
                suspendRevoltHandler($waiting);
            }
        },
    );
    EventLoop::defer(static function () use ($server, $app, &$returned): void {
        $server->run($app);
        $returned = true;
    });
    $a = $b = null;
    try {
        $a = new RevoltTestPeer($address, 'a');
        $a->awaitUpgrade();
        $b = new RevoltTestPeer($address, 'b');
        $b->awaitUpgrade();
        $server->stop();
        awaitRevoltTestResult(static function () use (&$waiting) { return $waiting; });
        expect(array_column($connections, 'state'))->toBe([ConnectionState::CLOSED, ConnectionState::CLOSED]);
        awaitRevoltTestResult(static function () use (&$returned): ?bool { return $returned ?: null; });
        expect($app->closed['/ws?b'])->toHaveCount(1);
    } finally {
        $waiting?->resume();
        $a?->close();
        $b?->close();
        $server->stop();
        EventLoop::run();
    }
    expect($app->closed['/ws?a'])->toHaveCount(1)
        ->and($app->closed['/ws?b'])->toHaveCount(1)
        ->and($app->errors)->toBe([]);
})->with(['without waiting' => 0, 'unacknowledged closes' => 50]);

it('lets the shared scheduler tick while draining and closes a suspended session once', function (bool $acknowledge) {
    [$server, $address] = revoltTestServer(new WebSocketOptions(heartbeatIntervalMs: 0, shutdownDrainTimeoutMs: 175));
    $returned = false;
    $waiting = null;
    $closedOnResume = null;
    $app = new RevoltTestApplication(
        static fn () => null,
        static function (ConnectionInterface $connection) use (&$waiting, &$closedOnResume): void {
            suspendRevoltHandler($waiting);
            $closedOnResume = !$connection->sendText('late')->accepted;
        },
    );
    EventLoop::defer(static function () use ($server, $app, &$returned): void {
        $server->run($app);
        $returned = true;
    });
    $a = $b = null;
    $ticks = 0;
    $ticker = EventLoop::repeat(0.005, static function () use (&$ticks): void { ++$ticks; });
    try {
        $a = new RevoltTestPeer($address, 'a');
        $a->awaitUpgrade();
        $a->send(Opcode::TEXT, 'suspend');
        awaitRevoltTestResult(static function () use (&$waiting) { return $waiting; });
        $b = new RevoltTestPeer($address, 'b');
        $b->awaitUpgrade();

        $atStop = $ticks;
        $server->stop();
        $server->stop();
        $close = $b->awaitFrame();
        expect($close->opcode)->toBe(Opcode::CLOSE);
        awaitRevoltTestResult(static function () use (&$ticks, $atStop): ?bool {
            return $ticks >= $atStop + 2 ? true : null;
        });
        expect($returned)->toBeFalse();
        if ($acknowledge) {
            $b->send(Opcode::CLOSE, $close->payload);
        }
        awaitRevoltTestResult(static function () use (&$returned): ?bool { return $returned ?: null; });
        $atReturn = $ticks;
        $resume = $waiting;
        $waiting = null;
        $resume->resume();
        awaitRevoltTestResult(static function () use (&$ticks, $atReturn): ?bool { return $ticks > $atReturn ?: null; });
        expect($closedOnResume)->toBeTrue()
            ->and($app->closed['/ws?a'])->toHaveCount(1)
            ->and($app->closed['/ws?a'][0]->clean)->toBeFalse()
            ->and($app->closed['/ws?b'])->toHaveCount(1)
            ->and($app->closed['/ws?b'][0]->clean)->toBe($acknowledge)
            ->and($app->errors)->toBe([]);
    } finally {
        $waiting?->resume();
        $server->stop();
        EventLoop::cancel($ticker);
        $a?->close();
        $b?->close();
        EventLoop::run();
    }
})->with(['acknowledged close' => true, 'slow peer' => false]);
