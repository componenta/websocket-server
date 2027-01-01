<?php

declare(strict_types=1);

use Componenta\Clock\MonotonicClock;
use Componenta\WebSocket\Application\Error\WebSocketErrorContextFactory;
use Componenta\WebSocket\Application\Error\WebSocketErrorContextInterface;
use Componenta\WebSocket\Application\SafeWebSocketApplicationInvoker;
use Componenta\WebSocket\Application\WebSocketApplicationInterface;
use Componenta\WebSocket\Config\WebSocketOptions;
use Componenta\WebSocket\Config\WebSocketOptionsInterface;
use Componenta\WebSocket\Connection\ConnectionFactory;
use Componenta\WebSocket\Connection\ConnectionInterface;
use Componenta\WebSocket\Connection\PendingConnectionFactory;
use Componenta\WebSocket\Loop\RevoltEventLoop;
use Componenta\WebSocket\Protocol\CloseInfo;
use Componenta\WebSocket\Protocol\Frame;
use Componenta\WebSocket\Protocol\FrameCodec;
use Componenta\WebSocket\Protocol\Handshake\Handshake;
use Componenta\WebSocket\Protocol\Message;
use Componenta\WebSocket\Protocol\MessageAssemblerFactory;
use Componenta\WebSocket\Protocol\Opcode;
use Componenta\WebSocket\Socket\SocketListenerFactoryInterface;
use Componenta\WebSocket\Socket\SocketListenerInterface;
use Componenta\WebSocket\Socket\StreamSocket;
use Componenta\WebSocket\Socket\StreamSocketListener;
use Componenta\WebSocket\Transport\Server;
use Revolt\EventLoop;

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
            $this->buffer .= $this->socket->read(8192)->bytes;
            return $this->codec->decode($this->buffer, expectMasked: false);
        });
    }

    public function close(): void
    {
        $this->socket->close();
    }
}

/** @return array{Server, string} */
function revoltTestServer(int $drainTimeoutMs): array
{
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
    $options = new WebSocketOptions(heartbeatIntervalMs: 0, shutdownDrainTimeoutMs: $drainTimeoutMs);
    $errors = new WebSocketErrorContextFactory();
    $server = new Server(
        $options, $factory, new RevoltEventLoop($clock), new Handshake($options),
        new ConnectionFactory(new FrameCodec(), $options, new MessageAssemblerFactory()),
        new PendingConnectionFactory($clock), new SafeWebSocketApplicationInvoker($errors), $errors, $clock,
    );

    return [$server, $address];
}

final class RevoltTestApplication implements WebSocketApplicationInterface
{
    public array $closed = [];
    public array $errors = [];

    public function __construct(private readonly Closure $onConnect, private readonly Closure $onMessage) {}

    public function connected(ConnectionInterface $connection): void
    {
        ($this->onConnect)($connection);
    }

    public function received(ConnectionInterface $connection, Message $message): void
    {
        ($this->onMessage)($connection, $message);
    }

    public function disconnected(ConnectionInterface $connection, CloseInfo $close): void
    {
        $this->closed[$connection->request->target][] = $close;
    }

    public function failed(WebSocketErrorContextInterface $context): void
    {
        $this->errors[] = $context;
    }
}

it('keeps client input ordered across Fiber suspension while another client echoes', function (bool $onConnect, bool $throws) {
    [$server, $address] = revoltTestServer(0);
    $waiting = null;
    $messages = [];
    $suspend = static function () use (&$waiting): void {
        $waiting = EventLoop::getSuspension();
        $waiting->suspend();
        $waiting = null;
    };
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

it('lets the shared scheduler tick while draining and closes a suspended session once', function (bool $acknowledge) {
    [$server, $address] = revoltTestServer(175);
    $returned = false;
    $waiting = null;
    $closedOnResume = null;
    $app = new RevoltTestApplication(
        static fn () => null,
        static function (ConnectionInterface $connection) use (&$waiting, &$closedOnResume): void {
            $waiting = EventLoop::getSuspension();
            $waiting->suspend();
            $waiting = null;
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
