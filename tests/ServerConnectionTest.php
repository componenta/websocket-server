<?php

declare(strict_types=1);

use Componenta\WebSocket\Application\Error\WebSocketErrorContextFactory;
use Componenta\WebSocket\Application\Error\WebSocketErrorContextInterface;
use Componenta\WebSocket\Application\Error\WebSocketErrorPhase;
use Componenta\WebSocket\Application\SafeWebSocketApplicationInvoker;
use Componenta\WebSocket\Application\WebSocketApplicationInterface;
use Componenta\WebSocket\Application\WebSocketApplicationInvokerInterface;
use Componenta\WebSocket\Config\WebSocketOptions;
use Componenta\WebSocket\Connection\ConnectionFactory;
use Componenta\WebSocket\Connection\ConnectionInterface;
use Componenta\WebSocket\Connection\ConnectionState;
use Componenta\WebSocket\Connection\PendingConnectionFactory;
use Componenta\WebSocket\Exception\ProtocolException;
use Componenta\WebSocket\Loop\EventLoopInterface;
use Componenta\WebSocket\Loop\LoopWatcher;
use Componenta\WebSocket\Loop\SelectEventLoop;
use Componenta\WebSocket\Protocol\CloseCode;
use Componenta\WebSocket\Protocol\CloseInfo;
use Componenta\WebSocket\Protocol\Frame;
use Componenta\WebSocket\Protocol\FrameCodec;
use Componenta\WebSocket\Protocol\FrameCodecInterface;
use Componenta\WebSocket\Protocol\Handshake\Handshake;
use Componenta\WebSocket\Protocol\Message;
use Componenta\WebSocket\Protocol\MessageAssemblerFactory;
use Componenta\WebSocket\Protocol\Opcode;
use Componenta\WebSocket\Socket\SocketInterface;
use Componenta\WebSocket\Socket\SocketListenerInterface;
use Componenta\WebSocket\Socket\SocketReadResult;
use Componenta\WebSocket\Socket\SocketReadStatus;
use Componenta\WebSocket\Socket\SocketSelection;
use Componenta\WebSocket\Socket\SocketSelectorInterface;
use Componenta\WebSocket\Socket\SocketWriteResult;
use Componenta\WebSocket\Socket\SocketWriteStatus;
use Componenta\WebSocket\Transport\Server;
use Componenta\WebSocket\Transport\WebSocketServerInterface;

require_once __DIR__ . '/Support/ServerFixtures.php';

describe('WebSocket server', function () {
    it('reports and closes established connections when socket writes fail', function () {
        $clock = new ServerBackpressureClock();
        $options = new WebSocketOptions(path: '/ws', selectTimeoutUsec: 0, shutdownDrainTimeoutMs: 0);
        $socket = new ServerScriptedSocket(
            'client',
            '127.0.0.1:12345',
            [new SocketReadResult(SocketReadStatus::DATA, serverTestHandshake())],
            [
                new SocketWriteResult(SocketWriteStatus::WRITTEN),
                new SocketWriteResult(SocketWriteStatus::ERROR, reason: 'write failed'),
            ],
        );
        $listener = new ServerQueueListener('listener', $socket);
        $server = serverTestRuntime($options, $listener, $clock);
        $application = new ServerRuntimeApplication(sendOnConnected: 'hello', stopOnFailed: true);
        $application->server = $server;

        $server->run($application);

        expect($application->connected)->toBe(1)
            ->and($application->disconnected)->toBe(1)
            ->and($application->errors)->toHaveCount(1)
            ->and($application->errors[0]->phase)->toBe(WebSocketErrorPhase::WRITE)
            ->and($application->lastClose?->reason)->toBe('Unable to write to socket.')
            ->and($socket->closed)->toBeTrue();
    });

    it('reports and closes established connections when socket reads fail', function () {
        $clock = new ServerBackpressureClock();
        $options = new WebSocketOptions(path: '/ws', selectTimeoutUsec: 0, shutdownDrainTimeoutMs: 0);
        $socket = new ServerScriptedSocket(
            'client',
            '127.0.0.1:12345',
            [
                new SocketReadResult(SocketReadStatus::DATA, serverTestHandshake()),
                new SocketReadResult(SocketReadStatus::ERROR, reason: 'read failed'),
            ],
        );
        $listener = new ServerQueueListener('listener', $socket);
        $server = serverTestRuntime($options, $listener, $clock);
        $application = new ServerRuntimeApplication(stopOnDisconnected: true);
        $application->server = $server;

        $server->run($application);

        expect($application->connected)->toBe(1)
            ->and($application->disconnected)->toBe(1)
            ->and($application->errors)->toHaveCount(1)
            ->and($application->errors[0]->phase)->toBe(WebSocketErrorPhase::READ)
            ->and($application->lastClose?->reason)->toBe('read failed')
            ->and($socket->closed)->toBeTrue();
    });

    it('reports protocol errors and writes a protocol close frame', function () {
        $clock = new ServerBackpressureClock();
        $options = new WebSocketOptions(path: '/ws', selectTimeoutUsec: 0, shutdownDrainTimeoutMs: 0);
        $socket = new ServerScriptedSocket(
            'client',
            '127.0.0.1:12345',
            [
                new SocketReadResult(SocketReadStatus::DATA, serverTestHandshake()),
                new SocketReadResult(SocketReadStatus::DATA, serverTestClientFrame(Opcode::TEXT, 'bad', masked: false)),
            ],
        );
        $listener = new ServerQueueListener('listener', $socket);
        $server = serverTestRuntime($options, $listener, $clock);
        $application = new ServerRuntimeApplication(stopOnDisconnected: true);
        $application->server = $server;

        $server->run($application);

        expect($application->connected)->toBe(1)
            ->and($application->disconnected)->toBe(1)
            ->and($application->errors)->toHaveCount(1)
            ->and($application->errors[0]->phase)->toBe(WebSocketErrorPhase::READ)
            ->and($application->lastClose?->code)->toBe(CloseCode::PROTOCOL_ERROR)
            ->and($socket->written)->toContain("\x88")
            ->and($socket->closed)->toBeTrue();
    });

    it('closes established connections when heartbeat pong timeout expires', function () {
        $clock = new ServerBackpressureClock(stepMs: 1);
        $options = new WebSocketOptions(
            path: '/ws',
            heartbeatIntervalMs: 1,
            pongTimeoutMs: 1,
            idleTimeoutMs: 0,
            selectTimeoutUsec: 0,
            shutdownDrainTimeoutMs: 0,
        );
        $socket = new ServerBackpressureSocket(
            'client',
            '127.0.0.1:12345',
            new SocketReadResult(
                SocketReadStatus::DATA,
                serverTestHandshake(),
            ),
        );
        $listener = new ServerBackpressureListener('listener', $socket);
        $server = serverTestRuntime($options, $listener, $clock,
            new SelectEventLoop(new ServerBackpressureSelector(), $clock, $options->selectTimeoutUsec));
        $application = new ServerRuntimeApplication(stopOnDisconnected: true);
        $application->server = $server;

        $server->run($application);

        expect($socket->written)->toContain("\x89\x08")
            ->and($application->connected)->toBe(1)
            ->and($application->disconnected)->toBe(1)
            ->and($application->lastClose?->clean)->toBeFalse()
            ->and($application->lastClose?->reason)->toBe('WebSocket pong timeout.')
            ->and($socket->closed)->toBeTrue();
    });

    it('closes idle established connections with a close frame', function () {
        $clock = new ServerBackpressureClock(stepMs: 1);
        $options = new WebSocketOptions(
            path: '/ws',
            heartbeatIntervalMs: 0,
            pongTimeoutMs: 1,
            idleTimeoutMs: 1,
            selectTimeoutUsec: 0,
            closeHandshakeTimeoutMs: 2,
            shutdownDrainTimeoutMs: 0,
        );
        $socket = new ServerBackpressureSocket(
            'client',
            '127.0.0.1:12345',
            new SocketReadResult(
                SocketReadStatus::DATA,
                serverTestHandshake(),
            ),
        );
        $listener = new ServerBackpressureListener('listener', $socket);
        $server = serverTestRuntime($options, $listener, $clock,
            new SelectEventLoop(new ServerBackpressureSelector(), $clock, $options->selectTimeoutUsec));
        $application = new ServerRuntimeApplication(stopOnDisconnected: true);
        $application->server = $server;

        $server->run($application);

        expect($socket->written)->toContain("\x88")
            ->and($application->connected)->toBe(1)
            ->and($application->disconnected)->toBe(1)
            ->and($application->lastClose?->clean)->toBeFalse()
            ->and($application->lastClose?->reason)->toBe('Idle timeout')
            ->and($socket->closed)->toBeTrue();
    });

    it('writes to another idle connection without waiting for an event on that connection', function () {
        $clock = new ServerBackpressureClock(stepMs: 1);
        $options = new WebSocketOptions(heartbeatIntervalMs: 0, idleTimeoutMs: 0, shutdownDrainTimeoutMs: 0, selectTimeoutUsec: 0);
        $handshake = serverTestHandshake();
        $codec = new FrameCodec();
        $a = new ServerScriptedSocket('a', '127.0.0.1:10001', [
            new SocketReadResult(SocketReadStatus::DATA, $handshake),
            new SocketReadResult(SocketReadStatus::DATA, $codec->encode(new Frame(Opcode::TEXT, 'relay'), true, 'mask')),
        ]);
        $b = new ServerScriptedSocket('b', '127.0.0.1:10002', [
            new SocketReadResult(SocketReadStatus::DATA, $handshake),
        ]);
        $listener = new ServerQueueListener('listener', $a, $b);
        $loop = new SelectEventLoop(new ServerQueueSelector(), $clock, 0);
        $server = serverTestRuntime($options, $listener, $clock, $loop, codec: $codec);
        $application = new class implements WebSocketApplicationInterface {
            public array $connections = [];
            public array $errors = [];
            public function connected(ConnectionInterface $connection): void
            {
                $this->connections[$connection->remoteAddress] = $connection;
            }
            public function received(ConnectionInterface $connection, Message $message): void
            {
                $this->connections['127.0.0.1:10002']->sendText($message->payload);
            }
            public function disconnected(ConnectionInterface $connection, CloseInfo $close): void {}
            public function failed(WebSocketErrorContextInterface $context): void
            {
                $this->errors[] = $context;
            }
        };
        $loop->delay(100, fn () => $server->stop());

        $server->run($application);

        $bytes = substr($b->written, strpos($b->written, "\r\n\r\n") + 4);
        $frame = $codec->decode($bytes, expectMasked: false);
        expect($application->errors)->toBe([])
            ->and($application->connections['127.0.0.1:10002'])->not->toBeInstanceOf(Componenta\WebSocket\Connection\TransportConnectionInterface::class)
            ->and($frame?->opcode)->toBe(Opcode::TEXT)
            ->and($frame?->payload)->toBe('relay');
    });

    it('disconnects a failed application before reporting when its close frame does not fit', function () {
        $clock = new ServerBackpressureClock(stepMs: 1);
        $options = new WebSocketOptions(maxOutgoingBufferSize: 8, heartbeatIntervalMs: 0, closeHandshakeTimeoutMs: 2, selectTimeoutUsec: 0, shutdownDrainTimeoutMs: 0);
        $socket = new ServerScriptedSocket('client', '127.0.0.1:10001', [
            new SocketReadResult(SocketReadStatus::DATA, serverTestHandshake()),
        ]);
        $listener = new ServerQueueListener('listener', $socket);
        $loop = new SelectEventLoop(new ServerQueueSelector(), $clock, 0);
        $server = serverTestRuntime($options, $listener, $clock, $loop);
        $application = new class($server) implements WebSocketApplicationInterface {
            public ?CloseInfo $close = null;
            public array $errors = [];
            public ?bool $lateClose = null;
            public function __construct(private WebSocketServerInterface $server) {}
            public function connected(ConnectionInterface $connection): void
            {
                throw new RuntimeException('application failed');
            }
            public function received(ConnectionInterface $connection, Message $message): void {}
            public function disconnected(ConnectionInterface $connection, CloseInfo $close): void
            {
                $this->close = $close;
                $this->server->stop();
            }
            public function failed(WebSocketErrorContextInterface $context): void
            {
                $this->errors[] = $context;
                $this->lateClose = $context->connection?->close()->accepted;
            }
        };
        $loop->delay(100, fn () => $server->stop());

        $server->run($application);

        expect($application->lateClose)->toBeFalse()
            ->and($application->close?->code)->toBe(CloseCode::ABNORMAL)
            ->and($application->close?->clean)->toBeFalse()
            ->and($application->errors)->toHaveCount(1)
            ->and($application->errors[0]->phase)->toBe(WebSocketErrorPhase::APPLICATION)
            ->and($socket->closed)->toBeTrue();
    });

    it('delivers a message before a later close regardless of TCP read boundaries', function (bool $coalesced) {
        $clock = new ServerBackpressureClock();
        $options = new WebSocketOptions(heartbeatIntervalMs: 0, shutdownDrainTimeoutMs: 0, selectTimeoutUsec: 0);
        $data = serverTestClientFrame(Opcode::TEXT, 'hello');
        $close = serverTestClientFrame(Opcode::CLOSE, pack('n', CloseCode::NORMAL));
        $reads = [new SocketReadResult(SocketReadStatus::DATA, serverTestHandshake())];
        foreach ($coalesced ? [$data . $close] : [$data, $close] as $bytes) {
            $reads[] = new SocketReadResult(SocketReadStatus::DATA, $bytes);
        }
        $socket = new ServerScriptedSocket('client', '127.0.0.1:12345', $reads);
        $loop = new SelectEventLoop(new ServerQueueSelector(), $clock, 0);
        $server = serverTestRuntime($options, new ServerQueueListener('listener', $socket), $clock, $loop);
        $application = new class($server) implements WebSocketApplicationInterface {
            public array $states = [];
            public array $sent = [];
            public array $errors = [];
            public ?CloseInfo $close = null;
            public function __construct(private WebSocketServerInterface $server) {}
            public function connected(ConnectionInterface $connection): void {}
            public function received(ConnectionInterface $connection, Message $message): void
            {
                $this->states[] = $connection->state;
                $this->sent[] = $connection->send($message)->accepted;
            }
            public function disconnected(ConnectionInterface $connection, CloseInfo $close): void
            {
                $this->close = $close;
                $this->server->stop();
            }
            public function failed(WebSocketErrorContextInterface $context): void
            {
                $this->errors[] = $context;
            }
        };
        $loop->delay(100, fn () => $server->stop());

        $server->run($application);

        $wire = substr($socket->written, strpos($socket->written, "\r\n\r\n") + 4);
        $codec = new FrameCodec();
        $message = $codec->decode($wire, expectMasked: false);
        $reply = $codec->decode($wire, expectMasked: false);

        expect($application->states)->toBe([Componenta\WebSocket\Connection\ConnectionState::OPEN])
            ->and($application->sent)->toBe([true])
            ->and($application->errors)->toBe([])
            ->and($application->close?->clean)->toBeTrue()
            ->and($message?->opcode)->toBe(Opcode::TEXT)
            ->and($message?->payload)->toBe('hello')
            ->and($reply?->opcode)->toBe(Opcode::CLOSE)
            ->and($wire)->toBe('');
    })->with([
        'coalesced' => [true],
        'separate reads' => [false],
    ]);

    it('finishes socket cleanup before reporting a failed reader cancellation', function (bool $shutdown) {
        $clock = new ServerBackpressureClock(stepMs: 1);
        $options = new WebSocketOptions(heartbeatIntervalMs: 0, shutdownDrainTimeoutMs: 0);
        $socket = new ServerScriptedSocket('client', 'local', [
            new SocketReadResult(SocketReadStatus::DATA, serverTestHandshake()),
            new SocketReadResult(SocketReadStatus::ERROR, reason: 'Read failed.'),
        ]);
        $delegate = new SelectEventLoop(new ServerQueueSelector(), $clock, 0);
        $loop = $this->createStub(EventLoopInterface::class);
        foreach (['run', 'stop', 'delay'] as $name) {
            $loop->method($name)->willReturnCallback($delegate->$name(...));
        }
        $loop->method('onReadable')->willReturnCallback(static function ($target, callable $callback) use ($delegate, $socket) {
            $watcher = $delegate->onReadable($target, $callback);
            if ($target !== $socket || $socket->written === '') {
                return $watcher;
            }
            return new LoopWatcher($watcher->id, $callback, static function () use ($watcher): void {
                $watcher->cancel();
                throw new RuntimeException('Cancel failed.');
            });
        });
        $server = serverTestRuntime($options, new ServerQueueListener('listener', $socket), $clock, $loop);
        $reports = [];
        $app = $this->createStub(WebSocketApplicationInterface::class);
        if ($shutdown) {
            $app->method('connected')->willReturnCallback($server->stop(...));
        }
        $app->method('failed')->willReturnCallback(static function (WebSocketErrorContextInterface $error) use ($socket, &$reports): void {
            $connection = $error->connection;
            $reports[] = [$error->phase, $socket->closed, $connection->state, $connection->sendText('late')->accepted];
        });
        $delegate->delay(100, $server->stop(...));

        $server->run($app);

        $cancelled = [WebSocketErrorPhase::SHUTDOWN, true, ConnectionState::CLOSED, false];
        expect($reports)->toBe($shutdown ? [$cancelled] : [
            [WebSocketErrorPhase::READ, true, ConnectionState::CLOSED, false], $cancelled,
        ]);
    })->with(['read failure' => false, 'server stop' => true]);

    it('reports the original input error before a synchronous close registration failure', function (string $stage, bool $timer) {
        $clock = new ServerBackpressureClock(stepMs: 1);
        $options = new WebSocketOptions(maxOutgoingBufferSize: 32, heartbeatIntervalMs: 0, shutdownDrainTimeoutMs: 0);
        $input = match ($stage) {
            'protocol' => serverTestClientFrame(Opcode::TEXT, 'bad', masked: false),
            'overflow' => serverTestClientFrame(Opcode::PING, str_repeat('p', 32)),
            default => serverTestClientFrame(Opcode::TEXT, 'hello'),
        };
        $socket = new ServerScriptedSocket('client', 'local', [
            new SocketReadResult(SocketReadStatus::DATA, serverTestHandshake()),
            new SocketReadResult(SocketReadStatus::DATA, $input),
        ], [
            new SocketWriteResult(SocketWriteStatus::WRITTEN),
            new SocketWriteResult(SocketWriteStatus::BLOCKED),
            new SocketWriteResult(SocketWriteStatus::BLOCKED),
        ]);
        $failure = new RuntimeException('Close registration failed.');
        $delegate = new SelectEventLoop(new ServerQueueSelector(), $clock, 0);
        $loop = $this->createStub(EventLoopInterface::class);
        foreach (['run', 'stop', 'onReadable'] as $name) {
            $loop->method($name)->willReturnCallback($delegate->$name(...));
        }
        $loop->method('delay')->willReturnCallback(static function (int $ms, callable $callback) use ($delegate, $options, $failure, $timer) {
            if ($timer && $ms === $options->closeHandshakeTimeoutMs) {
                throw $failure;
            }
            return $delegate->delay($ms, $callback);
        });
        $loop->method('onWritable')->willThrowException($failure);
        $cause = new RuntimeException('Handler failed.');
        $invoker = serverTestApplicationInvoker();
        $app = $this->createStub(WebSocketApplicationInterface::class);
        $phase = WebSocketErrorPhase::READ;
        if ($stage === 'custom') {
            $delegateInvoker = $invoker;
            $invoker = $this->createStub(WebSocketApplicationInvokerInterface::class);
            $invoker->method('connected')->willThrowException($cause);
            $invoker->method('failed')->willReturnCallback($delegateInvoker->failed(...));
            $invoker->method('disconnected')->willReturnCallback($delegateInvoker->disconnected(...));
            $phase = WebSocketErrorPhase::APPLICATION;
        } elseif ($stage === 'connected' || $stage === 'received') {
            $app->method($stage)->willThrowException($cause);
            $phase = WebSocketErrorPhase::APPLICATION;
        }
        $server = serverTestRuntime($options, new ServerQueueListener('listener', $socket), $clock, $loop, invoker: $invoker);
        $events = [];
        $errors = [];
        $app->method('failed')->willReturnCallback(static function ($context) use (&$events, &$errors): void {
            $events[] = $context->phase;
            $errors[] = $context->error;
        });
        $app->method('disconnected')->willReturnCallback(static function () use (&$events, $server): void {
            $events[] = 'disconnected';
            $server->stop();
        });
        $delegate->delay(100, $server->stop(...));

        $server->run($app);

        expect($events)->toBe([$phase, WebSocketErrorPhase::WRITE, 'disconnected'])
            ->and($errors[1])->toBe($failure)
            ->and($socket->closed)->toBeTrue();
        if ($phase === WebSocketErrorPhase::APPLICATION) {
            expect($errors[0])->toBe($cause);
        } else {
            expect($errors[0]->getMessage())->toBe($stage === 'protocol'
                ? 'Client WebSocket frames must be masked.' : 'Unable to queue WebSocket pong frame.');
        }
    })->with(['protocol', 'overflow', 'connected', 'received', 'custom'])
        ->with(['timer' => true, 'writer' => false]);

    it('prevents error callbacks from replacing an input failure with an ordinary close', function (int $code) {
        $clock = new ServerBackpressureClock();
        $options = new WebSocketOptions(maxOutgoingBufferSize: 32, heartbeatIntervalMs: 0,
            closeHandshakeTimeoutMs: 2, shutdownDrainTimeoutMs: 0, selectTimeoutUsec: 0);
        // A 34-byte Pong exceeds this queue, but the internal error Close fits.
        $input = $code === CloseCode::PROTOCOL_ERROR
            ? serverTestClientFrame(Opcode::TEXT, 'bad', masked: false)
            : serverTestClientFrame(Opcode::PING, str_repeat('p', 32));
        $socket = new ServerScriptedSocket('client', '127.0.0.1:12345', [
            new SocketReadResult(SocketReadStatus::DATA, serverTestHandshake()),
            new SocketReadResult(SocketReadStatus::DATA, $input),
        ]);
        $loop = new SelectEventLoop(new ServerQueueSelector(), $clock, 0);
        $server = serverTestRuntime($options, new ServerQueueListener('listener', $socket), $clock, $loop);
        $application = new class($server) implements WebSocketApplicationInterface {
            public array $accepted = [];
            public array $errors = [];
            public ?CloseInfo $close = null;
            public function __construct(private WebSocketServerInterface $server) {}
            public function connected(ConnectionInterface $connection): void {}
            public function received(ConnectionInterface $connection, Message $message): void {}
            public function disconnected(ConnectionInterface $connection, CloseInfo $close): void
            {
                $this->close = $close;
                $this->server->stop();
            }
            public function failed(WebSocketErrorContextInterface $context): void
            {
                $this->errors[] = $context;
                if ($context->connection !== null) {
                    $this->accepted[] = $context->connection->sendText('late')->accepted;
                    $this->accepted[] = $context->connection->close()->accepted;
                }
            }
        };
        $loop->delay(100, fn () => $server->stop());

        $server->run($application);

        $wire = substr($socket->written, strpos($socket->written, "\r\n\r\n") + 4);
        $reply = (new FrameCodec())->decode($wire, expectMasked: false);

        expect($application->accepted)->toBe([false, false])
            ->and($application->errors)->toHaveCount(1)
            ->and($application->errors[0]->phase)->toBe(WebSocketErrorPhase::READ)
            ->and($application->close?->code)->toBe($code)
            ->and($application->close?->clean)->toBeFalse()
            ->and($reply?->opcode)->toBe(Opcode::CLOSE)
            ->and(unpack('n', substr($reply->payload, 0, 2))[1])->toBe($code)
            ->and($wire)->toBe('');
    })->with(['invalid frame' => CloseCode::PROTOCOL_ERROR, 'Pong overflow' => CloseCode::INTERNAL_ERROR]);

    it('isolates a connection that exhausts the shared incoming buffer budget', function () {
        $clock = new ServerBackpressureClock();
        $options = new WebSocketOptions(
            heartbeatIntervalMs: 0, shutdownDrainTimeoutMs: 0, selectTimeoutUsec: 0,
            maxTotalIncomingBufferSize: 24,
        );
        $codec = new FrameCodec();
        $a = new ServerScriptedSocket('a', '127.0.0.1:10001', [
            new SocketReadResult(SocketReadStatus::DATA, serverTestHandshake()),
            new SocketReadResult(SocketReadStatus::DATA, $codec->encode(new Frame(Opcode::BINARY, str_repeat('a', 16), false), true, 'mask')),
            new SocketReadResult(SocketReadStatus::DATA, $codec->encode(new Frame(Opcode::CONTINUATION), true, 'mask')),
        ]);
        $b = new ServerScriptedSocket('b', '127.0.0.1:10002', [
            new SocketReadResult(SocketReadStatus::DATA, serverTestHandshake()),
            new SocketReadResult(SocketReadStatus::DATA, serverTestClientFrame(Opcode::TEXT, 'blocked')),
        ]);
        $loop = new SelectEventLoop(new ServerQueueSelector(), $clock, 0);
        $server = serverTestRuntime($options, new ServerQueueListener('listener', $a, $b), $clock, $loop, codec: $codec);
        $application = new class implements WebSocketApplicationInterface {
            public array $messages = [];
            public array $closes = [];
            public array $errors = [];
            public function connected(ConnectionInterface $connection): void {}
            public function received(ConnectionInterface $connection, Message $message): void
            {
                $this->messages[$connection->remoteAddress] = $message->payload;
            }
            public function disconnected(ConnectionInterface $connection, CloseInfo $close): void
            {
                $this->closes[$connection->remoteAddress] = $close;
            }
            public function failed(WebSocketErrorContextInterface $context): void
            {
                $this->errors[] = $context;
            }
        };
        $loop->delay(100, fn () => $server->stop());

        $server->run($application);

        expect($application->messages)->toBe(['127.0.0.1:10001' => str_repeat('a', 16)])
            ->and($application->closes['127.0.0.1:10002']->code)->toBe(CloseCode::PAYLOAD_TOO_LARGE)
            ->and($application->errors)->toHaveCount(1)
            ->and($application->errors[0]->connection?->remoteAddress)->toBe('127.0.0.1:10002')
            ->and($a->closed)->toBeTrue()
            ->and($b->closed)->toBeTrue();
    });

    it('isolates write watcher registration failure to the target connection', function () {
        $clock = new ServerBackpressureClock(stepMs: 1);
        $options = new WebSocketOptions(heartbeatIntervalMs: 0, shutdownDrainTimeoutMs: 0, selectTimeoutUsec: 0);
        $codec = new FrameCodec();
        $a = new ServerScriptedSocket('a', '127.0.0.1:10001', [
            new SocketReadResult(SocketReadStatus::DATA, serverTestHandshake()),
            new SocketReadResult(SocketReadStatus::DATA, serverTestClientFrame(Opcode::TEXT, 'relay')),
            new SocketReadResult(SocketReadStatus::DATA, serverTestClientFrame(Opcode::TEXT, 'still open')),
        ]);
        $b = new ServerScriptedSocket('b', '127.0.0.1:10002', [
            new SocketReadResult(SocketReadStatus::DATA, serverTestHandshake()),
        ]);
        $loop = new class(new SelectEventLoop(new ServerQueueSelector(), $clock, 0)) implements \Componenta\WebSocket\Loop\EventLoopInterface {
            public function __construct(private readonly SelectEventLoop $delegate) {}
            public function onReadable(SocketInterface|SocketListenerInterface $socket, callable $callback): \Componenta\WebSocket\Loop\LoopWatcherInterface
            {
                return $this->delegate->onReadable($socket, $callback);
            }
            public function onWritable(SocketInterface $socket, callable $callback): \Componenta\WebSocket\Loop\LoopWatcherInterface
            {
                if ($socket->id === 'b') {
                    throw new RuntimeException('Unable to register B writer.');
                }
                return $this->delegate->onWritable($socket, $callback);
            }
            public function delay(int $milliseconds, callable $callback): \Componenta\WebSocket\Loop\LoopTimerInterface
            {
                return $this->delegate->delay($milliseconds, $callback);
            }
            public function defer(callable $callback): void
            {
                $this->delegate->defer($callback);
            }
            public function run(): void
            {
                $this->delegate->run();
            }
            public function stop(): void
            {
                $this->delegate->stop();
            }
        };
        $server = serverTestRuntime($options, new ServerQueueListener('listener', $a, $b), $clock, $loop, codec: $codec);
        $application = new class implements WebSocketApplicationInterface {
            public array $connections = [];
            public array $messages = [];
            public array $errors = [];
            public array $closes = [];
            public ?bool $accepted = null;
            public function connected(ConnectionInterface $connection): void
            {
                $this->connections[$connection->remoteAddress] = $connection;
            }
            public function received(ConnectionInterface $connection, Message $message): void
            {
                $this->messages[] = $message->payload;
                if ($message->payload === 'relay') {
                    $this->accepted = $this->connections['127.0.0.1:10002']->sendText('payload')->accepted;
                }
            }
            public function disconnected(ConnectionInterface $connection, CloseInfo $close): void
            {
                $this->closes[$connection->remoteAddress] = $close;
            }
            public function failed(WebSocketErrorContextInterface $context): void
            {
                $this->errors[] = $context;
            }
        };
        $loop->delay(100, fn () => $server->stop());

        $server->run($application);

        expect($application->messages)->toBe(['relay', 'still open'])
            ->and($application->accepted)->toBeFalse()
            ->and($application->errors)->toHaveCount(1)
            ->and($application->errors[0]->phase)->toBe(WebSocketErrorPhase::WRITE)
            ->and($application->errors[0]->connection?->remoteAddress)->toBe('127.0.0.1:10002')
            ->and($application->closes['127.0.0.1:10002']->code)->toBe(CloseCode::ABNORMAL)
            ->and($application->closes['127.0.0.1:10001']->code)->toBe(CloseCode::GOING_AWAY)
            ->and($a->closed)->toBeTrue()
            ->and($b->closed)->toBeTrue();
    });

    it('preserves a thrown read error and closes only the affected established connection', function () {
        $clock = new ServerBackpressureClock(stepMs: 1);
        $options = new WebSocketOptions(heartbeatIntervalMs: 0, selectTimeoutUsec: 0, shutdownDrainTimeoutMs: 0);
        $failure = new RuntimeException('reading from client failed');
        $broken = new ServerScriptedSocket('broken', 'client-a', [
            new SocketReadResult(SocketReadStatus::DATA, serverTestHandshake()),
            $failure,
        ]);
        $other = new ServerScriptedSocket('other', 'client-b', [
            new SocketReadResult(SocketReadStatus::DATA, serverTestHandshake()),
            new SocketReadResult(SocketReadStatus::DATA, serverTestClientFrame(Opcode::TEXT, 'still connected')),
        ]);
        $listener = new ServerQueueListener('listener', $broken, $other);
        $loop = new SelectEventLoop(new ServerQueueSelector(), $clock, 0);
        $server = serverTestRuntime($options, $listener, $clock, $loop);
        $application = new ServerRuntimeApplication(stopOnReceived: true);
        $application->server = $server;
        $loop->delay(100, fn () => $server->stop());

        $server->run($application);

        expect($application->connected)->toBe(2)
            ->and($application->received)->toBe(1)
            ->and($application->disconnected)->toBe(2)
            ->and($application->errors)->toHaveCount(1)
            ->and($application->errors[0]->phase)->toBe(WebSocketErrorPhase::READ)
            ->and($application->errors[0]->error)->toBe($failure)
            ->and($application->errors[0]->connection?->remoteAddress)->toBe('client-a')
            ->and($broken->closed)->toBeTrue()
            ->and($other->closed)->toBeTrue();
    });

    it('releases the connection when a lifecycle control frame cannot fit in its write queue', function (int $heartbeat, int $idle, string $reason) {
        $clock = new ServerBackpressureClock(stepMs: 1);
        $options = new WebSocketOptions(maxOutgoingBufferSize: 1, heartbeatIntervalMs: $heartbeat,
            idleTimeoutMs: $idle, selectTimeoutUsec: 0, shutdownDrainTimeoutMs: 0);
        $socket = new ServerScriptedSocket('client', 'local', [new SocketReadResult(SocketReadStatus::DATA, serverTestHandshake())]);
        $listener = new ServerQueueListener('listener', $socket);
        $loop = new SelectEventLoop(new ServerQueueSelector(), $clock, 0);
        $server = serverTestRuntime($options, $listener, $clock, $loop);
        $application = new ServerRuntimeApplication(stopOnDisconnected: true);
        $application->server = $server;
        $loop->delay(250, fn () => $server->stop());

        $server->run($application);

        expect($application->connected)->toBe(1)
            ->and($application->disconnected)->toBe(1)
            ->and($application->lastClose?->reason)->toBe($reason)
            ->and($application->errors)->toBe([])
            ->and($socket->written)->toStartWith('HTTP/1.1 101 ')
            ->and($socket->closed)->toBeTrue();
    })->with([
        'ping' => [20, 0, 'Unable to queue WebSocket ping frame.'],
        'idle close' => [0, 20, 'Unable to queue idle timeout close frame.'],
    ]);

    it('reports a control frame encoder failure and cleans up the active session', function (string $stage, array $phases, string $reason) {
        $clock = new ServerBackpressureClock(stepMs: 1);
        $options = new WebSocketOptions(heartbeatIntervalMs: $stage === 'heartbeat' ? 20 : 0,
            idleTimeoutMs: $stage === 'idle' ? 20 : 0, selectTimeoutUsec: 0, shutdownDrainTimeoutMs: 0);
        $writeFailure = new RuntimeException('fixture control frame encoder failure');
        $readFailure = $stage === 'protocol' ? new ProtocolException('fixture decoder protocol failure')
            : new RuntimeException('fixture receive failure');
        $codec = $this->createStub(FrameCodecInterface::class);
        $codec->method('encodedSize')->willThrowException($writeFailure);
        $codec->method('decode')->willThrowException($readFailure);
        $invoker = serverTestApplicationInvoker();
        $applicationFailure = new RuntimeException('fixture application invocation failure');
        if ($stage === 'application') {
            $invoker = $this->createStub(WebSocketApplicationInvokerInterface::class);
            $invoker->method('connected')->willThrowException($applicationFailure);
            $invoker->method('failed')->willReturnCallback(static fn (WebSocketApplicationInterface $app, WebSocketErrorContextInterface $error) => $app->failed($error));
            $invoker->method('disconnected')->willReturnCallback(static fn (WebSocketApplicationInterface $app, ConnectionInterface $connection, CloseInfo $close) => $app->disconnected($connection, $close));
        }
        $reads = [new SocketReadResult(SocketReadStatus::DATA, serverTestHandshake())];
        if ($stage === 'protocol' || $stage === 'receive') {
            $reads[] = new SocketReadResult(SocketReadStatus::DATA, serverTestClientFrame(Opcode::TEXT, 'test'));
        }
        $socket = new ServerScriptedSocket('client', 'local', $reads);
        $listener = new ServerQueueListener('listener', $socket);
        $loop = new SelectEventLoop(new ServerQueueSelector(), $clock, 0);
        $server = serverTestRuntime($options, $listener, $clock, $loop, codec: $codec, invoker: $invoker);
        $application = new ServerRuntimeApplication(stopOnDisconnected: true);
        $application->server = $server;
        $loop->delay(250, fn () => $server->stop());

        $server->run($application);

        expect(array_map(static fn (WebSocketErrorContextInterface $error) => $error->phase, $application->errors))->toBe($phases)
            ->and($application->errors[array_key_last($application->errors)]->error)->toBe($writeFailure)
            ->and($application->disconnected)->toBe(1)
            ->and($application->lastClose?->reason)->toBe($reason)
            ->and($socket->closed)->toBeTrue();
        if ($stage === 'application') {
            expect($application->errors[0]->error)->toBe($applicationFailure);
        } elseif ($stage === 'protocol' || $stage === 'receive') {
            expect($application->errors[0]->error)->toBe($readFailure);
        }
    })->with([
        'idle close' => ['idle', [WebSocketErrorPhase::WRITE], 'Unable to queue idle timeout close frame.'],
        'heartbeat ping' => ['heartbeat', [WebSocketErrorPhase::WRITE], 'Unable to send WebSocket ping.'],
        'protocol error close' => ['protocol', [WebSocketErrorPhase::READ, WebSocketErrorPhase::WRITE], 'Unable to queue protocol error close frame.'],
        'receive error close' => ['receive', [WebSocketErrorPhase::READ, WebSocketErrorPhase::WRITE], 'Unable to queue internal error close frame.'],
        'application error close' => ['application', [WebSocketErrorPhase::APPLICATION, WebSocketErrorPhase::WRITE], 'Unable to queue application error close frame.'],
    ]);

    it('registers a writer for a reply only if the immediate flush leaves queued bytes', function (bool $blocked) {
        $clock = new ServerBackpressureClock(stepMs: 1);
        $options = new WebSocketOptions(heartbeatIntervalMs: 0, selectTimeoutUsec: 0, shutdownDrainTimeoutMs: 0);
        $codec = new FrameCodec();
        $writes = $blocked
            ? [new SocketWriteResult(SocketWriteStatus::WRITTEN), new SocketWriteResult(SocketWriteStatus::BLOCKED)]
            : [];
        $socket = new ServerScriptedSocket('client', 'local', [
            new SocketReadResult(SocketReadStatus::DATA, serverTestHandshake()),
            new SocketReadResult(SocketReadStatus::DATA, serverTestClientFrame(Opcode::TEXT, 'hello')),
        ], $writes);
        $selector = new class implements SocketSelectorInterface {
            private int $readEvents = 0;
            public function assertSelectable(SocketInterface|SocketListenerInterface $target): void {}
            public function select(iterable $listeners, iterable $read, iterable $write, int $timeoutUsec): SocketSelection
            {
                $readyListeners = [];
                $readable = [];
                $writable = [];
                foreach ($listeners as $listener) {
                    if ($listener instanceof ServerQueueListener && $listener->hasPending) {
                        $readyListeners[$listener->id] = $listener;
                    }
                }
                foreach ($read as $socket) {
                    if ($this->readEvents < 2) {
                        $readable[$socket->id] = $socket;
                        $this->readEvents++;
                    }
                }
                foreach ($write as $socket) {
                    $writable[$socket->id] = $socket;
                }
                return new SocketSelection($readyListeners, $readable, $writable);
            }
        };
        $loop = new class(new SelectEventLoop($selector, $clock, 0)) implements \Componenta\WebSocket\Loop\EventLoopInterface {
            public int $writeRegistrations = 0;
            public function __construct(private readonly SelectEventLoop $delegate) {}
            public function onReadable(SocketInterface|SocketListenerInterface $socket, callable $callback): \Componenta\WebSocket\Loop\LoopWatcherInterface
            {
                return $this->delegate->onReadable($socket, $callback);
            }
            public function onWritable(SocketInterface $socket, callable $callback): \Componenta\WebSocket\Loop\LoopWatcherInterface
            {
                $this->writeRegistrations++;
                return $this->delegate->onWritable($socket, $callback);
            }
            public function delay(int $milliseconds, callable $callback): \Componenta\WebSocket\Loop\LoopTimerInterface
            {
                return $this->delegate->delay($milliseconds, $callback);
            }
            public function defer(callable $callback): void { $this->delegate->defer($callback); }
            public function run(): void { $this->delegate->run(); }
            public function stop(): void { $this->delegate->stop(); }
        };
        $server = serverTestRuntime($options, new ServerQueueListener('listener', $socket), $clock, $loop, codec: $codec);
        $application = new class implements WebSocketApplicationInterface {
            public ?bool $accepted = null;
            public array $errors = [];
            public function connected(ConnectionInterface $connection): void {}
            public function received(ConnectionInterface $connection, Message $message): void
            {
                $this->accepted = $connection->sendText('echo:' . $message->payload)->accepted;
            }
            public function disconnected(ConnectionInterface $connection, CloseInfo $close): void {}
            public function failed(WebSocketErrorContextInterface $context): void { $this->errors[] = $context; }
        };

        $loop->delay(100, fn () => $server->stop());
        $server->run($application);

        $bytes = substr($socket->written, strpos($socket->written, "\r\n\r\n") + 4);
        expect($application->accepted)->toBeTrue()
            ->and($application->errors)->toBe([])
            ->and($codec->decode($bytes, expectMasked: false)?->payload)->toBe('echo:hello')
            ->and($bytes)->toBe('')
            ->and($loop->writeRegistrations)->toBe($blocked ? 1 : 0)
            ->and($socket->closed)->toBeTrue();
    })->with(['immediately writable' => false, 'initially blocked' => true]);

    it('isolates an error context factory failure from other active connections', function () {
        $clock = new ServerBackpressureClock(stepMs: 1);
        $options = new WebSocketOptions(heartbeatIntervalMs: 0, selectTimeoutUsec: 0, shutdownDrainTimeoutMs: 0);
        $a = new ServerScriptedSocket('a', 'client-a', [
            new SocketReadResult(SocketReadStatus::DATA, serverTestHandshake()),
            new SocketReadResult(SocketReadStatus::ERROR, reason: 'read failed'),
        ]);
        $b = new ServerScriptedSocket('b', 'client-b', [
            new SocketReadResult(SocketReadStatus::DATA, serverTestHandshake()),
            new SocketReadResult(SocketReadStatus::DATA, serverTestClientFrame(Opcode::TEXT, 'still running')),
        ]);
        $factory = new class implements \Componenta\WebSocket\Application\Error\WebSocketErrorContextFactoryInterface {
            public int $failedAttempts = 0;
            public function create(WebSocketErrorPhase $phase, ?ConnectionInterface $connection, Throwable $error): WebSocketErrorContextInterface
            {
                if ($phase === WebSocketErrorPhase::READ) {
                    $this->failedAttempts++;
                    throw new RuntimeException('error reporting failed');
                }
                return (new WebSocketErrorContextFactory())->create($phase, $connection, $error);
            }
        };
        $loop = new SelectEventLoop(new ServerQueueSelector(), $clock, 0);
        $listener = new ServerQueueListener('listener', $a, $b);
        $server = new Server($options, new ServerBackpressureListenerFactory($listener), $loop,
            new Handshake($options), new ConnectionFactory(new FrameCodec(), $options, new MessageAssemblerFactory()),
            new PendingConnectionFactory($clock), serverTestApplicationInvoker(), $factory, $clock);
        $application = new ServerRuntimeApplication(stopOnReceived: true);
        $application->server = $server;
        $loop->delay(200, fn () => $server->stop());

        $server->run($application);

        expect($factory->failedAttempts)->toBe(1)
            ->and($application->connected)->toBe(2)
            ->and($application->received)->toBe(1)
            ->and($application->disconnected)->toBe(2)
            ->and($application->errors)->toBe([])
            ->and($a->closed)->toBeTrue()
            ->and($b->closed)->toBeTrue();
    });

    it('isolates an exception from a custom application invoker and reports the application phase', function (string $callback) {
        $clock = new ServerBackpressureClock(stepMs: 1);
        $options = new WebSocketOptions(heartbeatIntervalMs: 0, selectTimeoutUsec: 0, shutdownDrainTimeoutMs: 0);
        $a = new ServerScriptedSocket('a', 'client-a', [
            new SocketReadResult(SocketReadStatus::DATA, serverTestHandshake()),
            new SocketReadResult(SocketReadStatus::DATA, serverTestClientFrame(Opcode::TEXT, 'fail')),
            new SocketReadResult(SocketReadStatus::DATA, serverTestClientFrame(Opcode::CLOSE, pack('n', 1011))),
        ]);
        $b = new ServerScriptedSocket('b', 'client-b', [
            new SocketReadResult(SocketReadStatus::DATA, serverTestHandshake()),
            new SocketReadResult(SocketReadStatus::EMPTY),
            new SocketReadResult(SocketReadStatus::DATA, serverTestClientFrame(Opcode::TEXT, 'still running')),
        ]);
        $invoker = new class($callback, serverTestApplicationInvoker()) implements \Componenta\WebSocket\Application\WebSocketApplicationInvokerInterface {
            public function __construct(private readonly string $callback, private readonly SafeWebSocketApplicationInvoker $delegate) {}
            public function connected(WebSocketApplicationInterface $application, ConnectionInterface $connection): bool
            {
                if ($this->callback === 'connected' && $connection->remoteAddress === 'client-a') {
                    throw new RuntimeException('connected invocation failed');
                }
                return $this->delegate->connected($application, $connection);
            }
            public function received(WebSocketApplicationInterface $application, ConnectionInterface $connection, Message $message): bool
            {
                if ($connection->remoteAddress === 'client-a') {
                    // An application-layer ProtocolException is not an invalid client frame.
                    throw new \Componenta\WebSocket\Exception\ProtocolException('received invocation failed');
                }
                return $this->delegate->received($application, $connection, $message);
            }
            public function disconnected(WebSocketApplicationInterface $application, ConnectionInterface $connection, CloseInfo $close): void
            {
                $this->delegate->disconnected($application, $connection, $close);
            }
            public function failed(WebSocketApplicationInterface $application, WebSocketErrorContextInterface $context): void
            {
                $this->delegate->failed($application, $context);
            }
        };
        $codec = new FrameCodec();
        $loop = new SelectEventLoop(new ServerQueueSelector(), $clock, 0);
        $listener = new ServerQueueListener('listener', $a, $b);
        $server = serverTestRuntime($options, $listener, $clock, $loop, codec: $codec, invoker: $invoker);
        $application = new ServerRuntimeApplication(stopOnReceived: true);
        $application->server = $server;
        $loop->delay(200, fn () => $server->stop());

        $server->run($application);

        $bytes = substr($a->written, strpos($a->written, "\r\n\r\n") + 4);
        $close = $codec->decode($bytes, expectMasked: false);
        expect($application->received)->toBe(1)
            ->and($application->disconnected)->toBe(2)
            ->and($application->errors)->toHaveCount(1)
            ->and($application->errors[0]->phase)->toBe(WebSocketErrorPhase::APPLICATION)
            ->and($application->errors[0]->connection?->remoteAddress)->toBe('client-a')
            ->and($application->errors[0]->error->getMessage())->toBe($callback . ' invocation failed')
            ->and($close?->opcode)->toBe(Opcode::CLOSE)
            ->and(unpack('n', $close->payload)[1])->toBe(1011)
            ->and($a->closed)->toBeTrue()
            ->and($b->closed)->toBeTrue();
    })->with(['connected', 'received']);
});
