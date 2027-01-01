<?php

declare(strict_types=1);

use Componenta\WebSocket\Application\Error\WebSocketErrorContextInterface;
use Componenta\WebSocket\Application\Error\WebSocketErrorPhase;
use Componenta\WebSocket\Application\WebSocketApplicationInterface;
use Componenta\WebSocket\Application\WebSocketApplicationInvokerInterface;
use Componenta\WebSocket\Config\WebSocketOptions;
use Componenta\WebSocket\Connection\ConnectionFactory;
use Componenta\WebSocket\Connection\ConnectionFactoryInterface;
use Componenta\WebSocket\Connection\ConnectionInterface;
use Componenta\WebSocket\Connection\PendingConnectionFactory;
use Componenta\WebSocket\Connection\TransportConnectionInterface;
use Componenta\WebSocket\Loop\SelectEventLoop;
use Componenta\WebSocket\Protocol\CloseCode;
use Componenta\WebSocket\Protocol\CloseInfo;
use Componenta\WebSocket\Protocol\Frame;
use Componenta\WebSocket\Protocol\FrameCodec;
use Componenta\WebSocket\Protocol\Handshake\Handshake;
use Componenta\WebSocket\Protocol\Message;
use Componenta\WebSocket\Protocol\MessageAssemblerFactory;
use Componenta\WebSocket\Protocol\Opcode;
use Componenta\WebSocket\Socket\SocketInterface;
use Componenta\WebSocket\Socket\SocketReadResult;
use Componenta\WebSocket\Socket\SocketReadStatus;
use Componenta\WebSocket\Socket\SocketWriteResult;
use Componenta\WebSocket\Socket\SocketWriteStatus;
use Componenta\WebSocket\Transport\Server;
use Componenta\WebSocket\Transport\WebSocketServerInterface;
use PHPUnit\Framework\MockObject\Runtime\PropertyHook;

require_once __DIR__ . '/Support/ServerFixtures.php';

describe('WebSocket server', function () {
    it('drains shutdown close frames through partial socket writes', function () {
        $clock = new ServerBackpressureClock();
        $options = new WebSocketOptions(
            path: '/ws',
            selectTimeoutUsec: 0,
            shutdownDrainTimeoutMs: 64,
        );
        $socket = new ServerPartialWriteSocket(
            'client',
            '127.0.0.1:12345',
            2,
            new SocketReadResult(
                SocketReadStatus::DATA,
                serverTestHandshake(),
            ),
        );
        $listener = new ServerBackpressureListener('listener', $socket);
        $server = serverTestRuntime($options, $listener, $clock,
            new SelectEventLoop(new ServerBackpressureSelector(), $clock, $options->selectTimeoutUsec));
        $application = new ServerRuntimeApplication(stopOnConnected: true);
        $application->server = $server;

        $server->run($application);

        expect($socket->written)->toContain('HTTP/1.1 101 Switching Protocols')
            ->and($socket->written)->toContain("\x88\x11")
            ->and($socket->partialWriteCalls)->toBeGreaterThan(1)
            ->and($application->connected)->toBe(1)
            ->and($application->disconnected)->toBe(1)
            ->and($application->lastClose?->code)->toBe(CloseCode::GOING_AWAY)
            ->and($application->lastClose?->initiator)->toBe(\Componenta\WebSocket\Protocol\CloseInitiator::SERVER)
            ->and($application->lastClose?->reason)->toBe('Server shutdown')
            ->and($application->errors)->toBe([])
            ->and($socket->closed)->toBeTrue();
    });

    it('continues shutdown drain after a temporary blocked write', function () {
        $clock = new ServerBackpressureClock();
        $options = new WebSocketOptions(shutdownDrainTimeoutMs: 50, heartbeatIntervalMs: 0, selectTimeoutUsec: 0);
        $handshake = serverTestHandshake();
        $codec = new FrameCodec();
        $socket = new ServerScriptedSocket('client', '127.0.0.1:10001', [
            new SocketReadResult(SocketReadStatus::DATA, $handshake),
            new SocketReadResult(SocketReadStatus::EMPTY),
            new SocketReadResult(SocketReadStatus::DATA, $codec->encode(new Frame(Opcode::CLOSE, pack('n', 1001)), true, 'mask')),
        ], [
            new SocketWriteResult(SocketWriteStatus::WRITTEN),
            new SocketWriteResult(SocketWriteStatus::BLOCKED),
            new SocketWriteResult(SocketWriteStatus::WRITTEN),
        ]);
        $listener = new ServerBackpressureListener('listener', $socket);
        $server = serverTestRuntime($options, $listener, $clock,
            new SelectEventLoop(new ServerBackpressureSelector(), $clock, 0), codec: $codec);
        $application = new ServerRuntimeApplication(stopOnConnected: true);
        $application->server = $server;

        $server->run($application);

        $bytes = substr($socket->written, strpos($socket->written, "\r\n\r\n") + 4);
        $frame = $codec->decode($bytes, expectMasked: false);
        expect($frame?->opcode)->toBe(Opcode::CLOSE)
            ->and($application->lastClose?->clean)->toBeTrue()
            ->and($application->lastClose?->initiator)->toBe(\Componenta\WebSocket\Protocol\CloseInitiator::SERVER)
            ->and($socket->closed)->toBeTrue()
            ->and($application->errors)->toBe([]);
    });

    it('closes the listener before draining established connections during shutdown', function () {
        $clock = new ServerBackpressureClock(stepMs: 1);
        $options = new WebSocketOptions(heartbeatIntervalMs: 0, selectTimeoutUsec: 0, shutdownDrainTimeoutMs: 100);
        $socket = new class implements SocketInterface {
            public string $id = 'shutdown-client';
            public string $remoteAddress = 'local';
            public bool $eof { get => false; }
            public ?ServerQueueListener $listener = null;
            public bool $closed = false;
            public ?bool $listenerClosedDuringWrite = null;
            private bool $handshakeRead = false;
            private bool $acknowledged = false;
            public function read(int $maxBytes): SocketReadResult
            {
                if (!$this->handshakeRead) {
                    $this->handshakeRead = true;
                    return new SocketReadResult(SocketReadStatus::DATA, serverTestHandshake());
                }
                if (!$this->acknowledged && $this->listenerClosedDuringWrite !== null) {
                    $this->acknowledged = true;
                    return new SocketReadResult(SocketReadStatus::DATA, serverTestClientFrame(Opcode::CLOSE, pack('n', 1001)));
                }
                return new SocketReadResult(SocketReadStatus::EMPTY);
            }
            public function write(string $bytes): SocketWriteResult
            {
                if (!str_starts_with($bytes, 'HTTP/1.1 ')) {
                    $this->listenerClosedDuringWrite = $this->listener?->closed;
                }
                return new SocketWriteResult(SocketWriteStatus::WRITTEN, strlen($bytes));
            }
            public function close(): void
            {
                $this->closed = true;
            }
        };
        $listener = new ServerQueueListener('listener', $socket);
        $socket->listener = $listener;
        $loop = new SelectEventLoop(new ServerQueueSelector(), $clock, 0);
        $server = serverTestRuntime($options, $listener, $clock, $loop);
        $application = new class($server) implements WebSocketApplicationInterface {
            public ?CloseInfo $close = null;
            public array $errors = [];
            public function __construct(private readonly WebSocketServerInterface $server) {}
            public function connected(ConnectionInterface $connection): void
            {
                $this->server->stop();
            }
            public function received(ConnectionInterface $connection, Message $message): void {}
            public function disconnected(ConnectionInterface $connection, CloseInfo $close): void
            {
                $this->close = $close;
            }
            public function failed(WebSocketErrorContextInterface $context): void
            {
                $this->errors[] = $context;
            }
        };

        $server->run($application);

        expect($socket->listenerClosedDuringWrite)->toBeTrue()
            ->and($application->errors)->toBe([])
            ->and($application->close?->clean)->toBeTrue()
            ->and($listener->closed)->toBeTrue()
            ->and($socket->closed)->toBeTrue();
    });

    it('reports shutdown write failures and releases the accepted socket', function (bool $exception) {
        $clock = new ServerBackpressureClock(stepMs: 1);
        $options = new WebSocketOptions(heartbeatIntervalMs: 0, selectTimeoutUsec: 0, shutdownDrainTimeoutMs: 100);
        $failure = new RuntimeException('Shutdown write failed');
        $socket = new ServerScriptedSocket('client', 'local', [
            new SocketReadResult(SocketReadStatus::DATA, serverTestHandshake()),
        ], [new SocketWriteResult(SocketWriteStatus::WRITTEN), $exception ? $failure : new SocketWriteResult(SocketWriteStatus::ERROR)]);
        $listener = new ServerQueueListener('listener', $socket);
        $loop = new SelectEventLoop(new ServerQueueSelector(), $clock, 0);
        $server = serverTestRuntime($options, $listener, $clock, $loop);
        $application = new ServerRuntimeApplication(stopOnConnected: true);
        $application->server = $server;
        $loop->delay(250, fn () => $server->stop());

        $server->run($application);

        expect($application->disconnected)->toBe(1)
            ->and($application->lastClose?->reason)->toBe('WebSocket shutdown I/O failed.')
            ->and($application->errors)->toHaveCount(1)
            ->and($application->errors[0]->phase)->toBe(WebSocketErrorPhase::SHUTDOWN)
            ->and($application->errors[0]->error->getMessage())->toBe($exception ? 'Shutdown write failed' : 'Unable to write shutdown close frame.')
            ->and($socket->closed)->toBeTrue();
    })->with(['native error result' => false, 'socket exception' => true]);

    it('reports each failure in active-session cleanup and still closes the socket and announces disconnection', function () {
        $clock = new ServerBackpressureClock(stepMs: 1);
        $options = new WebSocketOptions(heartbeatIntervalMs: 0, selectTimeoutUsec: 0, shutdownDrainTimeoutMs: 0);
        $codec = new FrameCodec();
        $failures = [new RuntimeException('fixture detach failed'), new RuntimeException('fixture mark closed failed'),
            new RuntimeException('fixture socket close failed'), new RuntimeException('fixture disconnect callback failed')];
        $socket = new ServerScriptedSocket('client', 'local', [
            new SocketReadResult(SocketReadStatus::DATA, serverTestHandshake()),
            new SocketReadResult(SocketReadStatus::CLOSED),
        ], closeFailure: $failures[2]);
        $delegate = new ConnectionFactory($codec, $options, new MessageAssemblerFactory());
        $request = new \Componenta\WebSocket\Protocol\Handshake\HandshakeRequest('GET', '/ws', '/ws', []);
        $handle = $delegate->create($socket, 'client', $request)->application;
        $connection = $this->createStub(TransportConnectionInterface::class);
        $connection->method(PropertyHook::get('socket'))->willReturn($socket);
        $connection->method(PropertyHook::get('application'))->willReturn($handle);
        $connection->method('setWriteNotifier')->willReturnCallback(static function (?Closure $notifier) use ($failures): void {
            if ($notifier === null) {
                throw $failures[0];
            }
        });
        $connection->method('markClosed')->willThrowException($failures[1]);
        $connections = $this->createStub(ConnectionFactoryInterface::class);
        $connections->method('create')->willReturn($connection);
        $invoker = $this->createStub(WebSocketApplicationInvokerInterface::class);
        $invoker->method('connected')->willReturnCallback(static function (WebSocketApplicationInterface $app, ConnectionInterface $current): bool {
            $app->connected($current);
            return true;
        });
        $invoker->method('disconnected')->willReturnCallback(static function (WebSocketApplicationInterface $app, ConnectionInterface $current, CloseInfo $close) use ($failures): void {
            $app->disconnected($current, $close);
            throw $failures[3];
        });
        $invoker->method('failed')->willReturnCallback(static function (WebSocketApplicationInterface $app, WebSocketErrorContextInterface $error): void {
            $app->failed($error);
        });
        $listener = new ServerQueueListener('listener', $socket);
        $loop = new SelectEventLoop(new ServerQueueSelector(), $clock, 0);
        $server = new Server($options, new ServerBackpressureListenerFactory($listener), $loop, new Handshake($options),
            $connections, new PendingConnectionFactory($clock), $invoker, serverTestErrorFactory(), $clock);
        $application = new ServerRuntimeApplication(stopOnDisconnected: true);
        $application->server = $server;
        $loop->delay(250, fn () => $server->stop());

        $server->run($application);

        expect($application->connected)->toBe(1)
            ->and($application->disconnected)->toBe(1)
            ->and($application->lastClose?->reason)->toBe('Socket closed.')
            ->and(array_map(static fn (WebSocketErrorContextInterface $e) => $e->error, $application->errors))->toBe($failures)
            ->and($socket->closed)->toBeTrue()
            ->and($listener->closed)->toBeTrue();
        foreach ($application->errors as $error) {
            expect($error->phase)->toBe(WebSocketErrorPhase::SHUTDOWN)->and($error->connection)->toBe($handle);
        }
    });

    it('reports a shutdown close that cannot fit in the remaining queue', function () {
        $clock = new ServerBackpressureClock(stepMs: 1);
        $options = new WebSocketOptions(maxOutgoingBufferSize: 1, heartbeatIntervalMs: 0,
            selectTimeoutUsec: 0, shutdownDrainTimeoutMs: 100);
        $socket = new ServerScriptedSocket('client', 'local', [new SocketReadResult(SocketReadStatus::DATA, serverTestHandshake())]);
        $listener = new ServerQueueListener('listener', $socket);
        $loop = new SelectEventLoop(new ServerQueueSelector(), $clock, 0);
        $server = serverTestRuntime($options, $listener, $clock, $loop);
        $application = new ServerRuntimeApplication(stopOnConnected: true);
        $application->server = $server;
        $loop->delay(250, fn () => $server->stop());

        $server->run($application);

        expect($application->connected)->toBe(1)
            ->and($application->disconnected)->toBe(1)
            ->and($application->lastClose?->reason)->toBe('Unable to queue shutdown close frame.')
            ->and($application->errors)->toBe([])
            ->and($socket->closed)->toBeTrue();
    });

    it('reports read errors during shutdown and continues draining the other sessions', function (bool $error) {
        $clock = new ServerBackpressureClock(stepMs: 1);
        $options = new WebSocketOptions(heartbeatIntervalMs: 0, selectTimeoutUsec: 0, shutdownDrainTimeoutMs: 100);
        $a = new ServerScriptedSocket('a', 'client-a', [
            new SocketReadResult(SocketReadStatus::DATA, serverTestHandshake()),
            new SocketReadResult(SocketReadStatus::DATA, serverTestClientFrame(Opcode::TEXT, 'stop')),
            $error ? new SocketReadResult(SocketReadStatus::ERROR, reason: 'shutdown read failed')
                : new SocketReadResult(SocketReadStatus::CLOSED),
        ]);
        $b = new ServerScriptedSocket('b', 'client-b', [
            new SocketReadResult(SocketReadStatus::DATA, serverTestHandshake()),
            new SocketReadResult(SocketReadStatus::DATA, serverTestClientFrame(Opcode::CLOSE, pack('n', CloseCode::GOING_AWAY))),
        ]);
        $listener = new ServerQueueListener('listener', $a, $b);
        $loop = new SelectEventLoop(new ServerQueueSelector(), $clock, 0);
        $server = serverTestRuntime($options, $listener, $clock, $loop);
        $application = new ServerRuntimeApplication(stopOnReceived: true);
        $application->server = $server;
        $loop->delay(200, fn () => $server->stop());

        $server->run($application);

        expect($application->connected)->toBe(2)
            ->and($application->received)->toBe(1)
            ->and($application->disconnected)->toBe(2)
            ->and($a->closed)->toBeTrue()
            ->and($b->closed)->toBeTrue()
            ->and($listener->closed)->toBeTrue()
            ->and($application->lastClose?->clean)->toBeTrue()
            ->and($application->errors)->toHaveCount($error ? 1 : 0);
        if ($error) {
            expect($application->errors[0]->phase)->toBe(WebSocketErrorPhase::SHUTDOWN)
                ->and($application->errors[0]->error->getMessage())->toBe('shutdown read failed')
                ->and($application->errors[0]->connection?->remoteAddress)->toBe('client-a');
        }
    })->with(['I/O failure' => true, 'ordinary EOF' => false]);
});
