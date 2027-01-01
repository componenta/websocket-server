<?php

declare(strict_types=1);

use Componenta\WebSocket\Application\Error\WebSocketErrorPhase;
use Componenta\WebSocket\Config\WebSocketOptions;
use Componenta\WebSocket\Connection\ConnectionFactory;
use Componenta\WebSocket\Connection\ConnectionFactoryInterface;
use Componenta\WebSocket\Connection\PendingConnection;
use Componenta\WebSocket\Connection\PendingConnectionFactory;
use Componenta\WebSocket\Connection\PendingConnectionFactoryInterface;
use Componenta\WebSocket\Loop\SelectEventLoop;
use Componenta\WebSocket\Protocol\CloseCode;
use Componenta\WebSocket\Protocol\FrameCodec;
use Componenta\WebSocket\Protocol\Handshake\Handshake;
use Componenta\WebSocket\Protocol\Handshake\HandshakeInterface;
use Componenta\WebSocket\Protocol\Handshake\HandshakeResponse;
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

require_once __DIR__ . '/Support/ServerFixtures.php';

describe('WebSocket server', function () {
    it('keeps pending handshakes alive when the first response write is blocked', function () {
        $clock = new ServerBackpressureClock();
        $options = new WebSocketOptions(path: '/ws', selectTimeoutUsec: 0, shutdownDrainTimeoutMs: 2);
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
        $application = new ServerRuntimeApplication(stopOnConnected: true);
        $application->server = $server;

        $server->run($application);

        expect($socket->writeCalls)->toBeGreaterThanOrEqual(3)
            ->and($socket->written)->toContain('HTTP/1.1 101 Switching Protocols')
            ->and($application->connected)->toBe(1)
            ->and($application->disconnected)->toBe(1)
            ->and($application->lastClose?->code)->toBe(CloseCode::GOING_AWAY)
            ->and($application->lastClose?->initiator)->toBe(\Componenta\WebSocket\Protocol\CloseInitiator::SERVER)
            ->and($application->errors)->toBe([])
            ->and($socket->closed)->toBeTrue();
    });

    it('rejects excess pending connections before reading their handshakes', function () {
        $clock = new ServerBackpressureClock();
        $options = new WebSocketOptions(
            path: '/ws',
            maxPendingConnections: 1,
            selectTimeoutUsec: 0,
            shutdownDrainTimeoutMs: 0,
        );
        $accepted = new ServerScriptedSocket(
            'accepted',
            '127.0.0.1:12345',
            [new SocketReadResult(SocketReadStatus::DATA, serverTestHandshake())],
        );
        $rejected = new ServerScriptedSocket('rejected', '127.0.0.1:12346');
        $listener = new ServerQueueListener('listener', $accepted, $rejected);
        $server = serverTestRuntime($options, $listener, $clock);
        $application = new ServerRuntimeApplication(stopOnConnected: true);
        $application->server = $server;

        $server->run($application);

        expect($application->connected)->toBe(1)
            ->and($application->errors)->toBe([])
            ->and($accepted->written)->toContain('HTTP/1.1 101 Switching Protocols')
            ->and($accepted->closed)->toBeTrue()
            ->and($rejected->written)->toContain('HTTP/1.1 503 Service Unavailable')
            ->and($rejected->closed)->toBeTrue();
    });

    it('counts pending handshakes against max established connection capacity', function () {
        $clock = new ServerBackpressureClock();
        $options = new WebSocketOptions(
            path: '/ws',
            maxConnections: 1,
            maxPendingConnections: 2,
            selectTimeoutUsec: 0,
            shutdownDrainTimeoutMs: 0,
        );
        $accepted = new ServerScriptedSocket(
            'accepted',
            '127.0.0.1:12345',
            [new SocketReadResult(SocketReadStatus::DATA, serverTestHandshake())],
        );
        $rejected = new ServerScriptedSocket(
            'rejected',
            '127.0.0.1:12346',
            [new SocketReadResult(SocketReadStatus::DATA, serverTestHandshake(key: 'eHh4eHh4eHh4eHh4eHh4eA=='))],
        );
        $listener = new ServerQueueListener('listener', $accepted, $rejected);
        $server = serverTestRuntime($options, $listener, $clock);
        $application = new ServerRuntimeApplication(stopOnConnected: true);
        $application->server = $server;

        $server->run($application);

        expect($application->connected)->toBe(1)
            ->and($application->errors)->toBe([])
            ->and($accepted->written)->toContain('HTTP/1.1 101 Switching Protocols')
            ->and($rejected->written)->toContain('HTTP/1.1 503 Service Unavailable')
            ->and($rejected->written)->not->toContain('HTTP/1.1 101 Switching Protocols')
            ->and($rejected->closed)->toBeTrue();
    });

    it('cleans up rejected handshakes without opening application connections', function () {
        $clock = new ServerBackpressureClock();
        $options = new WebSocketOptions(path: '/ws', selectTimeoutUsec: 0, shutdownDrainTimeoutMs: 0);
        $rejected = new ServerScriptedSocket(
            'rejected',
            '127.0.0.1:12345',
            [new SocketReadResult(SocketReadStatus::DATA, serverTestHandshake('/wrong'))],
        );
        $accepted = new ServerScriptedSocket(
            'accepted',
            '127.0.0.1:12346',
            [new SocketReadResult(SocketReadStatus::DATA, serverTestHandshake())],
        );
        $listener = new ServerQueueListener('listener', $rejected, $accepted);
        $server = serverTestRuntime($options, $listener, $clock);
        $application = new ServerRuntimeApplication(stopOnConnected: true);
        $application->server = $server;

        $server->run($application);

        expect($application->connected)->toBe(1)
            ->and($application->disconnected)->toBe(1)
            ->and($application->errors)->toBe([])
            ->and($rejected->written)->toContain('HTTP/1.1 404 Not Found')
            ->and($rejected->closed)->toBeTrue()
            ->and($accepted->written)->toContain('HTTP/1.1 101 Switching Protocols')
            ->and($accepted->closed)->toBeTrue();
    });

    it('reports and closes pending connections when handshake response writes fail', function () {
        $clock = new ServerBackpressureClock();
        $options = new WebSocketOptions(path: '/ws', selectTimeoutUsec: 0, shutdownDrainTimeoutMs: 0);
        $socket = new ServerScriptedSocket(
            'client',
            '127.0.0.1:12345',
            [new SocketReadResult(SocketReadStatus::DATA, serverTestHandshake())],
            [new SocketWriteResult(SocketWriteStatus::ERROR, reason: 'boom')],
        );
        $listener = new ServerQueueListener('listener', $socket);
        $server = serverTestRuntime($options, $listener, $clock);
        $application = new ServerRuntimeApplication(stopOnConnected: true, stopOnFailed: true);
        $application->server = $server;

        $server->run($application);

        expect($application->connected)->toBe(0)
            ->and($application->disconnected)->toBe(0)
            ->and($application->errors)->toHaveCount(1)
            ->and($application->errors[0]->phase)->toBe(WebSocketErrorPhase::WRITE)
            ->and($socket->closed)->toBeTrue();
    });

    it('rejects an unselectable socket without losing another admitted connection', function () {
        $clock = new ServerBackpressureClock();
        $options = new WebSocketOptions(heartbeatIntervalMs: 0, shutdownDrainTimeoutMs: 0, selectTimeoutUsec: 0);
        $request = serverTestHandshake();
        $bad = new ServerScriptedSocket('bad', '127.0.0.1:10001');
        $good = new ServerScriptedSocket('good', '127.0.0.1:10002', [new SocketReadResult(SocketReadStatus::DATA, $request)]);
        $listener = new ServerQueueListener('listener', $bad, $good);
        $selector = new class implements SocketSelectorInterface {
            public function assertSelectable(SocketInterface|SocketListenerInterface $target): void
            {
                if ($target->id === 'bad') {
                    throw new RuntimeException('unselectable socket');
                }
            }
            public function select(iterable $listeners, iterable $read, iterable $write, int $timeoutUsec): SocketSelection
            {
                return (new ServerQueueSelector())->select($listeners, $read, $write, $timeoutUsec);
            }
        };
        $server = serverTestRuntime($options, $listener, $clock, new SelectEventLoop($selector, $clock, 0));
        $application = new ServerRuntimeApplication(stopOnConnected: true);
        $application->server = $server;

        $server->run($application);

        expect($bad->closed)->toBeTrue()
            ->and($good->closed)->toBeTrue()
            ->and($application->connected)->toBe(1)
            ->and($application->disconnected)->toBe(1)
            ->and($application->errors)->toHaveCount(1)
            ->and($application->errors[0]->phase)->toBe(WebSocketErrorPhase::ACCEPT)
            ->and($good->written)->toContain('HTTP/1.1 101 Switching Protocols');
    });

    it('releases pending sockets when an application-provided handshake dependency fails', function (string $stage) {
        $clock = new ServerBackpressureClock(stepMs: 1);
        $options = new WebSocketOptions(heartbeatIntervalMs: 0, selectTimeoutUsec: 0, shutdownDrainTimeoutMs: 0);
        $codec = new FrameCodec();
        $failure = new RuntimeException('fixture dependency failed');
        $pending = new PendingConnectionFactory($clock);
        $handshake = new Handshake($options);
        $connections = new ConnectionFactory($codec, $options, new MessageAssemblerFactory());

        if ($stage === 'pending') {
            $pending = $this->createStub(PendingConnectionFactoryInterface::class);
            $pending->method('create')->willThrowException($failure);
        } elseif ($stage === 'response') {
            $handshake = $this->createStub(HandshakeInterface::class);
            $handshake->method('accept')->willReturn(new HandshakeResponse(true, 101, "HTTP/1.1 101 Switching Protocols\r\n\r\n"));
        } else {
            $connections = $this->createStub(ConnectionFactoryInterface::class);
            $connections->method('create')->willThrowException($failure);
        }

        $socket = new ServerScriptedSocket('client', 'local', [new SocketReadResult(SocketReadStatus::DATA, serverTestHandshake())]);
        $listener = new ServerQueueListener('listener', $socket);
        $loop = new SelectEventLoop(new ServerQueueSelector(), $clock, 0);
        $server = new Server($options, new ServerBackpressureListenerFactory($listener), $loop, $handshake,
            $connections, $pending, serverTestApplicationInvoker(), serverTestErrorFactory(), $clock);
        $application = new ServerRuntimeApplication(stopOnFailed: true);
        $application->server = $server;
        $loop->delay(100, fn () => $server->stop());

        $server->run($application);

        expect($socket->closed)->toBeTrue()
            ->and($listener->closed)->toBeTrue()
            ->and($application->connected)->toBe(0)
            ->and($application->disconnected)->toBe(0)
            ->and($application->errors)->toHaveCount(1)
            ->and($application->errors[0]->connection)->toBeNull()
            ->and($application->errors[0]->phase)->toBe($stage === 'pending' ? WebSocketErrorPhase::ACCEPT : WebSocketErrorPhase::HANDSHAKE);
        if ($stage === 'response') {
            expect($application->errors[0]->error->getMessage())->toBe('Accepted WebSocket handshake did not include a request.');
        } else {
            expect($application->errors[0]->error)->toBe($failure);
        }
    })->with(['pending', 'response', 'connection']);

    it('waits through empty reads and a split handshake before announcing an application connection', function () {
        $clock = new ServerBackpressureClock(stepMs: 1);
        $options = new WebSocketOptions(heartbeatIntervalMs: 0, selectTimeoutUsec: 0, shutdownDrainTimeoutMs: 0);
        $request = serverTestHandshake();
        $socket = new ServerScriptedSocket('client', 'local', [
            new SocketReadResult(SocketReadStatus::EMPTY),
            new SocketReadResult(SocketReadStatus::DATA, substr($request, 0, -2)),
            new SocketReadResult(SocketReadStatus::EMPTY),
            new SocketReadResult(SocketReadStatus::DATA, substr($request, -2)),
            new SocketReadResult(SocketReadStatus::EMPTY),
            new SocketReadResult(SocketReadStatus::DATA, serverTestClientFrame(Opcode::TEXT, 'ready')),
        ]);
        $listener = new ServerQueueListener('listener', $socket);
        $loop = new SelectEventLoop(new ServerQueueSelector(), $clock, 0);
        $server = serverTestRuntime($options, $listener, $clock, $loop);
        $application = new ServerRuntimeApplication(stopOnReceived: true);
        $application->server = $server;
        $loop->delay(100, fn () => $server->stop());

        $server->run($application);

        expect($application->connected)->toBe(1)
            ->and($application->received)->toBe(1)
            ->and($application->disconnected)->toBe(1)
            ->and($application->errors)->toBe([])
            ->and($socket->written)->toStartWith('HTTP/1.1 101 ')
            ->and($socket->closed)->toBeTrue();
    });

    it('can admit a new client after the listener reports a transient accept failure', function () {
        $clock = new ServerBackpressureClock(stepMs: 1);
        $options = new WebSocketOptions(heartbeatIntervalMs: 0, selectTimeoutUsec: 0, shutdownDrainTimeoutMs: 0);
        $failure = new RuntimeException('fixture accept failed');
        $socket = new ServerScriptedSocket('client', 'local', [new SocketReadResult(SocketReadStatus::DATA, serverTestHandshake())]);
        $listener = new ServerQueueListener('listener', $failure, $socket);
        $loop = new SelectEventLoop(new ServerQueueSelector(), $clock, 0);
        $server = serverTestRuntime($options, $listener, $clock, $loop);
        $application = new ServerRuntimeApplication(stopOnConnected: true);
        $application->server = $server;
        $loop->delay(250, fn () => $server->stop());

        $server->run($application);

        expect($application->connected)->toBe(1)
            ->and($application->errors)->toHaveCount(1)
            ->and($application->errors[0]->phase)->toBe(WebSocketErrorPhase::ACCEPT)
            ->and($application->errors[0]->error)->toBe($failure)
            ->and($application->errors[0]->connection)->toBeNull()
            ->and($socket->written)->toStartWith('HTTP/1.1 101 ')
            ->and($listener->closed)->toBeTrue();
    });

    it('isolates partial, blocked and failed overload-response writes from the admitted client', function (string $write) {
        $clock = new ServerBackpressureClock(stepMs: 1);
        $options = new WebSocketOptions(maxPendingConnections: 1, heartbeatIntervalMs: 0,
            selectTimeoutUsec: 0, shutdownDrainTimeoutMs: 0);
        $failure = new RuntimeException('fixture overload response failed');
        $admitted = new ServerScriptedSocket('admitted', 'local', [new SocketReadResult(SocketReadStatus::DATA, serverTestHandshake())]);
        $refused = new ServerScriptedSocket('refused', 'local', [], [match ($write) {
            'partial' => new SocketWriteResult(SocketWriteStatus::WRITTEN, 8),
            'blocked' => new SocketWriteResult(SocketWriteStatus::BLOCKED),
            'throws' => $failure,
        }]);
        $listener = new ServerQueueListener('listener', $admitted, $refused);
        $loop = new SelectEventLoop(new ServerQueueSelector(), $clock, 0);
        $server = serverTestRuntime($options, $listener, $clock, $loop);
        $application = new ServerRuntimeApplication(stopOnConnected: true);
        $application->server = $server;
        $loop->delay(250, fn () => $server->stop());

        $server->run($application);

        expect($application->connected)->toBe(1)
            ->and($application->disconnected)->toBe(1)
            ->and($refused->closed)->toBeTrue()
            ->and($refused->writeCalls)->toBe($write === 'partial' ? 2 : 1)
            ->and($admitted->written)->toStartWith('HTTP/1.1 101 ');
        if ($write === 'partial') {
            expect($refused->written)->toStartWith('HTTP/1.1 503 Service Unavailable')
                ->and($refused->written)->toEndWith("\r\n\r\nService Unavailable\n");
        } else {
            expect($refused->written)->toBe('');
        }
        if ($write === 'throws') {
            expect($application->errors)->toHaveCount(1)
                ->and($application->errors[0]->phase)->toBe(WebSocketErrorPhase::ACCEPT)
                ->and($application->errors[0]->error)->toBe($failure);
        } else {
            expect($application->errors)->toBe([]);
        }
    })->with(['partial', 'blocked', 'throws']);

    it('discards an expired pending connection even when its handshake is readable', function () {
        $clock = new ServerBackpressureClock(stepMs: 1);
        $options = new WebSocketOptions(pendingHandshakeTimeoutMs: 100, heartbeatIntervalMs: 0,
            selectTimeoutUsec: 0, shutdownDrainTimeoutMs: 0);
        $socket = new ServerScriptedSocket('client', 'local', [new SocketReadResult(SocketReadStatus::DATA, serverTestHandshake())]);
        $listener = new ServerQueueListener('listener', $socket);
        $loop = new SelectEventLoop(new ServerQueueSelector(), $clock, 0);
        $pending = $this->createStub(PendingConnectionFactoryInterface::class);
        $pending->method('create')->willReturn(new PendingConnection($socket, -500.0));
        $handshake = $this->createMock(HandshakeInterface::class);
        $handshake->expects($this->never())->method('accept');
        $server = new Server($options, new ServerBackpressureListenerFactory($listener), $loop, $handshake,
            new ConnectionFactory(new FrameCodec(), $options, new MessageAssemblerFactory()), $pending,
            serverTestApplicationInvoker(), serverTestErrorFactory(), $clock);
        $application = new ServerRuntimeApplication();
        $loop->delay(50, fn () => $server->stop());

        $server->run($application);

        expect($socket->closed)->toBeTrue()
            ->and($socket->written)->toBe('')
            ->and($application->connected)->toBe(0)
            ->and($application->errors)->toBe([]);
    });

    it('reports pending socket read errors without treating an ordinary peer disconnect as a failure', function (bool $error) {
        $clock = new ServerBackpressureClock(stepMs: 1);
        $options = new WebSocketOptions(heartbeatIntervalMs: 0, selectTimeoutUsec: 0, shutdownDrainTimeoutMs: 0);
        $socket = new ServerScriptedSocket('pending', 'local', [
            $error
                ? new SocketReadResult(SocketReadStatus::ERROR, reason: 'handshake read failed')
                : new SocketReadResult(SocketReadStatus::CLOSED),
        ]);
        $listener = new ServerQueueListener('listener', $socket);
        $loop = new SelectEventLoop(new ServerQueueSelector(), $clock, 0);
        $server = serverTestRuntime($options, $listener, $clock, $loop);
        $application = new ServerRuntimeApplication();
        $application->server = $server;
        $loop->delay(100, fn () => $server->stop());

        $server->run($application);

        expect($application->connected)->toBe(0)
            ->and($application->disconnected)->toBe(0)
            ->and($socket->closed)->toBeTrue()
            ->and($socket->written)->toBe('')
            ->and($application->errors)->toHaveCount($error ? 1 : 0);
        if ($error) {
            expect($application->errors[0]->phase)->toBe(WebSocketErrorPhase::HANDSHAKE)
                ->and($application->errors[0]->error->getMessage())->toBe('handshake read failed')
                ->and($application->errors[0]->connection)->toBeNull();
        }
    })->with(['read error' => true, 'normal EOF' => false]);

    it('expires blocked handshake responses without announcing an application connection', function () {
        $clock = new ServerBackpressureClock(stepMs: 1);
        $options = new WebSocketOptions(heartbeatIntervalMs: 0, selectTimeoutUsec: 0,
            pendingHandshakeTimeoutMs: 30, shutdownDrainTimeoutMs: 0);
        $blocked = array_fill(0, 100, new SocketWriteResult(SocketWriteStatus::BLOCKED));
        $socket = new ServerScriptedSocket('pending', 'local', [
            new SocketReadResult(SocketReadStatus::DATA, serverTestHandshake()),
        ], $blocked);
        $listener = new ServerQueueListener('listener', $socket);
        $loop = new SelectEventLoop(new ServerQueueSelector(), $clock, 0);
        $server = serverTestRuntime($options, $listener, $clock, $loop);
        $application = new ServerRuntimeApplication();
        $application->server = $server;
        $loop->delay(200, fn () => $server->stop());

        $server->run($application);

        expect($socket->writeCalls)->toBeGreaterThan(0)
            ->and($socket->writeCalls)->toBeLessThan(100)
            ->and($socket->closed)->toBeTrue()
            ->and($socket->written)->toBe('')
            ->and($application->connected)->toBe(0)
            ->and($application->disconnected)->toBe(0)
            ->and($application->errors)->toBe([]);
    });

    it('rejects a pending request beyond its handshake size limit before application activation', function () {
        $clock = new ServerBackpressureClock(stepMs: 1);
        $options = new WebSocketOptions(maxPendingHandshakeBytes: 32, heartbeatIntervalMs: 0,
            selectTimeoutUsec: 0, shutdownDrainTimeoutMs: 0);
        $socket = new ServerScriptedSocket('pending', 'local', [
            new SocketReadResult(SocketReadStatus::DATA, serverTestHandshake()),
        ]);
        $listener = new ServerQueueListener('listener', $socket);
        $loop = new SelectEventLoop(new ServerQueueSelector(), $clock, 0);
        $server = serverTestRuntime($options, $listener, $clock, $loop);
        $application = new ServerRuntimeApplication();
        $application->server = $server;
        $loop->delay(100, fn () => $server->stop());

        $server->run($application);

        expect($socket->written)->toStartWith("HTTP/1.1 431 ")
            ->and($socket->closed)->toBeTrue()
            ->and($application->connected)->toBe(0)
            ->and($application->disconnected)->toBe(0)
            ->and($application->errors)->toBe([]);
    });
});
