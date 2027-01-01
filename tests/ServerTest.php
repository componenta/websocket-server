<?php

declare(strict_types=1);

use Componenta\WebSocket\Application\Error\WebSocketErrorContextInterface;
use Componenta\WebSocket\Application\Error\WebSocketErrorPhase;
use Componenta\WebSocket\Application\WebSocketApplicationInterface;
use Componenta\WebSocket\Config\WebSocketOptions;
use Componenta\WebSocket\Config\WebSocketOptionsInterface;
use Componenta\WebSocket\Connection\ConnectionFactory;
use Componenta\WebSocket\Connection\PendingConnectionFactory;
use Componenta\WebSocket\Loop\SelectEventLoop;
use Componenta\WebSocket\Protocol\FrameCodec;
use Componenta\WebSocket\Protocol\Handshake\Handshake;
use Componenta\WebSocket\Protocol\MessageAssemblerFactory;
use Componenta\WebSocket\Protocol\Opcode;
use Componenta\WebSocket\Socket\SocketInterface;
use Componenta\WebSocket\Socket\SocketListenerFactoryInterface;
use Componenta\WebSocket\Socket\SocketListenerInterface;
use Componenta\WebSocket\Socket\SocketReadResult;
use Componenta\WebSocket\Socket\SocketReadStatus;
use Componenta\WebSocket\Transport\Server;

require_once __DIR__ . '/Support/ServerFixtures.php';

describe('WebSocket server', function () {
    it('reports the original selector failure once and rethrows it after shutdown', function () {
        $clock = new ServerBackpressureClock();
        $options = new WebSocketOptions(path: '/ws', selectTimeoutUsec: 0, shutdownDrainTimeoutMs: 0);
        $listener = new ServerQueueListener('listener');
        $cause = new RuntimeException('select failed');
        $server = serverTestRuntime($options, $listener, $clock,
            new SelectEventLoop(new ServerFailingSelector($cause), $clock, $options->selectTimeoutUsec));
        $application = new ServerRuntimeApplication(stopOnConnected: true);
        $application->server = $server;

        $caught = null;
        try {
            $server->run($application);
        } catch (RuntimeException $error) {
            $caught = $error;
        }

        expect($caught)->toBe($cause)
            ->and($application->errors)->toHaveCount(1)
            ->and($application->errors[0]->phase)->toBe(WebSocketErrorPhase::SELECT)
            ->and($application->errors[0]->error)->toBe($cause)
            ->and($listener->closed)->toBeTrue();
    });

    it('propagates fatal startup and deferred failures even if the application reporter throws', function (bool $duringListen) {
        $clock = new ServerBackpressureClock();
        $options = new WebSocketOptions(heartbeatIntervalMs: 0, shutdownDrainTimeoutMs: 0);
        $listener = new ServerQueueListener('listener');
        $cause = new RuntimeException('worker failed');
        $factory = $this->createStub(SocketListenerFactoryInterface::class);
        if ($duringListen) {
            $factory->method('listen')->willThrowException($cause);
        } else {
            $factory->method('listen')->willReturn($listener);
        }
        $loop = new SelectEventLoop(new ServerQueueSelector(), $clock);
        $loop->defer(static fn () => throw $cause);
        $server = new Server(
            $options, $factory, $loop, new Handshake($options),
            new ConnectionFactory(new FrameCodec(), $options, new MessageAssemblerFactory()),
            new PendingConnectionFactory($clock), serverTestApplicationInvoker(), serverTestErrorFactory(), $clock,
        );
        $reports = [];
        $application = $this->createMock(WebSocketApplicationInterface::class);
        $application->expects($this->once())->method('failed')->willReturnCallback(
            static function (WebSocketErrorContextInterface $report) use (&$reports): never {
                $reports[] = $report;
                throw new LogicException('reporter failed');
            },
        );

        $caught = null;
        try {
            $server->run($application);
        } catch (RuntimeException $error) {
            $caught = $error;
        }

        expect($caught)->toBe($cause)
            ->and($reports)->toHaveCount(1)
            ->and($reports[0]->error)->toBe($cause)
            ->and($reports[0]->phase->value)->toBe($duringListen ? 'listen' : 'loop')
            ->and($listener->closed)->toBe(!$duringListen);
    })->with(['listener' => true, 'deferred callback' => false]);

    it('stops cleanly when the application stops inside a received callback', function () {
        $clock = new ServerBackpressureClock();
        $options = new WebSocketOptions(path: '/ws', selectTimeoutUsec: 0, shutdownDrainTimeoutMs: 64);
        $socket = new ServerScriptedSocket(
            'client',
            '127.0.0.1:12345',
            [
                new SocketReadResult(SocketReadStatus::DATA, serverTestHandshake()),
                new SocketReadResult(SocketReadStatus::DATA, serverTestClientFrame(Opcode::TEXT, 'hello')),
            ],
        );
        $listener = new ServerQueueListener('listener', $socket);
        $server = serverTestRuntime($options, $listener, $clock);
        $application = new ServerRuntimeApplication(stopOnReceived: true);
        $application->server = $server;

        $server->run($application);

        expect($application->connected)->toBe(1)
            ->and($application->received)->toBe(1)
            ->and($application->disconnected)->toBe(1)
            ->and($application->errors)->toBe([])
            ->and($socket->written)->toContain("\x88\x11")
            ->and($socket->closed)->toBeTrue();
    });

    it('does not stop an unrelated event loop when the server is not running', function () {
        $clock = new ServerBackpressureClock();
        $options = new WebSocketOptions(heartbeatIntervalMs: 0, selectTimeoutUsec: 0);
        $loop = new SelectEventLoop(new ServerQueueSelector(), $clock, 0);
        $server = serverTestRuntime($options, new ServerQueueListener('unused'), $clock, $loop);
        $calls = [];
        $loop->defer(function () use ($server, &$calls): void {
            $calls[] = 'stop inactive server';
            $server->stop();
        });
        $loop->defer(function () use (&$calls): void {
            $calls[] = 'unrelated task';
        });

        $loop->run();

        expect($calls)->toBe(['stop inactive server', 'unrelated task']);
    });

    it('rejects reentrant runs while allowing the event loop to finish the outer run', function () {
        $clock = new ServerBackpressureClock();
        $options = new WebSocketOptions(heartbeatIntervalMs: 0, selectTimeoutUsec: 0);
        $loop = new SelectEventLoop(new ServerQueueSelector(), $clock, 0);
        $listener = new ServerQueueListener('listener');
        $server = serverTestRuntime($options, $listener, $clock, $loop);
        $application = new ServerRuntimeApplication();
        $loop->defer(fn () => expect(fn () => $server->run($application))
            ->toThrow(LogicException::class, 'WebSocket server is already running.'));
        $loop->defer(fn () => $server->stop());

        $server->run($application);

        expect($listener->closed)->toBeTrue()
            ->and($application->errors)->toBe([]);
    });

    it('releases remaining registrations and supports a second run after a watcher cancellation failure', function () {
        $clock = new ServerBackpressureClock(stepMs: 1);
        $options = new WebSocketOptions(heartbeatIntervalMs: 0, selectTimeoutUsec: 0, shutdownDrainTimeoutMs: 100);
        $a = new ServerScriptedSocket('client', 'first-run', [
            new SocketReadResult(SocketReadStatus::DATA, serverTestHandshake()),
            new SocketReadResult(SocketReadStatus::DATA, serverTestClientFrame(Opcode::TEXT, 'stop')),
            new SocketReadResult(SocketReadStatus::DATA, serverTestClientFrame(Opcode::CLOSE, pack('n', 1001))),
        ]);
        $b = new ServerScriptedSocket('client', 'second-run', [
            new SocketReadResult(SocketReadStatus::DATA, serverTestHandshake()),
            new SocketReadResult(SocketReadStatus::DATA, serverTestClientFrame(Opcode::TEXT, 'stop')),
            new SocketReadResult(SocketReadStatus::DATA, serverTestClientFrame(Opcode::CLOSE, pack('n', 1001))),
        ]);
        $first = new ServerQueueListener('listener', $a);
        $second = new ServerQueueListener('listener', $b);
        $listeners = new class($first, $second) implements SocketListenerFactoryInterface {
            private array $listeners;
            public function __construct(SocketListenerInterface ...$listeners) { $this->listeners = $listeners; }
            public function listen(WebSocketOptionsInterface $options): SocketListenerInterface
            {
                return array_shift($this->listeners) ?? throw new LogicException('Unexpected server run.');
            }
        };
        $loop = new class(new SelectEventLoop(new ServerQueueSelector(), $clock, 0)) implements \Componenta\WebSocket\Loop\EventLoopInterface {
            public bool $injectFailure = true;
            /** @var list<\Componenta\WebSocket\Loop\LoopWatcherInterface|\Componenta\WebSocket\Loop\LoopTimerInterface> */
            public array $registrations = [];
            public function __construct(private readonly SelectEventLoop $delegate) {}
            public function onReadable(SocketInterface|SocketListenerInterface $socket, callable $callback): \Componenta\WebSocket\Loop\LoopWatcherInterface
            {
                $watcher = $this->delegate->onReadable($socket, $callback);
                $this->registrations[] = $watcher;
                if (!$socket instanceof SocketListenerInterface || !$this->injectFailure) {
                    return $watcher;
                }
                $this->injectFailure = false;
                return new class($watcher) implements \Componenta\WebSocket\Loop\LoopWatcherInterface {
                    public int|string $id { get => $this->delegate->id; }
                    public bool $enabled { get => $this->delegate->enabled; }
                    public function __construct(private readonly \Componenta\WebSocket\Loop\LoopWatcherInterface $delegate) {}
                    public function cancel(): void
                    {
                        $this->delegate->cancel();
                        throw new RuntimeException('listener cancellation failed');
                    }
                };
            }
            public function onWritable(SocketInterface $socket, callable $callback): \Componenta\WebSocket\Loop\LoopWatcherInterface
            {
                $watcher = $this->delegate->onWritable($socket, $callback);
                $this->registrations[] = $watcher;
                return $watcher;
            }
            public function delay(int $milliseconds, callable $callback): \Componenta\WebSocket\Loop\LoopTimerInterface
            {
                $timer = $this->delegate->delay($milliseconds, $callback);
                $this->registrations[] = $timer;
                return $timer;
            }
            public function defer(callable $callback): void { $this->delegate->defer($callback); }
            public function run(): void { $this->delegate->run(); }
            public function stop(): void { $this->delegate->stop(); }
        };
        $server = new Server($options, $listeners, $loop,
            new Handshake($options), new ConnectionFactory(new FrameCodec(), $options, new MessageAssemblerFactory()),
            new PendingConnectionFactory($clock), serverTestApplicationInvoker(), serverTestErrorFactory(), $clock);

        foreach ([$first, $second] as $index => $listener) {
            $application = new ServerRuntimeApplication(stopOnReceived: true);
            $application->server = $server;
            $fallback = $loop->delay(200, fn () => $server->stop());
            $server->run($application);
            $fallback->cancel();

            expect($application->connected)->toBe(1)
                ->and($application->received)->toBe(1)
                ->and($application->disconnected)->toBe(1)
                ->and($application->lastClose?->clean)->toBeTrue()
                ->and($listener->closed)->toBeTrue()
                ->and($application->errors)->toHaveCount($index === 0 ? 1 : 0);
            if ($index === 0) {
                expect($application->errors[0]->phase)->toBe(WebSocketErrorPhase::SHUTDOWN)
                    ->and($application->errors[0]->error->getMessage())->toBe('listener cancellation failed');
            }
            foreach ($loop->registrations as $registration) {
                expect($registration->enabled)->toBeFalse();
            }
            $loop->registrations = [];
        }
        expect($a->closed)->toBeTrue()->and($b->closed)->toBeTrue();
    });
});
