<?php

declare(strict_types=1);

namespace Componenta\WebSocket\Loop;

use Componenta\Clock\MonotonicClockInterface;

use Componenta\WebSocket\Socket\SocketInterface;
use Componenta\WebSocket\Socket\SocketListenerInterface;
use Componenta\WebSocket\Socket\SocketSelectionInterface;
use Componenta\WebSocket\Socket\SocketSelectorInterface;

final class SelectEventLoop implements EventLoopInterface
{
    /** @var array<int|string, LoopWatcher> */
    private array $readableListeners = [];

    /** @var array<int|string, LoopWatcher> */
    private array $readableSockets = [];

    /** @var array<int|string, LoopWatcher> */
    private array $writableSockets = [];

    /** @var array<int|string, SocketListenerInterface> */
    private array $listenerTargets = [];

    /** @var array<int|string, SocketInterface> */
    private array $readTargets = [];

    /** @var array<int|string, SocketInterface> */
    private array $writeTargets = [];

    private readonly TimerQueue $timers;

    /** @var list<callable(): void> */
    private array $deferred = [];

    private bool $running = false;
    private bool $executing = false;
    private int $nextId = 1;

    public function __construct(
        private readonly SocketSelectorInterface $selector,
        private readonly MonotonicClockInterface $clock,
        private readonly int $idleTimeoutUsec = 200_000,
    ) {
        $this->timers = new TimerQueue();
    }

    public function onReadable(SocketInterface|SocketListenerInterface $socket, callable $callback): LoopWatcherInterface
    {
        if ($socket instanceof SocketListenerInterface) {
            if (($this->listenerTargets[$socket->id] ?? null) !== $socket) {
                $this->selector->assertSelectable($socket);
            }
            ($this->readableListeners[$socket->id] ?? null)?->cancel();
            $watcher = $this->createWatcher($callback, function (LoopWatcher $watcher) use ($socket): void {
                if (($this->readableListeners[$socket->id] ?? null) === $watcher) {
                    unset($this->readableListeners[$socket->id], $this->listenerTargets[$socket->id]);
                }
            });
            $this->readableListeners[$socket->id] = $watcher;
            $this->listenerTargets[$socket->id] = $socket;

            return $watcher;
        }

        if (($this->readTargets[$socket->id] ?? null) !== $socket
            && ($this->writeTargets[$socket->id] ?? null) !== $socket
        ) {
            $this->selector->assertSelectable($socket);
        }
        ($this->readableSockets[$socket->id] ?? null)?->cancel();
        $watcher = $this->createWatcher($callback, function (LoopWatcher $watcher) use ($socket): void {
            if (($this->readableSockets[$socket->id] ?? null) === $watcher) {
                unset($this->readableSockets[$socket->id], $this->readTargets[$socket->id]);
            }
        });
        $this->readableSockets[$socket->id] = $watcher;
        $this->readTargets[$socket->id] = $socket;

        return $watcher;
    }

    public function onWritable(SocketInterface $socket, callable $callback): LoopWatcherInterface
    {
        if (($this->readTargets[$socket->id] ?? null) !== $socket
            && ($this->writeTargets[$socket->id] ?? null) !== $socket
        ) {
            $this->selector->assertSelectable($socket);
        }
        ($this->writableSockets[$socket->id] ?? null)?->cancel();
        $watcher = $this->createWatcher($callback, function (LoopWatcher $watcher) use ($socket): void {
            if (($this->writableSockets[$socket->id] ?? null) === $watcher) {
                unset($this->writableSockets[$socket->id], $this->writeTargets[$socket->id]);
            }
        });
        $this->writableSockets[$socket->id] = $watcher;
        $this->writeTargets[$socket->id] = $socket;

        return $watcher;
    }

    public function delay(int $milliseconds, callable $callback): LoopTimerInterface
    {
        if ($milliseconds < 1) {
            throw new \InvalidArgumentException('Loop delay must be positive.');
        }

        $id = $this->nextId++;
        $timer = new LoopTimer(
            $id,
            ($this->clock->nowNanoseconds() / 1_000_000) + $milliseconds,
            $callback,
            function (LoopTimer $timer): void {
                $this->timers->remove($timer);
            },
        );
        $this->timers->add($timer);

        return $timer;
    }

    public function defer(callable $callback): void
    {
        $this->deferred[] = $callback;
    }

    public function run(): void
    {
        if ($this->executing) {
            throw new \LogicException('Event loop is already running.');
        }

        $this->executing = true;
        $this->running = true;

        try {
            while ($this->running) {
                if (!$this->runDeferred() || !$this->runDueTimers() || !$this->hasWork()) {
                    break;
                }

                $timeoutUsec = $this->nextTimeoutUsec();

                if ($this->listenerTargets === [] && $this->readTargets === [] && $this->writeTargets === []) {
                    if ($timeoutUsec > 0) {
                        usleep($timeoutUsec);
                    }
                    continue;
                }

                $this->pollSockets($timeoutUsec);
            }
        } finally {
            $this->running = false;
            $this->executing = false;
        }
    }

    public function stop(): void
    {
        $this->running = false;
    }

    private function createWatcher(callable $callback, \Closure $cancel): LoopWatcher
    {
        return new LoopWatcher($this->nextId++, $callback, $cancel);
    }

    private function runDeferred(): bool
    {
        $callbacks = $this->deferred;
        $this->deferred = [];

        foreach ($callbacks as $index => $callback) {
            $completed = false;
            try {
                $callback();
                $completed = true;
            } finally {
                if (!$completed || !$this->running) {
                    $this->deferred = array_merge(array_slice($callbacks, $index + 1), $this->deferred);
                }
            }

            if (!$this->running) {
                return false;
            }
        }
        return $this->running;
    }

    private function runDueTimers(): bool
    {
        $ready = $this->timers->readyIds(($this->clock->nowNanoseconds() / 1_000_000));
        foreach ($ready as $id) {
            $this->timers->get($id)?->invoke();

            if (!$this->running) {
                return false;
            }
        }
        return $this->running;
    }

    private function hasWork(): bool
    {
        return $this->deferred !== []
            || !$this->timers->isEmpty()
            || $this->listenerTargets !== []
            || $this->readTargets !== []
            || $this->writeTargets !== [];
    }

    private function nextTimeoutUsec(): int
    {
        if ($this->deferred !== []) {
            return 0;
        }

        if ($this->timers->isEmpty()) {
            return $this->idleTimeoutUsec;
        }

        $now = ($this->clock->nowNanoseconds() / 1_000_000);
        $dueAt = $this->timers->nextDeadline();

        if ($dueAt === null) {
            return $this->idleTimeoutUsec;
        }

        // Clamp before converting to int: a far-future deadline can exceed
        // the representable microsecond range even with a valid delay.
        $timerTimeoutUsec = ($dueAt - $now) * 1000;
        if ($timerTimeoutUsec >= $this->idleTimeoutUsec) {
            return $this->idleTimeoutUsec;
        }

        return (int) max(0.0, $timerTimeoutUsec);
    }

    private function pollSockets(int $timeoutUsec): void
    {
        try {
            $selection = $this->selector->select(
                $this->listenerTargets,
                $this->readTargets,
                $this->writeTargets,
                $timeoutUsec,
            );
        } catch (\Throwable $cause) {
            throw new SocketPollingException($cause);
        }

        if ($this->running) {
            $this->dispatchSelection($selection);
        }
    }

    private function dispatchSelection(SocketSelectionInterface $selection): void
    {
        foreach ($selection->readableListeners as $listener) {
            $id = $listener->id;
            $watcher = $this->readableListeners[$id] ?? null;

            if ($watcher?->enabled === true && ($this->listenerTargets[$id] ?? null) === $listener) {
                $watcher->invoke();

                if (!$this->running) {
                    return;
                }
            }
        }

        foreach ($selection->readable as $socket) {
            $id = $socket->id;
            $watcher = $this->readableSockets[$id] ?? null;

            if ($watcher?->enabled === true && ($this->readTargets[$id] ?? null) === $socket) {
                $watcher->invoke();

                if (!$this->running) {
                    return;
                }
            }
        }

        foreach ($selection->writable as $socket) {
            $id = $socket->id;
            $watcher = $this->writableSockets[$id] ?? null;

            if ($watcher?->enabled === true && ($this->writeTargets[$id] ?? null) === $socket) {
                $watcher->invoke();

                if (!$this->running) {
                    return;
                }
            }
        }
    }

    private function __clone(): void {}
}
