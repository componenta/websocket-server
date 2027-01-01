<?php

declare(strict_types=1);

namespace Componenta\WebSocket\Loop;

use Componenta\Clock\MonotonicClockInterface;
use Componenta\WebSocket\Socket\SocketInterface;
use Componenta\WebSocket\Socket\SocketListenerInterface;
use Componenta\WebSocket\Socket\StreamSocketInterface;
use Componenta\WebSocket\Socket\StreamSocketListenerInterface;
use Revolt\EventLoop;
use Revolt\EventLoop\Driver;

final class RevoltEventLoop implements CooperativeEventLoopInterface
{
    private readonly Driver $driver;
    private ?RevoltRun $run = null;

    /** @var array<int, \Closure(RevoltRun): string> */
    private array $streamRegistrations = [];
    /** @var array<int, LoopTimer> */
    private array $timers = [];
    /** @var array<string, LoopWatcher> */
    private array $watchers = [];
    /** @var array<int, array<int, true>> */
    private array $streamWatchers = [];
    /** @var array<int, true> */
    private array $busyStreams = [];
    /** @var \SplQueue<callable(): void> */
    private readonly \SplQueue $deferred;
    private int $nextId = 1;

    public function __construct(private readonly MonotonicClockInterface $clock, ?Driver $driver = null)
    {
        if (!class_exists(EventLoop::class)) {
            throw new \LogicException('RevoltEventLoop requires the revolt/event-loop package. Install it with composer require revolt/event-loop.');
        }

        $this->driver = $driver ?? EventLoop::getDriver();
        $this->deferred = new \SplQueue();
    }

    public function createScope(): EventLoopInterface
    {
        return new self($this->clock, $this->driver);
    }

    public function onReadable(SocketInterface|SocketListenerInterface $socket, callable $callback): LoopWatcherInterface
    {
        $prefix = $socket instanceof SocketListenerInterface ? 'listener:' : 'read:';
        return $this->watch($socket, $prefix . $socket->id, $callback, writable: false);
    }

    public function onWritable(SocketInterface $socket, callable $callback): LoopWatcherInterface
    {
        return $this->watch($socket, 'write:' . $socket->id, $callback, writable: true);
    }

    public function delay(int $milliseconds, callable $callback): LoopTimerInterface
    {
        if ($milliseconds < 1) {
            throw new \InvalidArgumentException('Loop delay must be positive.');
        }

        $id = $this->nextId++;
        $now = $this->clock->nowNanoseconds() / 1_000_000;
        $timer = new LoopTimer(
            $id,
            $now + $milliseconds,
            $callback,
            fn () => $this->cancel($id),
        );
        $run = $this->run;
        if ($run !== null && !$run->stopped) {
            $run->registrations[$id] = $this->installTimer($run, $timer, $now);
        }
        $this->timers[$id] = $timer;

        return $timer;
    }

    public function defer(callable $callback): void
    {
        $this->deferred->enqueue($callback);
        if ($this->run !== null) {
            $this->scheduleDeferred($this->run);
        }
    }

    public function run(): void
    {
        if ($this->run !== null) {
            throw new \LogicException('Event loop is already running.');
        }
        if (!$this->hasWork()) {
            return;
        }

        $this->run = $run = new RevoltRun($this->driver->getSuspension());
        try {
            foreach ($this->streamRegistrations as $id => $install) {
                $run->registrations[$id] = $install($run);
            }
            $this->scheduleDeferred($run);
            $this->installPendingTimers($run);
            $run->completion->suspend();
            if ($run->failure !== null) {
                throw $run->failure;
            }
        } finally {
            $run->stopped = true;
            $this->run = null;
            foreach ($run->registrations as $nativeId) {
                $this->driver->cancel($nativeId);
            }
            if ($run->deferred !== null) {
                $this->driver->cancel($run->deferred);
            }
        }
    }

    public function stop(): void
    {
        $run = $this->run;
        if ($run !== null && !$run->stopped) {
            $run->stopped = true;
            $this->completeIfDone($run);
        }
    }

    private function watch(
        SocketInterface|SocketListenerInterface $socket,
        string $key,
        callable $callback,
        bool $writable,
    ): LoopWatcherInterface {
        if (!$socket instanceof StreamSocketInterface && !$socket instanceof StreamSocketListenerInterface) {
            throw new \InvalidArgumentException('Revolt requires a stream socket or stream listener.');
        }
        $stream = $socket->resource;
        if (!is_resource($stream) || get_resource_type($stream) !== 'stream'
            || !str_contains(stream_get_meta_data($stream)['stream_type'], 'socket')
        ) {
            throw new \InvalidArgumentException('Revolt requires an open socket stream.');
        }

        ($this->watchers[$key] ?? null)?->cancel();
        $id = $this->nextId++;
        $streamId = get_resource_id($stream);
        $watcher = new LoopWatcher($id, $callback, function () use ($id, $key, $streamId): void {
            unset($this->watchers[$key], $this->streamWatchers[$streamId][$id]);
            if ($this->streamWatchers[$streamId] === []) {
                unset($this->streamWatchers[$streamId]);
            }
            $this->cancel($id);
        });
        $this->watchers[$key] = $watcher;
        $this->streamWatchers[$streamId][$id] = true;

        try {
            $this->registerStream($id, function (RevoltRun $run) use ($watcher, $stream, $streamId, $writable): string {
                if (get_resource_type($stream) !== 'stream') {
                    throw new \InvalidArgumentException('Revolt cannot watch a closed socket stream.');
                }
                $invoke = fn () => $this->dispatch($run, fn () => $this->dispatchStream($run, $streamId, $watcher));
                $nativeId = $writable ? $this->driver->onWritable($stream, $invoke) : $this->driver->onReadable($stream, $invoke);
                if (isset($this->busyStreams[$streamId])) {
                    $this->driver->disable($nativeId);
                }
                return $nativeId;
            });
        } catch (\Throwable $error) {
            $watcher->cancel();
            throw $error;
        }

        return $watcher;
    }

    private function dispatchStream(RevoltRun $run, int $streamId, LoopWatcher $watcher): void
    {
        if (!$watcher->enabled || isset($this->busyStreams[$streamId])) {
            return;
        }

        // A pending handshake can replace its reader while still handling
        // input or writing the upgrade. Hold both directions until it returns.
        $this->busyStreams[$streamId] = true;
        try {
            $this->setStreamWatchersEnabled($run, $streamId, false);
            $watcher->invoke();
        } finally {
            unset($this->busyStreams[$streamId]);
            $active = $this->run;
            if ($active !== null && !$active->stopped) {
                $this->setStreamWatchersEnabled($active, $streamId, true);
            }
        }
    }

    private function setStreamWatchersEnabled(RevoltRun $run, int $streamId, bool $enabled): void
    {
        foreach ($this->streamWatchers[$streamId] ?? [] as $id => $_) {
            $nativeId = $run->registrations[$id] ?? null;
            if ($nativeId === null) {
                continue;
            }
            if ($enabled) {
                $this->driver->enable($nativeId);
            } else {
                $this->driver->disable($nativeId);
            }
        }
    }

    /** @param \Closure(RevoltRun): string $install */
    private function registerStream(int $id, \Closure $install): void
    {
        $run = $this->run;
        if ($run !== null && !$run->stopped) {
            $run->registrations[$id] = $install($run);
        }
        $this->streamRegistrations[$id] = $install;
    }

    private function installPendingTimers(RevoltRun $run): void
    {
        if ($this->timers === []) {
            return;
        }

        // Revolt runs FIFO defers before delays. Use one cutoff so a later
        // deadline cannot move ahead of a delay while installing the batch.
        if (count($this->timers) > 1) {
            uasort($this->timers, static fn (LoopTimer $a, LoopTimer $b): int => $a->dueAtMs <=> $b->dueAtMs);
        }
        $now = $this->clock->nowNanoseconds() / 1_000_000;
        foreach ($this->timers as $id => $timer) {
            $run->registrations[$id] = $this->installTimer($run, $timer, $now);
        }
    }

    private function installTimer(RevoltRun $run, LoopTimer $timer, float $now): string
    {
        $remainingMs = $timer->dueAtMs - $now;
        $invoke = fn () => $this->dispatch($run, $timer->invoke(...));
        return $remainingMs <= 0 ? $this->driver->defer($invoke) : $this->driver->delay($remainingMs / 1000, $invoke);
    }

    private function cancel(int $id): void
    {
        unset($this->streamRegistrations[$id], $this->timers[$id]);
        $run = $this->run;
        if ($run !== null) {
            if (isset($run->registrations[$id])) {
                $this->driver->cancel($run->registrations[$id]);
                unset($run->registrations[$id]);
            }
            $this->completeIfDone($run);
        }
    }

    private function scheduleDeferred(RevoltRun $run): void
    {
        if ($run->stopped || $run->deferred !== null || $this->deferred->isEmpty()) {
            return;
        }

        $run->deferred = $this->driver->defer(function () use ($run): void {
            $this->dispatch($run, function () use ($run): void {
                $ready = $this->deferred->count();
                while ($ready-- > 0 && !$run->stopped) {
                    ($this->deferred->dequeue())();
                }
            });
            $run->deferred = null;
            if ($this->run === $run) {
                $this->scheduleDeferred($run);
            }
        });
    }

    private function dispatch(RevoltRun $run, callable $callback): void
    {
        if ($this->run !== $run || $run->stopped) {
            return;
        }
        ++$run->inFlight;
        try {
            $callback();
        } catch (\Throwable $error) {
            if ($this->run === $run) {
                $run->failure ??= $error;
                $this->stop();
            }
        } finally {
            --$run->inFlight;
            $this->completeIfDone($run);
        }
    }

    private function completeIfDone(RevoltRun $run): void
    {
        if ($this->run !== $run || $run->completionQueued || !$this->isDone($run)) {
            return;
        }
        $run->completionQueued = true;
        $this->driver->queue(function () use ($run): void {
            if ($this->run !== $run) {
                return;
            }
            if ($this->isDone($run)) {
                $run->stopped = true;
                $run->completion->resume();
            } else {
                $run->completionQueued = false;
            }
        });
    }

    private function isDone(RevoltRun $run): bool
    {
        return $run->stopped || ($run->inFlight === 0 && !$this->hasWork());
    }

    private function hasWork(): bool
    {
        return $this->streamRegistrations !== [] || $this->timers !== [] || !$this->deferred->isEmpty();
    }

    private function __clone(): void {}
}
