<?php

declare(strict_types=1);

use Componenta\WebSocket\Loop\SelectEventLoop;
use Componenta\WebSocket\Socket\SocketInterface;
use Componenta\WebSocket\Socket\SocketListenerInterface;
use Componenta\WebSocket\Socket\SocketReadResult;
use Componenta\WebSocket\Socket\SocketReadStatus;
use Componenta\WebSocket\Socket\SocketSelection;
use Componenta\WebSocket\Socket\SocketSelectorInterface;
use Componenta\WebSocket\Socket\SocketWriteResult;
use Componenta\WebSocket\Socket\SocketWriteStatus;
use Componenta\Clock\MonotonicClockInterface;
use Componenta\Clock\ManualMonotonicClock;

final class EventLoopTestClock implements MonotonicClockInterface
{
    private int $tick = 0;

    public function nowNanoseconds(): int|float
    {
        return ((float) $this->tick++) * 1_000_000;
    }
}

final class EventLoopTestSocket implements SocketInterface
{
    public bool $eof {
        get => false;
    }

    public function __construct(
        public int|string $id,
        public string $remoteAddress = '127.0.0.1:12345',
    ) {}

    public function read(int $maxBytes): SocketReadResult
    {
        return new SocketReadResult(SocketReadStatus::EMPTY);
    }

    public function write(string $bytes): SocketWriteResult
    {
        return new SocketWriteResult(SocketWriteStatus::WRITTEN, strlen($bytes));
    }

    public function close(): void {}
}

final class EventLoopTestListener implements SocketListenerInterface
{
    public function __construct(
        public int|string $id,
    ) {}

    public function accept(): ?SocketInterface
    {
        return null;
    }

    public function close(): void {}
}

final class EventLoopTestSelector implements SocketSelectorInterface
{
    public function assertSelectable(SocketInterface|SocketListenerInterface $target): void {}

    public function select(iterable $listeners, iterable $read, iterable $write, int $timeoutUsec): SocketSelection
    {
        $readableListeners = [];
        $readable = [];
        $writable = [];

        foreach ($listeners as $listener) {
            $readableListeners[$listener->id] = $listener;
        }

        foreach ($read as $socket) {
            $readable[$socket->id] = $socket;
        }

        foreach ($write as $socket) {
            $writable[$socket->id] = $socket;
        }

        return new SocketSelection($readableListeners, $readable, $writable);
    }
}

describe('WebSocket event loop', function () {
    it('schedules a whole-millisecond delay from a fractional reading of the shared clock', function () {
        $clock = new ManualMonotonicClock(1_250_000);
        $selector = new class($clock) implements SocketSelectorInterface {
            public array $timeouts = [];
            public function __construct(private readonly ManualMonotonicClock $clock) {}
            public function assertSelectable(SocketInterface|SocketListenerInterface $target): void {}
            public function select(iterable $listeners, iterable $read, iterable $write, int $timeoutUsec): SocketSelection
            {
                if ($this->timeouts !== []) {
                    throw new RuntimeException('Expected the timer to become due after the first poll.');
                }
                $this->timeouts[] = $timeoutUsec;
                $this->clock->advance($timeoutUsec * 1_000);

                return new SocketSelection([], [], []);
            }
        };
        $loop = new SelectEventLoop($selector, $clock, 100_000);
        $watcher = $loop->onReadable(new EventLoopTestSocket('idle'), static function (): void {});
        $firedAt = null;
        $loop->delay(1, function () use ($clock, $loop, &$firedAt): void {
            $firedAt = $clock->nowNanoseconds();
            $loop->stop();
        });
        $clock->advance(750_000);

        try {
            $loop->run();
            expect($selector->timeouts)->toBe([250])->and($firedAt)->toBe(2_250_000);
        } finally {
            $watcher->cancel();
        }
    });

    it('propagates failure to read the shared clock when scheduling', function () {
        $error = new RuntimeException('Monotonic clock unavailable.');
        $clock = new class($error) implements MonotonicClockInterface {
            public function __construct(private readonly RuntimeException $error) {}
            public function nowNanoseconds(): int|float
            {
                throw $this->error;
            }
        };
        $loop = new SelectEventLoop(new EventLoopTestSelector(), $clock);

        try {
            $loop->delay(1, static function (): void {});
            throw new RuntimeException('Expected the original clock failure.');
        } catch (RuntimeException $failure) {
            expect($failure)->toBe($error);
        }
    });

    it('dispatches readable listener, readable socket, and writable socket watchers', function () {
        $loop = new SelectEventLoop(new EventLoopTestSelector(), new EventLoopTestClock());
        $listener = new EventLoopTestListener('listener');
        $read = new EventLoopTestSocket('read');
        $write = new EventLoopTestSocket('write');
        $events = [];

        $loop->onReadable($listener, function () use (&$events): void {
            $events[] = 'listener';
        });
        $loop->onReadable($read, function () use (&$events): void {
            $events[] = 'read';
        });
        $loop->onWritable($write, function () use (&$events, $loop): void {
            $events[] = 'write';
            $loop->stop();
        });

        $loop->run();

        expect($events)->toBe(['listener', 'read', 'write']);
    });

    it('runs deferred callbacks and timers', function () {
        $loop = new SelectEventLoop(new EventLoopTestSelector(), new EventLoopTestClock());
        $events = [];

        $loop->defer(function () use (&$events): void {
            $events[] = 'defer';
        });
        $loop->delay(1, function () use (&$events, $loop): void {
            $events[] = 'timer';
            $loop->stop();
        });

        $loop->run();

        expect($events)->toBe(['defer', 'timer']);
    });

    it('stops dispatching ready watchers after stop is requested', function () {
        $loop = new SelectEventLoop(new EventLoopTestSelector(), new EventLoopTestClock());
        $listener = new EventLoopTestListener('listener');
        $read = new EventLoopTestSocket('read');
        $events = [];

        $loop->onReadable($listener, function () use (&$events, $loop): void {
            $events[] = 'listener';
            $loop->stop();
        });
        $loop->onReadable($read, function () use (&$events): void {
            $events[] = 'read';
        });

        $loop->run();

        expect($events)->toBe(['listener']);
    });

    it('does not dispatch due timers after a deferred callback stops the loop', function () {
        $loop = new SelectEventLoop(new EventLoopTestSelector(), new EventLoopTestClock());
        $events = [];

        $loop->delay(1, function () use (&$events): void {
            $events[] = 'timer';
        });
        $loop->defer(function () use (&$events, $loop): void {
            $events[] = 'stop';
            $loop->stop();
        });

        $loop->run();

        expect($events)->toBe(['stop']);
    });

    it('polls without waiting when a callback defers more work', function () {
        $selector = new class implements SocketSelectorInterface {
    public function assertSelectable(SocketInterface|SocketListenerInterface $target): void {}

            public array $timeouts = [];

            public function select(iterable $listeners, iterable $read, iterable $write, int $timeoutUsec): SocketSelection
            {
                $this->timeouts[] = $timeoutUsec;
                return new SocketSelection([], [], []);
            }
        };
        $loop = new SelectEventLoop($selector, new EventLoopTestClock(), 200000);
        $events = [];
        $loop->onReadable(new EventLoopTestSocket('read'), static function (): void {});
        $loop->defer(function () use ($loop, &$events): void {
            $events[] = 'first';
            $loop->defer(function () use ($loop, &$events): void {
                $events[] = 'second';
                $loop->stop();
            });
        });

        $loop->run();

        expect($events)->toBe(['first', 'second'])
            ->and($selector->timeouts)->toBe([0]);
    });

    it('rejects nested runs and remains reusable after a callback throws', function () {
        $loop = new SelectEventLoop(new EventLoopTestSelector(), new EventLoopTestClock());
        $loop->defer(fn () => $loop->run());

        expect(fn () => $loop->run())->toThrow(LogicException::class);

        $ran = false;
        $loop->defer(function () use (&$ran): void {
            $ran = true;
        });
        $loop->run();

        expect($ran)->toBeTrue();
    });

    it('releases callback state when cancelled watcher and timer handles are retained', function () {
        $loop = new SelectEventLoop(new EventLoopTestSelector(), new EventLoopTestClock());
        $watcherState = new stdClass();
        $timerState = new stdClass();
        $watcherReference = WeakReference::create($watcherState);
        $timerReference = WeakReference::create($timerState);
        $watcher = $loop->onReadable(new EventLoopTestSocket('read'), static function () use ($watcherState): void {});
        $timer = $loop->delay(100, static function () use ($timerState): void {});
        unset($watcherState, $timerState);

        expect($watcherReference->get())->not->toBeNull()
            ->and($timerReference->get())->not->toBeNull();

        $watcher->cancel();
        $timer->cancel();
        gc_collect_cycles();

        expect($watcher->enabled)->toBeFalse()
            ->and($timer->enabled)->toBeFalse()
            ->and($watcherReference->get())->toBeNull()
            ->and($timerReference->get())->toBeNull();
    });

    it('releases callback state and disables a one-shot timer before invoking the callback', function () {
        $loop = new SelectEventLoop(new EventLoopTestSelector(), new EventLoopTestClock(), 0);
        $state = new stdClass();
        $reference = WeakReference::create($state);
        $timer = null;
        $enabledDuringCallback = null;
        $timer = $loop->delay(1, static function () use ($state, &$timer, &$enabledDuringCallback): void {
            $enabledDuringCallback = $timer->enabled;
        });
        unset($state);

        $loop->run();
        gc_collect_cycles();

        expect($enabledDuringCallback)->toBeFalse()
            ->and($timer->enabled)->toBeFalse()
            ->and($reference->get())->toBeNull();
    });

    it('preserves not-yet-invoked deferred callbacks when an earlier callback throws', function () {
        $loop = new SelectEventLoop(new EventLoopTestSelector(), new EventLoopTestClock(), 0);
        $events = [];
        $loop->defer(static function () use ($loop, &$events): void {
            $loop->defer(static function () use (&$events): void {
                $events[] = 'new';
            });
            throw new RuntimeException('deferred failure');
        });
        $loop->defer(static function () use (&$events): void {
            $events[] = 'pending';
        });

        expect(fn () => $loop->run())->toThrow(RuntimeException::class, 'deferred failure')
            ->and($events)->toBe([]);

        $loop->run();

        expect($events)->toBe(['pending', 'new']);
    });


    it('recalculates timer deadlines after cancelling the earliest and scheduling new timers', function () {
        $clock = new class implements MonotonicClockInterface {
            public float $now = 0.0;
            public function nowNanoseconds(): int|float { return ($this->now) * 1_000_000; }
        };
        $selector = new class($clock) implements SocketSelectorInterface {
            public array $timeouts = [];
            public function __construct(private readonly MonotonicClockInterface $clock) {}
            public function assertSelectable(SocketInterface|SocketListenerInterface $target): void {}
            public function select(iterable $listeners, iterable $read, iterable $write, int $timeoutUsec): SocketSelection
            {
                if (count($this->timeouts) >= 8) {
                    throw new RuntimeException('Timer did not become due.');
                }
                $this->timeouts[] = $timeoutUsec;
                $this->clock->now += $timeoutUsec / 1000;
                return new SocketSelection([], [], []);
            }
        };
        $loop = new SelectEventLoop($selector, $clock, 100_000);
        $events = [];
        $watcher = $loop->onReadable(new EventLoopTestSocket('idle'), static function (): void {});
        $cancelled = $loop->delay(20, static function (): void {
            throw new RuntimeException('Cancelled timer invoked.');
        });
        $loop->delay(50, function () use (&$events, $loop): void {
            $events[] = 'last';
            $loop->stop();
        });
        $cancelled->cancel();
        $loop->delay(30, function () use (&$events, $loop): void {
            $events[] = 'first';
            $loop->delay(5, function () use (&$events): void {
                $events[] = 'new';
            });
        });

        try {
            $loop->run();

            expect($events)->toBe(['first', 'new', 'last'])
                ->and($selector->timeouts)->toBe([30_000, 5_000, 15_000]);
        } finally {
            $watcher->cancel();
        }
    });

    it('keeps due callbacks in registration order and handles cancellation during dispatch', function () {
        $clock = new class implements MonotonicClockInterface {
            public float $now = 0.0;
            public function nowNanoseconds(): int|float { return ($this->now) * 1_000_000; }
        };
        $selector = new class implements SocketSelectorInterface {
            public function assertSelectable(SocketInterface|SocketListenerInterface $target): void {}
            public function select(iterable $listeners, iterable $read, iterable $write, int $timeoutUsec): SocketSelection
            {
                throw new RuntimeException('No poll expected before due timer callbacks.');
            }
        };
        $loop = new SelectEventLoop($selector, $clock, 0);
        $events = [];
        $cancelled = null;
        $watcher = $loop->onReadable(new EventLoopTestSocket('idle'), static function (): void {});
        $loop->delay(50, function () use (&$events, &$cancelled, $loop): void {
            $events[] = 'registered first';
            $cancelled->cancel();
            $loop->delay(1, function () use (&$events, $loop): void {
                $events[] = 'new';
                $loop->stop();
            });
        });
        $cancelled = $loop->delay(10, static function (): void {
            throw new RuntimeException('Cancelled timer invoked.');
        });
        $loop->delay(20, function () use (&$events, $loop): void {
            $events[] = 'registered third';
            $loop->stop();
        });
        $clock->now = 60;

        try {
            $loop->run();
            expect($events)->toBe(['registered first', 'registered third']);
            $clock->now = 61;
            $loop->run();
            expect($events)->toBe(['registered first', 'registered third', 'new']);
        } finally {
            $watcher->cancel();
        }
    });


    it('keeps new time and timers outside the ready snapshot', function () {
        $clock = new class implements MonotonicClockInterface {
            public float $now = 0.0;
            public function nowNanoseconds(): int|float { return ($this->now) * 1_000_000; }
        };
        $loop = new SelectEventLoop(new EventLoopTestSelector(), $clock, 0);
        $events = [];
        $polls = 0;
        $watcher = $loop->onReadable(new EventLoopTestSocket('poll'), static function () use ($loop, &$polls): void {
            if (++$polls === 2) {
                $loop->stop();
            }
        });
        $loop->delay(30, static function () use (&$events): void {
            $events[] = 'previously waiting';
        });
        $loop->delay(9, static function () use ($loop, $clock, &$events): void {
            $events[] = 'registered first among ready';
            $clock->now = 40.0;
            $loop->delay(1, static function () use (&$events): void {
                $events[] = 'added by timer';
            });
            $clock->now = 41.0;
            $loop->defer(static function () use (&$events): void {
                $events[] = 'next pass';
            });
        });
        $loop->delay(5, static function () use (&$events): void {
            $events[] = 'registered second among ready';
        });
        $clock->now = 10.0;

        try {
            $loop->run();

            expect($events)->toBe([
                'registered first among ready',
                'registered second among ready',
                'next pass',
                'previously waiting',
                'added by timer',
            ])->and($polls)->toBe(2);
        } finally {
            $watcher->cancel();
        }
    });

    it('releases cancelled ready timer captures and preserves pending work across interruption', function (bool $throws) {
        $loop = new SelectEventLoop(new EventLoopTestSelector(), new EventLoopTestClock(), 0);
        $interruptedState = new stdClass();
        $cancelledState = new stdClass();
        $interruptedReference = WeakReference::create($interruptedState);
        $cancelledReference = WeakReference::create($cancelledState);
        $failure = new RuntimeException('Timer callback failed.');
        $cancelled = null;
        $first = $loop->delay(1, static function () use ($loop, $interruptedState, &$cancelled, $throws, $failure): void {
            $cancelled->cancel();
            if ($throws) {
                throw $failure;
            }
            $loop->stop();
        });
        $cancelled = $loop->delay(1, static function () use ($cancelledState): void {
            throw new LogicException('Cancelled timer invoked.');
        });
        $pendingRan = false;
        $pending = $loop->delay(1, static function () use ($loop, &$pendingRan): void {
            $pendingRan = true;
            $loop->stop();
        });
        unset($interruptedState, $cancelledState);

        $caught = null;
        try {
            $loop->run();
        } catch (RuntimeException $error) {
            $caught = $error;
        }

        expect($caught)->toBe($throws ? $failure : null)
            ->and($first->enabled)->toBeFalse()
            ->and($cancelled->enabled)->toBeFalse()
            ->and($interruptedReference->get())->toBeNull()
            ->and($cancelledReference->get())->toBeNull()
            ->and($pending->enabled)->toBeTrue()
            ->and($pendingRan)->toBeFalse();

        $loop->run();

        expect($pendingRan)->toBeTrue()
            ->and($pending->enabled)->toBeFalse();
    })->with(['stop' => [false], 'exception' => [true]]);

    it('prevents copying live registrations and the loop that owns them', function () {
        $loop = new SelectEventLoop(new EventLoopTestSelector(), new EventLoopTestClock(), 0);
        $calls = [];
        $timer = $loop->delay(1, static function () use (&$calls): void {
            $calls[] = 'timer';
        });
        $watcher = $loop->onReadable(new EventLoopTestSocket('read'), static function () use ($loop, &$calls): void {
            $calls[] = 'read';
            $loop->stop();
        });

        try {
            expect(fn () => clone $timer)->toThrow(Error::class)
                ->and(fn () => clone $watcher)->toThrow(Error::class)
                ->and(fn () => clone $loop)->toThrow(Error::class);
            $loop->run();

            expect($calls)->toBe(['timer', 'read'])
                ->and($timer->enabled)->toBeFalse()
                ->and($watcher->enabled)->toBeTrue();
        } finally {
            $timer->cancel();
            $watcher->cancel();
        }
    });

    it('caps a far future timer wait before converting milliseconds to integer microseconds', function () {
        $clock = new class implements MonotonicClockInterface {
            public function nowNanoseconds(): int|float { return 0.0; }
        };
        $selector = new class implements SocketSelectorInterface {
            public array $timeouts = [];
            public function assertSelectable(SocketInterface|SocketListenerInterface $target): void {}
            public function select(iterable $listeners, iterable $read, iterable $write, int $timeoutUsec): SocketSelection
            {
                $this->timeouts[] = $timeoutUsec;
                return new SocketSelection([], is_array($read) ? $read : iterator_to_array($read), []);
            }
        };
        $loop = new SelectEventLoop($selector, $clock, 200_000);
        $timer = $loop->delay(PHP_INT_MAX, static function (): void {
            throw new RuntimeException('Future timer fired early.');
        });
        $watcher = $loop->onReadable(new EventLoopTestSocket('ready'), static fn () => $loop->stop());

        try {
            $loop->run();
            expect($selector->timeouts)->toBe([200_000])
                ->and($timer->enabled)->toBeTrue();
        } finally {
            $timer->cancel();
            $watcher->cancel();
        }
    });

});
