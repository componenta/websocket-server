<?php

declare(strict_types=1);

use Componenta\Clock\ManualMonotonicClock;
use Componenta\Clock\MonotonicClockInterface as NanosecondClockInterface;
use Componenta\WebSocket\Loop\MonotonicClock;

it('adapts the shared clock to fractional milliseconds without retaining stale readings', function (): void {
    $source = new ManualMonotonicClock(1_250_000);
    $clock = new MonotonicClock($source);

    expect($clock->nowMilliseconds())->toBe(1.25);
    $source->advance(500_000);
    expect($clock->nowMilliseconds())->toBe(1.75);
    $source->advance(250_000);
    expect($clock->nowMilliseconds())->toBe(2.0);
});

it('preserves approximate nanosecond readings on 32-bit platforms', function (): void {
    $source = new class implements NanosecondClockInterface {
        public function nowNanoseconds(): float
        {
            return 1_500_000.0;
        }
    };

    expect((new MonotonicClock($source))->nowMilliseconds())->toBe(1.5);
});

it('propagates clock failures instead of falling back to wall time', function (): void {
    $error = new RuntimeException('Monotonic clock unavailable.');
    $source = new class($error) implements NanosecondClockInterface {
        public function __construct(private RuntimeException $error) {}
        public function nowNanoseconds(): int
        {
            throw $this->error;
        }
    };
    $caught = null;
    try {
        (new MonotonicClock($source))->nowMilliseconds();
    } catch (RuntimeException $failure) {
        $caught = $failure;
    }

    expect($caught)->toBe($error);
});
