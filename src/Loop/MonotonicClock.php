<?php

declare(strict_types=1);

namespace Componenta\WebSocket\Loop;

use Componenta\Clock\MonotonicClock as NativeClock;
use Componenta\Clock\MonotonicClockInterface as NanosecondClockInterface;

/** Adapts the shared monotonic nanosecond source to the existing millisecond API. */
final readonly class MonotonicClock implements MonotonicClockInterface
{
    public function __construct(private NanosecondClockInterface $clock = new NativeClock())
    {
    }

    public function nowMilliseconds(): float
    {
        return $this->clock->nowNanoseconds() / 1_000_000;
    }
}
