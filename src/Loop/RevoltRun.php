<?php

declare(strict_types=1);

namespace Componenta\WebSocket\Loop;

use Revolt\EventLoop\Suspension;

/** @internal Registrations installed in the host driver during one run. */
final class RevoltRun
{
    /** @var array<int, string> */
    public array $registrations = [];
    public ?string $deferred = null;
    public int $inFlight = 0;
    public bool $stopped = false;
    public bool $completionQueued = false;
    public ?\Throwable $failure = null;

    /** @param Suspension<mixed> $completion */
    public function __construct(public readonly Suspension $completion) {}
}
