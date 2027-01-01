<?php

declare(strict_types=1);

namespace Componenta\WebSocket\Transport;

use Componenta\Clock\MonotonicClockInterface;
use Componenta\WebSocket\Application\Error\WebSocketErrorPhase;
use Componenta\WebSocket\Connection\ConnectionInterface;
use Componenta\WebSocket\Connection\TransportConnectionInterface;
use Componenta\WebSocket\Protocol\CloseCode;
use Componenta\WebSocket\Protocol\CloseInfo;
use Componenta\WebSocket\Protocol\Message;

/** @internal Owns connection-specific runtime registrations and heartbeat state. */
final class ActiveSession
{
    public readonly SessionWatchers $watchers;
    public readonly ConnectionInterface $application;
    public private(set) bool $announced = false;
    public private(set) bool $processingInput = false;
    public private(set) float $lastActivityAt;
    private ?float $queuedPingAt = null;
    private ?float $sentPingAt = null;
    private bool $shutdownInitiated = false;
    /** @var list<array{WebSocketErrorPhase, \Throwable}> */
    private array $failures = [];

    public function __construct(
        public readonly TransportConnectionInterface $connection,
        private readonly MonotonicClockInterface $clock,
        private readonly bool $cooperative,
    ) {
        $this->lastActivityAt = $this->nowMs();
        $this->watchers = new SessionWatchers();
        $this->application = $connection->application;
    }

    public function beginShutdown(): bool
    {
        if ($this->connection->closing || $this->connection->closed) {
            return true;
        }

        $this->shutdownInitiated = $this->connection->close(CloseCode::GOING_AWAY, 'Server shutdown')->accepted;
        return $this->shutdownInitiated;
    }

    public function shutdownCloseInfo(): CloseInfo
    {
        return $this->shutdownInitiated
            ? CloseInfo::serverShutdown()
            : ($this->connection->closeInfo ?? CloseInfo::serverShutdown());
    }

    public function announce(): void
    {
        $this->announced = true;
    }

    public function recordFailure(WebSocketErrorPhase $phase, \Throwable $error): void
    {
        $this->failures[] = [$phase, $error];
    }

    /** @return list<array{WebSocketErrorPhase, \Throwable}> */
    public function takeFailures(): array
    {
        $failures = $this->failures;
        $this->failures = [];
        return $failures;
    }

    public function cancelWatchers(): void
    {
        foreach ($this->watchers->cancelAll() as $error) {
            $this->recordFailure(WebSocketErrorPhase::SHUTDOWN, $error);
        }
    }

    /** Finish every cleanup step before an application error reporter can suspend. */
    public function retire(CloseInfo $close): void
    {
        $this->cancelWatchers();
        try {
            $this->connection->setWriteNotifier(null);
        } catch (\Throwable $error) {
            $this->recordFailure(WebSocketErrorPhase::SHUTDOWN, $error);
        }
        try {
            $this->connection->markClosed($close);
        } catch (\Throwable $error) {
            $this->recordFailure(WebSocketErrorPhase::SHUTDOWN, $error);
        }
        try {
            $this->connection->socket->close();
        } catch (\Throwable $error) {
            $this->recordFailure(WebSocketErrorPhase::SHUTDOWN, $error);
        }
    }

    private function nowMs(): float
    {
        return $this->clock->nowNanoseconds() / 1_000_000;
    }

    /** @param \Closure(Message): void $onMessage */
    public function receiveBytes(string $bytes, \Closure $onMessage): void
    {
        $this->lastActivityAt = $this->nowMs();
        $this->processInput(fn () => $this->connection->receiveBytes($bytes, $onMessage));
        if (!$this->connection->awaitingPong) {
            $this->clearHeartbeat();
        } elseif ($this->cooperative) {
            $this->resumeHeartbeat();
        }
    }

    /**
     * @template T
     * @param \Closure(): T $callback
     * @return T
     */
    public function processInput(\Closure $callback): mixed
    {
        $this->processingInput = true;
        try {
            return $callback();
        } finally {
            $this->processingInput = false;
        }
    }

    public function queuePing(string $payload): bool
    {
        if (!$this->connection->ping($payload)->accepted) {
            return false;
        }

        $this->queuedPingAt = $this->nowMs();
        return true;
    }

    public function afterFlush(): void
    {
        if ($this->connection->pingSent && $this->queuedPingAt !== null) {
            $this->queuedPingAt = null;
            $this->sentPingAt = $this->nowMs();
        }
    }

    public function clearHeartbeat(): void
    {
        $this->queuedPingAt = $this->sentPingAt = null;
    }

    /** Exclude time when the handler owned both I/O directions, keeping the time already spent waiting. */
    private function resumeHeartbeat(): void
    {
        $paused = $this->nowMs() - $this->lastActivityAt;
        if ($this->queuedPingAt !== null) {
            $this->queuedPingAt += $paused;
        }
        if ($this->sentPingAt !== null) {
            $this->sentPingAt += $paused;
        }
    }

    public function heartbeatFailure(float $now, int $timeoutMs): ?CloseInfo
    {
        if ($this->processingInput) {
            return null;
        }

        if ($this->queuedPingAt !== null && $now - $this->queuedPingAt >= $timeoutMs) {
            return CloseInfo::transport('WebSocket ping write timeout.');
        }

        if ($this->sentPingAt !== null && $now - $this->sentPingAt >= $timeoutMs) {
            return CloseInfo::transport('WebSocket pong timeout.');
        }

        return null;
    }
}
