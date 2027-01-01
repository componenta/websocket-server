<?php

declare(strict_types=1);

namespace Componenta\WebSocket\Transport;

use Componenta\Clock\MonotonicClockInterface;
use Componenta\WebSocket\Loop\EventLoopInterface;
use Componenta\WebSocket\Protocol\CloseInfo;
use Componenta\WebSocket\Protocol\Message;
use Componenta\WebSocket\Socket\SocketReadStatus;

/** @internal Drains nonblocking close handshakes within a shared shutdown deadline. */
final readonly class ShutdownCoordinator
{
    public function __construct(private MonotonicClockInterface $clock) {}

    /**
     * @param \Closure(ActiveSession, CloseInfo): void $close
     * @param \Closure(ActiveSession, \Throwable): void $report
     */
    public function drain(
        ServerRunState $state,
        int $timeoutMs,
        \Closure $close,
        \Closure $report,
        ?EventLoopInterface $loop = null,
    ): void {
        $deadline = ($this->clock->nowNanoseconds() / 1_000_000) + $timeoutMs;

        foreach ($state->active() as $session) {
            $connection = $session->connection;
            try {
                $connection->setWriteNotifier(null);
                if (!$session->beginShutdown()) {
                    $close($session, CloseInfo::transport('Unable to queue shutdown close frame.'));
                }
            } catch (\Throwable $error) {
                $report($session, $error);
                $close($session, CloseInfo::transport('Unable to begin shutdown close.'));
            }
        }

        if ($loop !== null) {
            $this->drainCooperatively($loop, $state, $deadline, $timeoutMs, $close, $report);
        } elseif ($timeoutMs > 0) {
            $this->drainSynchronously($state, $deadline, $close, $report);
        }

        foreach ($state->active() as $session) {
            $close($session, $session->shutdownCloseInfo());
        }
    }

    /**
     * @param \Closure(ActiveSession, CloseInfo): void $close
     * @param \Closure(ActiveSession, \Throwable): void $report
     */
    private function drainSynchronously(ServerRunState $state, float $deadline, \Closure $close, \Closure $report): void
    {
        while ($state->activeCount() > 0 && ($this->clock->nowNanoseconds() / 1_000_000) < $deadline) {
            $progress = false;
            foreach ($state->active() as $session) {
                if (($this->clock->nowNanoseconds() / 1_000_000) >= $deadline) {
                    break;
                }

                $progress = $this->advance($session, true, $close, $report) || $progress;
            }

            if (!$progress) {
                $this->pauseBeforeRetry($state, $deadline);
            }
        }
    }

    /**
     * @param \Closure(ActiveSession, CloseInfo): void $close
     * @param \Closure(ActiveSession, \Throwable): void $report
     */
    private function drainCooperatively(
        EventLoopInterface $loop,
        ServerRunState $state,
        float $deadline,
        int $timeoutMs,
        \Closure $close,
        \Closure $report,
    ): void {
        $remaining = $deadline - ($this->clock->nowNanoseconds() / 1_000_000);
        if ($state->activeCount() === 0 || $remaining <= 0) {
            return;
        }

        $complete = static function (ActiveSession $session, CloseInfo $info) use ($close, $loop, $state): void {
            $close($session, $info);
            if ($state->activeCount() === 0) {
                $loop->stop();
            }
        };
        $timer = $loop->delay((int) min($timeoutMs, max(1.0, ceil($remaining))), $loop->stop(...));
        try {
            foreach ($state->active() as $session) {
                $socket = $session->connection->socket;
                $write = function () use ($state, $session, $complete, $report): void {
                    if ($state->hasActive($session)) {
                        $this->advance($session, false, $complete, $report);
                        if (!$session->connection->needsWrite) {
                            $session->watchers->cancelWrite();
                        }
                    }
                };
                if ($session->connection->needsWrite) {
                    $session->watchers->watchWrite($loop, $socket, $write);
                }
                // A suspended receive owns the decoder. A busy session can
                // send its Close, then the common deadline releases it.
                if (!$session->processingInput) {
                    $session->watchers->watchRead($loop, $socket, function () use ($state, $session, $loop, $socket, $write, $complete, $report): void {
                        if (!$state->hasActive($session)) {
                            return;
                        }
                        $this->advance($session, true, $complete, $report);
                        if ($state->hasActive($session) && $session->connection->needsWrite) {
                            $session->watchers->watchWrite($loop, $socket, $write);
                        }
                    });
                }
            }
            $loop->run();
        } finally {
            $timer->cancel();
        }
    }

    /**
     * @param \Closure(ActiveSession, CloseInfo): void $close
     * @param \Closure(ActiveSession, \Throwable): void $report
     */
    private function advance(ActiveSession $session, bool $read, \Closure $close, \Closure $report): bool
    {
        $connection = $session->connection;
        try {
            $queuedBefore = $connection->queuedBytes;
            if ($connection->needsWrite && !$connection->flush()) {
                throw new \RuntimeException('Unable to write shutdown close frame.');
            }
            $progress = $connection->queuedBytes < $queuedBefore;

            if ($read && !$connection->readyToClose) {
                $input = $connection->socket->read(8192);
                if ($input->status === SocketReadStatus::DATA) {
                    $connection->receiveBytes($input->bytes, static function (Message $message): void {});
                    $progress = true;
                } elseif ($input->status === SocketReadStatus::ERROR) {
                    $reason = $input->reason ?? 'Unable to read during WebSocket shutdown.';
                    $report($session, new \RuntimeException($reason));
                    $close($session, CloseInfo::transport($reason));
                    return true;
                } elseif ($input->status === SocketReadStatus::CLOSED) {
                    $close($session, CloseInfo::transport($input->reason ?? 'Socket closed during shutdown.'));
                    return true;
                }
            }

            if ($connection->readyToClose) {
                $close($session, $session->shutdownCloseInfo());
                return true;
            }

            return $progress;
        } catch (\Throwable $error) {
            $report($session, $error);
            $close($session, CloseInfo::transport('WebSocket shutdown I/O failed.'));
            return true;
        }
    }

    private function pauseBeforeRetry(ServerRunState $state, float $deadline): void
    {
        // A close callback may have removed the last active session.
        if ($state->activeCount() === 0) {
            return;
        }
        $remainingMs = $deadline - ($this->clock->nowNanoseconds() / 1_000_000);
        $waitUsec = (int) (max(0.0, min(1.0, $remainingMs)) * 1000);
        if ($waitUsec > 0) {
            usleep($waitUsec);
        }
    }
}
