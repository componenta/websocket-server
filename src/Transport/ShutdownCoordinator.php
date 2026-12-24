<?php

declare(strict_types=1);

namespace Componenta\WebSocket\Transport;

use Componenta\Clock\MonotonicClockInterface;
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
    public function drain(ServerRunState $state, int $timeoutMs, \Closure $close, \Closure $report): void
    {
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

        while ($state->activeCount() > 0 && ($this->clock->nowNanoseconds() / 1_000_000) < $deadline) {
            $progress = false;
            foreach ($state->active() as $session) {
                if (($this->clock->nowNanoseconds() / 1_000_000) >= $deadline) {
                    break;
                }

                $connection = $session->connection;
                try {
                    $queuedBefore = $connection->queuedBytes;
                    if ($connection->needsWrite && !$connection->flush()) {
                        throw new \RuntimeException('Unable to write shutdown close frame.');
                    }
                    $progress = $progress || $connection->queuedBytes < $queuedBefore;

                    if (!$connection->readyToClose) {
                        $read = $connection->socket->read(8192);
                        if ($read->status === SocketReadStatus::DATA) {
                            $connection->receiveBytes($read->bytes, static function (Message $message): void {});
                            $progress = true;
                        } elseif ($read->status === SocketReadStatus::ERROR) {
                            $reason = $read->reason ?? 'Unable to read during WebSocket shutdown.';
                            $report($session, new \RuntimeException($reason));
                            $close($session, CloseInfo::transport($reason));
                            continue;
                        } elseif ($read->status === SocketReadStatus::CLOSED) {
                            $close($session, CloseInfo::transport($read->reason ?? 'Socket closed during shutdown.'));
                            continue;
                        }
                    }

                    if ($connection->readyToClose) {
                        $close($session, $session->shutdownCloseInfo());
                    }
                } catch (\Throwable $error) {
                    $report($session, $error);
                    $close($session, CloseInfo::transport('WebSocket shutdown I/O failed.'));
                }
            }

            if (!$progress) {
                $this->pauseBeforeRetry($state, $deadline);
            }
        }

        foreach ($state->active() as $session) {
            $close($session, $session->shutdownCloseInfo());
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
