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

    /** @param \Closure(ActiveSession, CloseInfo, ?\Throwable=): void $close */
    public function drain(
        ServerRunState $state,
        int $timeoutMs,
        \Closure $close,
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
                $close($session, CloseInfo::transport('Unable to begin shutdown close.'), $error);
            }
        }

        if ($loop !== null) {
            $this->drainCooperatively($loop, $state, $deadline, $timeoutMs, $close);
        } elseif ($timeoutMs > 0) {
            $this->drainSynchronously($state, $deadline, $close);
        }
    }

    /**
     * All sockets are retired before entering any application callback. On a
     * cooperative loop start each callback independently and let the host own
     * any suspended continuations after the last callback has started.
     * @param list<\Closure(): void> $callbacks
     */
    public function notify(array $callbacks, ?EventLoopInterface $loop): void
    {
        if ($callbacks === []) {
            return;
        }
        try {
            if ($loop !== null) {
                foreach (array_keys($callbacks) as $index) {
                    $loop->defer(static function () use (&$callbacks, $index): void {
                        $callback = $callbacks[$index];
                        unset($callbacks[$index]);
                        $callback();
                    });
                }
                $loop->defer($loop->stop(...));
                $loop->run();
            }
        } finally {
            // Synchronous loop, or notifications left after a scheduler failure.
            foreach ($callbacks as $callback) {
                $callback();
            }
        }
    }

    /** @param \Closure(ActiveSession, CloseInfo, ?\Throwable=): void $close */
    private function drainSynchronously(ServerRunState $state, float $deadline, \Closure $close): void
    {
        while ($state->activeCount() > 0 && ($this->clock->nowNanoseconds() / 1_000_000) < $deadline) {
            $progress = false;
            foreach ($state->active() as $session) {
                if (($this->clock->nowNanoseconds() / 1_000_000) >= $deadline) {
                    break;
                }

                $progress = $this->advance($session, true, $close) || $progress;
            }

            if (!$progress) {
                $this->pauseBeforeRetry($state, $deadline);
            }
        }
    }

    /** @param \Closure(ActiveSession, CloseInfo, ?\Throwable=): void $close */
    private function drainCooperatively(
        EventLoopInterface $loop,
        ServerRunState $state,
        float $deadline,
        int $timeoutMs,
        \Closure $close,
    ): void {
        $remaining = $deadline - ($this->clock->nowNanoseconds() / 1_000_000);
        if ($state->activeCount() === 0 || $remaining <= 0) {
            return;
        }

        $complete = static function (ActiveSession $session, CloseInfo $info, ?\Throwable $error = null) use ($close, $loop, $state): void {
            $close($session, $info, $error);
            if ($state->activeCount() === 0) {
                $loop->stop();
            }
        };
        $timer = $loop->delay((int) min($timeoutMs, max(1.0, ceil($remaining))), $loop->stop(...));
        try {
            foreach ($state->active() as $session) {
                $socket = $session->connection->socket;
                $write = function () use ($state, $session, $complete): void {
                    if ($state->hasActive($session)) {
                        $this->advance($session, false, $complete);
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
                    $session->watchers->watchRead($loop, $socket, function () use ($state, $session, $loop, $socket, $write, $complete): void {
                        if (!$state->hasActive($session)) {
                            return;
                        }
                        $this->advance($session, true, $complete);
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

    /** @param \Closure(ActiveSession, CloseInfo, ?\Throwable=): void $close */
    private function advance(ActiveSession $session, bool $read, \Closure $close): bool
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
                    $close($session, CloseInfo::transport($reason), new \RuntimeException($reason));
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
            $close($session, CloseInfo::transport('WebSocket shutdown I/O failed.'), $error);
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
