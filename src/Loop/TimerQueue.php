<?php

declare(strict_types=1);

namespace Componenta\WebSocket\Loop;

/** @internal Indexes deadlines while the event loop dispatches ready timers in registration order. */
final class TimerQueue
{
    /** @var array<int, LoopTimer> Indexed by heap position. */
    private array $heap = [];

    /** @var array<int|string, int> Positions keep their keys in registration order. */
    private array $positions = [];

    public function isEmpty(): bool
    {
        return $this->heap === [];
    }

    public function nextDeadline(): ?float
    {
        return $this->heap[0]->dueAtMs ?? null;
    }

    public function add(LoopTimer $timer): void
    {
        $this->siftUp(count($this->heap), $timer);
    }

    public function get(int|string $id): ?LoopTimer
    {
        $position = $this->positions[$id] ?? null;

        return $position === null ? null : $this->heap[$position];
    }

    public function remove(LoopTimer $timer): void
    {
        $id = $timer->id;
        $position = $this->positions[$id];
        unset($this->positions[$id]);

        $tail = count($this->heap) - 1;
        $replacement = $this->heap[$tail];
        unset($this->heap[$tail]);
        if ($position === $tail) {
            return;
        }

        if ($replacement->dueAtMs === $timer->dueAtMs) {
            $this->place($position, $replacement);
            return;
        }

        if ($position > 0 && $this->heap[intdiv($position - 1, 2)]->dueAtMs > $replacement->dueAtMs) {
            $this->siftUp($position, $replacement);
        } else {
            $this->siftDown($position, $replacement);
        }
    }

    /** @return list<int|string> */
    public function readyIds(float $now): array
    {
        $deadline = $this->nextDeadline();
        if ($deadline === null || $deadline > $now) {
            return [];
        }

        $ready = [];
        $pending = [0];
        $lastPosition = count($this->heap) - 1;
        while ($pending !== []) {
            $position = array_pop($pending);
            $timer = $this->heap[$position];
            if ($timer->dueAtMs > $now) {
                continue;
            }

            $ready[] = $timer->id;
            $left = $position * 2 + 1;
            if ($left <= $lastPosition) {
                $pending[] = $left;
            }
            if ($left < $lastPosition) {
                $pending[] = $left + 1;
            }
        }

        if (count($ready) === count($this->heap)) {
            return array_keys($this->positions);
        }
        sort($ready);

        return $ready;
    }

    private function siftUp(int $position, LoopTimer $timer): void
    {
        while ($position > 0) {
            $parent = intdiv($position - 1, 2);
            if ($this->heap[$parent]->dueAtMs <= $timer->dueAtMs) {
                break;
            }

            $this->place($position, $this->heap[$parent]);
            $position = $parent;
        }

        $this->place($position, $timer);
    }

    private function siftDown(int $position, LoopTimer $timer): void
    {
        $length = count($this->heap);
        while (($child = $position * 2 + 1) < $length) {
            $right = $child + 1;
            if ($right < $length && $this->heap[$right]->dueAtMs < $this->heap[$child]->dueAtMs) {
                $child = $right;
            }
            if ($this->heap[$child]->dueAtMs >= $timer->dueAtMs) {
                break;
            }

            $this->place($position, $this->heap[$child]);
            $position = $child;
        }

        $this->place($position, $timer);
    }

    private function place(int $position, LoopTimer $timer): void
    {
        $this->heap[$position] = $timer;
        $this->positions[$timer->id] = $position;
    }
}
