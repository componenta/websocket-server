<?php

declare(strict_types=1);

namespace Componenta\WebSocket\Supervisor;

final readonly class WorkerMessage implements WorkerMessageInterface
{
    /** @var array<string, mixed> */
    public array $payload;

    /**
     * @param array<string, mixed> $payload
     */
    public function __construct(
        public string $id,
        public string $type,
        public WorkerMessageTargetInterface $target,
        array $payload,
        public \DateTimeImmutable $createdAt,
    ) {
        if ($id === '') {
            throw new \InvalidArgumentException('WebSocket worker message id must not be empty.');
        }

        if ($type === '') {
            throw new \InvalidArgumentException('WebSocket worker message type must not be empty.');
        }

        // Capture the top-level entries by value. Nested values retain PHP's normal semantics.
        $snapshot = [];
        foreach ($payload as $key => $value) {
            $snapshot[$key] = $value;
        }
        $this->payload = $snapshot;
    }

    public function toArray(): array
    {
        return [
            'id' => $this->id,
            'type' => $this->type,
            'target' => $this->target->toArray(),
            'payload' => $this->payload,
            'createdAt' => $this->createdAt->format(\DateTimeInterface::ATOM),
        ];
    }
}
