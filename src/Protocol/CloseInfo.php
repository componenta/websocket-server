<?php

declare(strict_types=1);

namespace Componenta\WebSocket\Protocol;

/** Describes the initiating close or a transport failure that interrupted it. */
final readonly class CloseInfo
{
    public function __construct(
        public int $code,
        public string $reason,
        public CloseInitiator $initiator,
        public bool $clean,
    ) {}

    public function withClean(bool $clean): self
    {
        return new self($this->code, $this->reason, $this->initiator, $clean);
    }

    public static function local(int $code = CloseCode::NORMAL, string $reason = ''): self
    {
        return new self($code, $reason, CloseInitiator::LOCAL, false);
    }

    public static function remote(int $code = CloseCode::NORMAL, string $reason = ''): self
    {
        return new self($code, $reason, CloseInitiator::REMOTE, false);
    }

    public static function serverShutdown(): self
    {
        return new self(CloseCode::GOING_AWAY, 'Server shutdown', CloseInitiator::SERVER, false);
    }

    public static function transport(string $reason): self
    {
        return new self(CloseCode::ABNORMAL, $reason, CloseInitiator::TRANSPORT, false);
    }
}
