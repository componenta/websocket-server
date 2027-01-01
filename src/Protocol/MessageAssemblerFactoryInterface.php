<?php

declare(strict_types=1);

namespace Componenta\WebSocket\Protocol;

interface MessageAssemblerFactoryInterface
{
    /** Create a fresh assembler owned by one connection. */
    public function create(int $maxMessagePayloadSize): MessageAssemblerInterface;
}
