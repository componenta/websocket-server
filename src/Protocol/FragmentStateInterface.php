<?php

declare(strict_types=1);

namespace Componenta\WebSocket\Protocol;

/** @internal State that cannot be inferred from retained payload bytes. */
interface FragmentStateInterface
{
    public bool $assembling { get; }
}
