<?php

declare(strict_types=1);

namespace Componenta\WebSocket\Loop;

/** @internal Marks errors from the selector boundary instead of loop callbacks. */
final class SocketPollingException extends \RuntimeException
{
    public function __construct(public readonly \Throwable $cause)
    {
        parent::__construct($cause->getMessage(), previous: $cause);
    }
}
