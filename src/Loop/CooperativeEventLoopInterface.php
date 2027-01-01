<?php

declare(strict_types=1);

namespace Componenta\WebSocket\Loop;

/** An event loop that can give an independent scope control on the same scheduler. */
interface CooperativeEventLoopInterface extends EventLoopInterface
{
    public function createScope(): EventLoopInterface;
}
