<?php

declare(strict_types=1);

namespace Componenta\WebSocket\Application;

use Componenta\WebSocket\Connection\ConnectionInterface;
use Componenta\Arrayable\Arrayable;

interface ConnectionRegistryInterface extends \Countable, Arrayable
{
    public function add(ConnectionInterface $connection): void;

    public function remove(ConnectionInterface|string $connection): void;

    public function get(string $id): ?ConnectionInterface;

    /**
     * @return array<array-key, ConnectionInterface> Numeric string IDs may become integer keys.
     */
    public function toArray(): array;
}
