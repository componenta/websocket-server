<?php

declare(strict_types=1);

namespace Componenta\WebSocket\Socket;

final class StreamSocketListener implements StreamSocketListenerInterface
{
    public readonly int $id;

    /** @param resource $resource */
    public function __construct(
        public private(set) readonly mixed $resource,
    ) {
        if (!stream_set_blocking($resource, false)) {
            throw new \RuntimeException('Unable to configure a nonblocking WebSocket listener.');
        }
        $this->id = (int) $resource;
    }

    public function accept(): ?SocketInterface
    {
        if (!is_resource($this->resource)) {
            return null;
        }

        // PHP warns on a normal empty nonblocking accept. Suppression with
        // @ alone still invokes an installed user error handler.
        set_error_handler(static fn (int $level, string $message): bool => true, E_WARNING);
        try {
            $client = stream_socket_accept($this->resource, 0, $remoteAddress);
        } finally {
            restore_error_handler();
        }

        if ($client === false) {
            return null;
        }

        try {
            return new StreamSocket($client, is_string($remoteAddress) ? $remoteAddress : '');
        } catch (\Throwable $error) {
            fclose($client);
            throw $error;
        }
    }

    public function close(): void
    {
        if (is_resource($this->resource)) {
            @fclose($this->resource);
        }
    }

    private function __clone(): void {}
}
