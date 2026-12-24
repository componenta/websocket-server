<?php

declare(strict_types=1);

namespace Componenta\WebSocket\Socket;

final class StreamSocket implements StreamSocketInterface
{
    private static ?\Closure $ignoreNativeDiagnostic = null;

    public readonly int $id;

    public bool $eof {
        get => !is_resource($this->resource) || feof($this->resource);
    }

    /** @param resource $resource */
    public function __construct(
        public private(set) readonly mixed $resource,
        public private(set) readonly string $remoteAddress,
    ) {
        if (!stream_set_blocking($resource, false)) {
            throw new \RuntimeException('Unable to configure a nonblocking WebSocket stream.');
        }
        $this->id = (int) $resource;
    }

    public function read(int $maxBytes): SocketReadResult
    {
        if (!is_resource($this->resource)) {
            return new SocketReadResult(SocketReadStatus::CLOSED);
        }

        if ($maxBytes < 1) {
            throw new \ValueError('Socket read length must be positive.');
        }

        // Native I/O failures may emit E_NOTICE or E_WARNING before returning
        // false. Keep those failures in the typed result contract.
        set_error_handler(self::$ignoreNativeDiagnostic ??= static fn (): bool => true, E_NOTICE | E_WARNING);
        try {
            $bytes = fread($this->resource, $maxBytes);
        } finally {
            restore_error_handler();
        }

        if ($bytes === false) {
            return new SocketReadResult(SocketReadStatus::ERROR, reason: 'Unable to read from socket.');
        }

        if ($bytes === '') {
            return new SocketReadResult($this->eof ? SocketReadStatus::CLOSED : SocketReadStatus::EMPTY);
        }

        return new SocketReadResult(SocketReadStatus::DATA, $bytes);
    }

    public function write(string $bytes): SocketWriteResult
    {
        if (!is_resource($this->resource)) {
            return new SocketWriteResult(SocketWriteStatus::ERROR, reason: 'Socket is closed.');
        }

        if ($bytes === '') {
            return new SocketWriteResult(SocketWriteStatus::WRITTEN);
        }

        set_error_handler(self::$ignoreNativeDiagnostic ??= static fn (): bool => true, E_NOTICE | E_WARNING);
        try {
            $written = fwrite($this->resource, $bytes);
        } finally {
            restore_error_handler();
        }

        if ($written === false) {
            return new SocketWriteResult(SocketWriteStatus::ERROR, reason: 'Unable to write to socket.');
        }

        if ($written === 0) {
            return new SocketWriteResult(SocketWriteStatus::BLOCKED);
        }

        return new SocketWriteResult(SocketWriteStatus::WRITTEN, $written);
    }

    public function close(): void
    {
        if (is_resource($this->resource)) {
            @fclose($this->resource);
        }
    }

    private function __clone(): void {}
}
