<?php

declare(strict_types=1);

namespace Componenta\WebSocket\Tests\Support;

use RuntimeException;

final class LoopbackSocketPair
{
    /** @return array{resource, resource} Accepted connection and client. */
    public static function open(): array
    {
        $listener = @stream_socket_server('tcp://127.0.0.1:0', $errno, $error);
        if ($listener === false) {
            throw new RuntimeException("Unable to listen on TCP loopback: {$error} ({$errno}).");
        }

        $client = null;

        try {
            $address = stream_socket_get_name($listener, false);
            if ($address === false) {
                throw new RuntimeException('Unable to read the loopback listener address.');
            }

            $client = @stream_socket_client("tcp://{$address}", $errno, $error, 2);
            if ($client === false) {
                throw new RuntimeException("Unable to connect to TCP loopback: {$error} ({$errno}).");
            }

            stream_set_timeout($client, 2);
            $server = @stream_socket_accept($listener, 2);
            if ($server === false) {
                throw new RuntimeException('Unable to accept the loopback connection.');
            }

            return [$server, $client];
        } catch (\Throwable $error) {
            if (is_resource($client)) {
                fclose($client);
            }

            throw $error;
        } finally {
            fclose($listener);
        }
    }

    /** @param resource $stream */
    public static function waitUntilReadable(mixed $stream): void
    {
        $readable = [$stream];
        $writable = $exceptional = null;

        if (stream_select($readable, $writable, $exceptional, 2) !== 1) {
            throw new RuntimeException('A loopback socket did not become readable within two seconds.');
        }
    }
}

