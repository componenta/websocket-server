<?php

declare(strict_types=1);

namespace Componenta\WebSocket\Tests\Support;

use Componenta\Clock\MonotonicClockInterface;
use Componenta\WebSocket\Config\WebSocketOptionsInterface;
use Componenta\WebSocket\Loop\EventLoopInterface;
use Componenta\WebSocket\Loop\RevoltEventLoop;
use Componenta\WebSocket\Loop\SelectEventLoop;
use Componenta\WebSocket\Socket\StreamSocketSelector;
use Revolt\EventLoop;

final class NetworkEventLoop
{
    public static function create(
        MonotonicClockInterface $clock,
        WebSocketOptionsInterface $options,
        ?string $backend = null,
        ?string $report = null,
    ): EventLoopInterface {
        $backend ??= getenv('WEBSOCKET_TEST_LOOP') ?: 'select';
        $loop = match ($backend) {
            'select' => new SelectEventLoop(new StreamSocketSelector(), $clock, $options->selectTimeoutUsec),
            'revolt' => new RevoltEventLoop($clock),
            default => throw new \InvalidArgumentException('Unknown network test event loop: ' . $backend),
        };
        $report ??= getenv('WEBSOCKET_LOOP_REPORT') ?: null;
        if ($report !== null) {
            $driver = $loop instanceof RevoltEventLoop ? EventLoop::getDriver()::class : null;
            $expected = getenv('REVOLT_DRIVER');
            if ($driver !== null && $expected && $driver !== $expected) {
                throw new \RuntimeException("Expected Revolt driver {$expected}, got {$driver}.");
            }
            $data = ['event_loop' => $loop::class, 'driver' => $driver, 'php' => PHP_VERSION];
            if (file_put_contents($report, json_encode($data, JSON_THROW_ON_ERROR | JSON_PRETTY_PRINT)) === false) {
                throw new \RuntimeException('Unable to write the network event loop report.');
            }
        }

        return $loop;
    }
}
