<?php

declare(strict_types=1);

use Componenta\Clock\ManualMonotonicClock;
use Componenta\WebSocket\Config\WebSocketOptions;
use Componenta\WebSocket\Connection\ConnectionFactory;
use Componenta\WebSocket\Protocol\Frame;
use Componenta\WebSocket\Protocol\FrameCodec;
use Componenta\WebSocket\Protocol\Handshake\HandshakeRequest;
use Componenta\WebSocket\Protocol\MessageAssemblerFactory;
use Componenta\WebSocket\Protocol\Opcode;
use Componenta\WebSocket\Socket\StreamSocket;
use Componenta\WebSocket\Transport\ActiveSession;

it('preserves the remaining heartbeat time across cooperative input', function (bool $flush, int $deadline, string $reason) {
    $clock = new ManualMonotonicClock();
    $codec = new FrameCodec();
    $socket = new StreamSocket(fopen('php://temp', 'r+'), 'local');
    try {
        $connection = (new ConnectionFactory($codec, new WebSocketOptions(), new MessageAssemblerFactory()))
            ->create($socket, 'active', new HandshakeRequest('GET', '/ws', '/ws', []));
        $session = new ActiveSession($connection, $clock, cooperative: true);
        // The scan started at 0, but a previous peer held it up for 90 ms.
        $clock->advance(90_000_000);
        expect($session->queuePing('check'))->toBeTrue();
        $clock->advance(10_000_000);
        if ($flush) {
            expect($connection->flush())->toBeTrue();
            $session->afterFlush();
        }

        $clock->advance(30_000_000);
        $session->receiveBytes(
            $codec->encode(new Frame(Opcode::TEXT, 'work'), masked: true),
            static fn () => $clock->advance(1_000_000_000),
        );

        expect($session->heartbeatFailure($deadline - 1, 100))->toBeNull()
            ->and($session->heartbeatFailure($deadline, 100)?->reason)->toBe($reason);
    } finally {
        $socket->close();
    }
})->with([
    'pending write' => [false, 1190, 'WebSocket ping write timeout.'],
    'waiting for pong' => [true, 1200, 'WebSocket pong timeout.'],
]);
