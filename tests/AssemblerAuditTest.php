<?php

declare(strict_types=1);

use Componenta\WebSocket\Connection\Connection;
use Componenta\WebSocket\Protocol\Frame;
use Componenta\WebSocket\Protocol\FrameCodec;
use Componenta\WebSocket\Protocol\Handshake\HandshakeRequest;
use Componenta\WebSocket\Protocol\MessageAssembler;
use Componenta\WebSocket\Protocol\Opcode;
use Componenta\WebSocket\Socket\StreamSocket;

it('rejects a message assembler that still holds another connection’s fragment regardless of length',
    function (string $prefix): void {
        $assembler = new MessageAssembler(64);
        $assembler->push(new Frame(Opcode::TEXT, $prefix, final: false));
        $socket = new StreamSocket(fopen('php://temp', 'r+'), 'local');

        try {
            expect(fn () => new Connection(
                $socket, new FrameCodec(), $assembler, 64, 'next',
                new HandshakeRequest('GET', '/ws', '/ws', []),
            ))->toThrow(InvalidArgumentException::class, 'Connection requires a fresh message assembler.');
        } finally {
            $socket->close();
        }
    }
)->with(['non-empty fragment' => 'prefix', 'empty fragment' => '']);
