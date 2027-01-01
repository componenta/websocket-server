<?php

declare(strict_types=1);

use Componenta\WebSocket\Connection\Connection;
use Componenta\WebSocket\Protocol\CloseCode;
use Componenta\WebSocket\Protocol\Frame;
use Componenta\WebSocket\Protocol\FrameCodec;
use Componenta\WebSocket\Protocol\Handshake\HandshakeRequest;
use Componenta\WebSocket\Protocol\Message;
use Componenta\WebSocket\Protocol\MessageAssembler;
use Componenta\WebSocket\Protocol\Opcode;
use Componenta\WebSocket\Socket\StreamSocket;

it('allows only one live connection to own an empty assembler', function (): void {
    $a = new StreamSocket(fopen('php://temp', 'r+'), 'a');
    $b = new StreamSocket(fopen('php://temp', 'r+'), 'b');
    $assembler = new MessageAssembler(64);
    $codec = new FrameCodec();
    $request = new HandshakeRequest('GET', '/ws', '/ws', []);
    $create = static fn () => new Connection($b, $codec, $assembler, 64, 'b', $request);
    try {
        $first = new Connection($a, $codec, $assembler, 64, 'a', $request);
        expect($create)->toThrow(InvalidArgumentException::class);
        $first->markClosed();

        $second = $create();
        $messages = [];
        $receive = static function (Message $message) use (&$messages): void { $messages[] = $message->payload; };
        $second->receiveBytes($codec->encode(new Frame(Opcode::TEXT, 'hel', final: false), true), $receive);
        expect($first->failProtocol(CloseCode::PROTOCOL_ERROR, 'late')->accepted)->toBeFalse();
        $second->receiveBytes($codec->encode(new Frame(Opcode::CONTINUATION, 'lo'), true), $receive);
        expect($messages)->toBe(['hello']);

        $weak = WeakReference::create($second);
        unset($second);
        expect($weak->get())->toBeNull();
        $create()->markClosed();
    } finally {
        $a->close();
        $b->close();
    }
});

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
