<?php

declare(strict_types=1);

use Componenta\WebSocket\Connection\Connection;
use Componenta\WebSocket\Exception\ProtocolException;
use Componenta\WebSocket\Protocol\CloseCode;
use Componenta\WebSocket\Protocol\Frame;
use Componenta\WebSocket\Protocol\FrameCodec;
use Componenta\WebSocket\Protocol\Handshake\HandshakeRequest;
use Componenta\WebSocket\Protocol\MessageAssembler;
use Componenta\WebSocket\Protocol\Opcode;
use Componenta\WebSocket\Socket\StreamSocket;
use Componenta\WebSocket\Tests\Support\ReceivedMessages;

function textTestConnection(FrameCodec $codec, int $maxMessageSize = 100_000): Connection
{
    return new Connection(
        new StreamSocket(fopen('php://temp', 'r+'), 'local'), $codec, new MessageAssembler($maxMessageSize),
        100_000, 'text', new HandshakeRequest('GET', '/ws', '/ws', []),
    );
}

it('rejects impossible UTF-8 before the last fragment', function (string $start, string $invalid): void {
    $assembler = new MessageAssembler(1024);
    if ($start !== '') {
        expect($assembler->push(new Frame(Opcode::TEXT, $start, false)))->toBeNull();
    }

    try {
        $assembler->push(new Frame($start === '' ? Opcode::TEXT : Opcode::CONTINUATION, $invalid, false));
        $this->fail('Invalid text was retained until the final continuation.');
    } catch (ProtocolException $error) {
        expect($error->closeCode)->toBe(CloseCode::INVALID_PAYLOAD_DATA);
    }
})->with([
    'standalone continuation byte' => ['', "hello\x80"],
    'invalid start followed by a plausible prefix' => ['', "\xc0\xe2"],
    'missing continuation byte' => ["ok\xe2", 'x'],
    'overlong three-byte character' => ["\xe0", "\x9f"],
    'UTF-16 surrogate' => ["\xed", "\xa0"],
    'overlong four-byte character' => ["\xf0", "\x8f"],
    'outside Unicode' => ["\xf4", "\x90"],
    'invalid third byte' => ["\xf0\x90", "\x7f"],
]);

it('rejects invalid text on the first impossible byte of an unfinished masked frame', function (int $size, bool $continuation): void {
    $codec = new FrameCodec();
    $connection = textTestConnection($codec);
    try {
        if ($continuation) {
            $first = $codec->encode(new Frame(Opcode::TEXT, "start\xf0", false), true, 'test');
            expect(ReceivedMessages::collect($connection, $first))->toBe([]);
        }
        $prefix = $continuation ? "\x90\x80" : "a\xe2\x82";
        $frame = new Frame($continuation ? Opcode::CONTINUATION : Opcode::TEXT, str_pad($prefix . '!', $size));
        $wire = $codec->encode($frame, true, 'Mask');
        $before = strlen($wire) - $size + strlen($prefix);
        foreach (str_split(substr($wire, 0, $before)) as $byte) {
            expect(ReceivedMessages::collect($connection, $byte))->toBe([]);
        }
        try {
            ReceivedMessages::collect($connection, $wire[$before]);
            $this->fail('Invalid UTF-8 was retained until the frame was complete.');
        } catch (ProtocolException $error) {
            expect($error->closeCode)->toBe(CloseCode::INVALID_PAYLOAD_DATA);
        }
    } finally {
        $connection->socket->close();
    }
})->with([
    'short frame' => [10, false],
    '16-bit length' => [126, false],
    '64-bit length' => [65_536, false],
    'continuation of a fragmented text' => [32, true],
]);

it('rejects a character that cannot fit in the remaining final frame', function (bool $continuation): void {
    $codec = new FrameCodec();
    $connection = textTestConnection($codec);
    try {
        if ($continuation) {
            $first = $codec->encode(new Frame(Opcode::TEXT, "\xf0", false), true, 'test');
            expect(ReceivedMessages::collect($connection, $first))->toBe([]);
        }
        $frame = $continuation ? new Frame(Opcode::CONTINUATION, "\x90\x80") : new Frame(Opcode::TEXT, "\xf0\x90");
        $wire = $codec->encode($frame, true, 'mask');
        // The continuation header alone rules out a full character. A fresh
        // text frame becomes impossible with its first unmasked byte.
        try {
            ReceivedMessages::collect($connection, substr($wire, 0, $continuation ? 2 : 7));
            $this->fail('The final frame has no room to finish this character.');
        } catch (ProtocolException $error) {
            expect($error->closeCode)->toBe(CloseCode::INVALID_PAYLOAD_DATA);
        }
    } finally {
        $connection->socket->close();
    }
})->with(['first frame' => false, 'continuation header' => true]);

it('keeps the message size error independent of TCP segmentation', function (bool $partial): void {
    $codec = new FrameCodec();
    $connection = textTestConnection($codec, maxMessageSize: 4);
    try {
        $wire = $codec->encode(new Frame(Opcode::TEXT, 'abc', false), true, 'test')
            . $codec->encode(new Frame(Opcode::CONTINUATION, "\x80x"), true, 'mask');
        try {
            ReceivedMessages::collect($connection, $partial ? substr($wire, 0, -1) : $wire);
            $this->fail('The declared continuation exceeds the remaining message budget.');
        } catch (ProtocolException $error) {
            expect($error->closeCode)->toBe(CloseCode::PAYLOAD_TOO_LARGE);
        }
    } finally {
        $connection->socket->close();
    }
})->with(['complete' => false, 'partial' => true]);

it('keeps split characters independent across connections, control frames and mask offsets', function (): void {
    $codec = new FrameCodec();
    $text = textTestConnection($codec);
    $binary = textTestConnection($codec);
    try {
        $sample = "\xc2\x80\xe0\xa0\x80\xed\x9f\xbf\xf0\x90\x80\x80\xf4\x8f\xbf\xbf";
        $wire = $codec->encode(new Frame(Opcode::TEXT, $sample . "\xf0\x9f", false), true, 'keys')
            . $codec->encode(new Frame(Opcode::PING, "\xff"), true, 'ping')
            . $codec->encode(new Frame(Opcode::CONTINUATION, '', false), true, '1234')
            . $codec->encode(new Frame(Opcode::CONTINUATION, "\x98\x80" . $sample), true, 'mask');
        $other = $codec->encode(new Frame(Opcode::BINARY, "\xff", false), true, '1234')
            . $codec->encode(new Frame(Opcode::CONTINUATION, "\x80\xff"), true, '4567');

        $messages = $bytes = [];
        foreach (str_split($wire) as $index => $byte) {
            array_push($messages, ...ReceivedMessages::collect($text, $byte));
            if (isset($other[$index])) {
                array_push($bytes, ...ReceivedMessages::collect($binary, $other[$index]));
            }
        }
        expect($messages)->toHaveCount(1)
            ->and($messages[0]->payload)->toBe($sample . "\xf0\x9f\x98\x80" . $sample)
            ->and($bytes)->toHaveCount(1)
            ->and($bytes[0]->payload)->toBe("\xff\x80\xff");
    } finally {
        $text->socket->close();
        $binary->socket->close();
    }
});

it('rejects a truncated character in the final continuation and clears it on reset', function (): void {
    $assembler = new MessageAssembler(64);
    $assembler->push(new Frame(Opcode::TEXT, "\xf0", false));
    expect(fn () => $assembler->push(new Frame(Opcode::CONTINUATION, "\x90\x80")))
        ->toThrow(ProtocolException::class);
    $assembler->reset();
    $assembler->push(new Frame(Opcode::TEXT, 'ok', false));
    expect($assembler->push(new Frame(Opcode::CONTINUATION, '!'))->payload)->toBe('ok!');
});

it('does not give a new connection another reader’s unfinished text prefix', function (): void {
    $codec = new FrameCodec();
    $assembler = new MessageAssembler(64);
    $request = new HandshakeRequest('GET', '/ws', '/ws', []);
    $first = new StreamSocket(fopen('php://temp', 'r+'), 'first');
    $second = new StreamSocket(fopen('php://temp', 'r+'), 'second');
    try {
        $connection = new Connection($first, $codec, $assembler, 64, 'first', $request);
        $wire = $codec->encode(new Frame(Opcode::TEXT, "\xe2\x82\xac"), true, 'mask');
        ReceivedMessages::collect($connection, substr($wire, 0, -1));
        expect(fn () => new Connection($second, $codec, $assembler, 64, 'second', $request))
            ->toThrow(InvalidArgumentException::class, 'Connection requires a fresh message assembler.');
        $connection->markClosed();
        $next = new Connection($second, $codec, $assembler, 64, 'second', $request);
        expect(ReceivedMessages::collect($next, $wire)[0]->payload)->toBe("\xe2\x82\xac");
    } finally {
        $first->close();
        $second->close();
    }
});
