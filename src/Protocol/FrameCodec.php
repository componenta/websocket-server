<?php

declare(strict_types=1);

namespace Componenta\WebSocket\Protocol;

use Componenta\WebSocket\Exception\ProtocolException;

final class FrameCodec implements FrameCodecInterface
{
    private const int MASK_CHUNK_SIZE = 65_536;

    public function encodedSize(Frame $frame, bool $masked = false): int
    {
        $length = $this->outgoingLength($frame);
        $headerLength = match (true) {
            $length <= 125 => 2,
            $length <= 65_535 => 4,
            default => 10,
        };

        return $headerLength + ($masked ? 4 : 0) + $length;
    }

    public function encode(Frame $frame, bool $masked = false, ?string $maskKey = null): string
    {
        $payload = $frame->payload;
        $length = $this->outgoingLength($frame);
        $first = ($frame->final ? 0x80 : 0x00) | $frame->opcode->value;
        $maskBit = $masked ? 0x80 : 0x00;

        if ($length <= 125) {
            $header = pack('CC', $first, $maskBit | $length);
        } elseif ($length <= 65_535) {
            $header = pack('CCn', $first, $maskBit | 126, $length);
        } else {
            $header = PHP_INT_SIZE >= 8
                ? pack('CCJ', $first, $maskBit | 127, $length)
                : pack('CCNN', $first, $maskBit | 127, 0, $length);
        }

        if (!$masked) {
            return $header . $payload;
        }

        $maskKey ??= random_bytes(4);

        if (strlen($maskKey) !== 4) {
            throw new \InvalidArgumentException('WebSocket mask key must be exactly 4 bytes.');
        }

        if ($length > self::MASK_CHUNK_SIZE) {
            return $this->appendMaskedRange($header . $maskKey, $payload, 0, $length, $maskKey);
        }

        return $header . $maskKey . $this->mask($payload, $maskKey);
    }

    public function decode(
        string &$buffer,
        bool $expectMasked = true,
        int $maxPayloadSize = 1_048_576,
        ?MessageAssembler $assembler = null,
    ): ?Frame {
        $bufferLength = strlen($buffer);

        if ($bufferLength < 2) {
            return null;
        }

        $first = ord($buffer[0]);
        $second = ord($buffer[1]);
        $final = ($first & 0x80) !== 0;
        $rsv = $first & 0x70;
        $opcode = Opcode::tryFrom($first & 0x0F);
        $masked = ($second & 0x80) !== 0;
        $payloadLength = $second & 0x7F;
        $offset = 2;

        if ($rsv !== 0) {
            throw new ProtocolException('Reserved WebSocket frame bits are not supported.');
        }

        if ($opcode === null) {
            throw new ProtocolException('Unknown WebSocket opcode.');
        }

        if ($expectMasked && !$masked) {
            throw new ProtocolException('Client WebSocket frames must be masked.');
        }

        if (!$expectMasked && $masked) {
            throw new ProtocolException('Server WebSocket frames must not be masked.');
        }

        // A control frame cannot use either extended-length marker, even
        // before any further length or masking bytes have arrived.
        if ($opcode->isControl()) {
            if (!$final) {
                throw new ProtocolException('WebSocket control frames must not be fragmented.');
            }

            if ($payloadLength > 125) {
                throw new ProtocolException('WebSocket control frame payload exceeds 125 bytes.');
            }
        }

        if ($payloadLength === 126) {
            if ($bufferLength < $offset + 2) {
                return null;
            }

            $payloadLength = (ord($buffer[$offset]) << 8) | ord($buffer[$offset + 1]);

            if ($payloadLength < 126) {
                throw new ProtocolException('WebSocket payload uses non-minimal length encoding.');
            }

            $offset += 2;
        } elseif ($payloadLength === 127) {
            if ($bufferLength < $offset + 8) {
                return null;
            }

            if ((ord($buffer[$offset]) & 0x80) !== 0) {
                throw new ProtocolException('WebSocket payload length has the reserved high bit set.');
            }

            if (PHP_INT_SIZE >= 8) {
                $payloadLength = unpack('J', $buffer, $offset)[1] ?? null;
            } else {
                if (substr($buffer, $offset, 4) !== "\x00\x00\x00\x00"
                    || (ord($buffer[$offset + 4]) & 0x80) !== 0
                ) {
                    throw new ProtocolException(
                        'WebSocket payload is too large.',
                        CloseCode::PAYLOAD_TOO_LARGE,
                    );
                }
                $payloadLength = unpack('N', $buffer, $offset + 4)[1] ?? null;
            }

            if (!is_int($payloadLength)) {
                throw new ProtocolException('Unable to decode WebSocket payload length.');
            }
            if ($payloadLength < 65_536) {
                throw new ProtocolException('WebSocket payload uses non-minimal length encoding.');
            }

            $offset += 8;
        }

        if ($payloadLength > $maxPayloadSize) {
            throw new ProtocolException(
                'WebSocket payload exceeds configured maximum size.',
                CloseCode::PAYLOAD_TOO_LARGE,
            );
        }

        $maskLength = $masked ? 4 : 0;

        $available = $bufferLength - $offset - $maskLength;
        if ($available < $payloadLength) {
            if ($assembler !== null) {
                $checked = $assembler->partialTextOffset($opcode, $payloadLength);
                if ($checked !== null) {
                    $part = substr($buffer, $offset + $maskLength + $checked);
                    if ($masked && $part !== '') {
                        $key = substr($buffer, $offset, 4);
                        $part = $this->mask($part, substr($key . $key, $checked % 4, 4));
                    }
                    $assembler->checkPartialText($part, $final ? $payloadLength - max(0, $available) : null);
                }
            }
            return null;
        }

        $maskKey = $masked ? substr($buffer, $offset, 4) : null;
        $offset += $maskLength;

        if ($maskKey !== null && $payloadLength > self::MASK_CHUNK_SIZE) {
            $payload = $this->appendMaskedRange('', $buffer, $offset, $payloadLength, $maskKey);
            $buffer = substr($buffer, $offset + $payloadLength);
        } else {
            $payload = substr($buffer, $offset, $payloadLength);
            $buffer = substr($buffer, $offset + $payloadLength);

            if ($maskKey !== null) {
                $payload = $this->mask($payload, $maskKey);
            }
        }

        return new Frame($opcode, $payload, $final);
    }

    private function outgoingLength(Frame $frame): int
    {
        $length = strlen($frame->payload);
        if ((!$frame->final || $length > 125) && $frame->opcode->isControl()) {
            throw new \InvalidArgumentException('WebSocket control frames must be final and carry at most 125 bytes.');
        }

        return $length;
    }

    /**
     * Append a masked range without allocating a full-payload mask or copying
     * the entire encoded payload first. Chunk boundaries preserve mask phase.
     */
    private function appendMaskedRange(string $result, string $source, int $offset, int $length, string $maskKey): string
    {
        $mask = str_repeat($maskKey, intdiv(self::MASK_CHUNK_SIZE, 4));
        while ($length > 0) {
            $count = min(self::MASK_CHUNK_SIZE, $length);
            $result .= substr($source, $offset, $count) ^ $mask;
            $offset += $count;
            $length -= $count;
        }

        return $result;
    }

    private function mask(string $payload, string $maskKey): string
    {
        return $payload ^ str_repeat($maskKey, intdiv(strlen($payload) + 3, 4));
    }
}
