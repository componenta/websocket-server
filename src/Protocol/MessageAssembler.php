<?php

declare(strict_types=1);

namespace Componenta\WebSocket\Protocol;

use Componenta\WebSocket\Exception\ProtocolException;

final class MessageAssembler implements MessageAssemblerInterface, FragmentStateInterface
{
    public bool $assembling {
        get => $this->fragmentOpcode !== null || $this->checkedBytes > 0;
    }

    private ?Opcode $fragmentOpcode = null;
    private string $fragmentPayload = '';
    private string $textTail = '';
    private int $checkedBytes = 0;
    private ?string $partialTail = null;

    public int $bufferedBytes {
        get => strlen($this->fragmentPayload);
    }

    public function __construct(
        private readonly int $maxMessagePayloadSize,
    ) {}

    public function push(Frame $frame): ?Message
    {
        if ($this->partialTail !== null) {
            $this->checkedBytes = 0;
            $this->partialTail = null;
        }

        return match ($frame->opcode) {
            Opcode::TEXT,
            Opcode::BINARY => $this->pushDataFrame($frame),
            Opcode::CONTINUATION => $this->pushContinuationFrame($frame),
            default => throw new ProtocolException('Only WebSocket data frames can be assembled into messages.'),
        };
    }

    public function reset(): void
    {
        $this->fragmentOpcode = null;
        $this->fragmentPayload = '';
        $this->textTail = '';
        $this->checkedBytes = 0;
        $this->partialTail = null;
    }

    /** @internal Offset in the current incomplete frame, or null for non-text input. */
    public function partialTextOffset(Opcode $opcode, int $frameSize): ?int
    {
        if ($opcode->isControl() || ($opcode === Opcode::CONTINUATION) !== ($this->fragmentOpcode !== null)) {
            return null;
        }

        // Check the announced size first, just as push() does on a complete frame.
        $this->assertPayloadSize($frameSize);
        return ($this->fragmentOpcode ?? $opcode) === Opcode::TEXT ? $this->checkedBytes : null;
    }

    /** @internal A preview never commits bytes to the message before the frame arrives. */
    public function checkPartialText(string $bytes, ?int $remaining): void
    {
        $this->partialTail = self::validateText(Opcode::TEXT, ($this->partialTail ?? $this->textTail) . $bytes, $remaining);
        $this->checkedBytes += strlen($bytes);
    }

    private function pushDataFrame(Frame $frame): ?Message
    {
        if ($this->fragmentOpcode !== null) {
            throw new ProtocolException('WebSocket data frame started before fragmented message completed.');
        }

        $this->assertPayloadSize(strlen($frame->payload));
        $this->textTail = self::validateText($frame->opcode, $frame->payload, $frame->final ? 0 : null);

        if ($frame->final) {
            return new Message($frame->opcode, $frame->payload);
        }

        $this->fragmentOpcode = $frame->opcode;
        $this->fragmentPayload = $frame->payload;

        return null;
    }

    private function pushContinuationFrame(Frame $frame): ?Message
    {
        $opcode = $this->fragmentOpcode;
        if ($opcode === null) {
            throw new ProtocolException('Unexpected WebSocket continuation frame.');
        }

        $this->assertPayloadSize(strlen($frame->payload));
        $this->textTail = self::validateText($opcode, $this->textTail . $frame->payload, $frame->final ? 0 : null);
        $this->fragmentPayload .= $frame->payload;

        if (!$frame->final) {
            return null;
        }

        $message = new Message($opcode, $this->fragmentPayload);
        $this->reset();

        return $message;
    }

    private function assertPayloadSize(int $frameSize): void
    {
        if ($frameSize > $this->maxMessagePayloadSize - strlen($this->fragmentPayload)) {
            throw new ProtocolException(
                'WebSocket message payload exceeds configured maximum size.',
                CloseCode::PAYLOAD_TOO_LARGE,
            );
        }
    }

    /**
     * Return only the unfinished UTF-8 character, at most three bytes (RFC 3629 §4).
     * The remaining message length is unknown until the final frame header.
     */
    private static function validateText(Opcode $opcode, string $payload, ?int $remaining): string
    {
        if ($opcode !== Opcode::TEXT || preg_match('//u', $payload) === 1) {
            return '';
        }

        if ($remaining !== 0 && preg_match('/(?:
            [\xc2-\xf4]
            | \xe0[\xa0-\xbf] | [\xe1-\xec\xee-\xef][\x80-\xbf] | \xed[\x80-\x9f]
            | (?:\xf0[\x90-\xbf] | [\xf1-\xf3][\x80-\xbf] | \xf4[\x80-\x8f])[\x80-\xbf]?
        )\z/x', substr($payload, -3), $tail) === 1
            && preg_match('//u', substr($payload, 0, -strlen($tail[0]))) === 1
        ) {
            $lead = ord($tail[0][0]);
            $width = $lead < 0xe0 ? 2 : ($lead < 0xf0 ? 3 : 4);
            if ($remaining === null || $remaining >= $width - strlen($tail[0])) {
                return $tail[0];
            }
        }

        throw new ProtocolException(
            'WebSocket text message payload must be valid UTF-8.',
            CloseCode::INVALID_PAYLOAD_DATA,
        );
    }
}
