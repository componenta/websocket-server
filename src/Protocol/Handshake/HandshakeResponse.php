<?php

declare(strict_types=1);

namespace Componenta\WebSocket\Protocol\Handshake;

use Componenta\Http\Header;

final readonly class HandshakeResponse
{
    public function __construct(
        public bool $accepted,
        public int $status,
        public string $response,
        public ?HandshakeRequest $request = null,
    ) {}

    /**
     * @internal
     * @param array<string, string> $headers
     */
    public static function reject(
        int $status,
        string $reason,
        ?HandshakeRequest $request = null,
        array $headers = [],
    ): self {
        $body = $reason . "\n";
        $statusLine = sprintf('HTTP/1.1 %d %s', $status, $reason);
        $responseHeaders = [
            Header::CONNECTION => 'close',
            Header::CONTENT_TYPE => 'text/plain; charset=utf-8',
            Header::CONTENT_LENGTH => (string) strlen($body),
            ...$headers,
        ];
        $response = $statusLine . "\r\n";

        foreach ($responseHeaders as $name => $value) {
            $response .= $name . ': ' . $value . "\r\n";
        }

        return new self(false, $status, $response . "\r\n" . $body, $request);
    }
}
