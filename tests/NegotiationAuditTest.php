<?php

declare(strict_types=1);

use Componenta\WebSocket\Config\WebSocketOptions;
use Componenta\WebSocket\Protocol\Handshake\Handshake;

function auditUpgradeRequest(string $offers, string $target = '/ws'): string
{
    return "GET {$target} HTTP/1.1\r\nHost: example.test\r\nConnection: Upgrade\r\n"
        . "Upgrade: websocket\r\nSec-WebSocket-Version: 13\r\n"
        . "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n{$offers}\r\n\r\n";
}

it('checks extension syntax without negotiating unsupported extensions', function (string $offer, int $status): void {
    $request = auditUpgradeRequest("Sec-WebSocket-Extensions: {$offer}");
    $response = (new Handshake(new WebSocketOptions()))->accept($request);
    expect($response->status)->toBe($status)
        ->and($response->accepted)->toBe($status === 101)
        ->and($response->response)->not->toContain('Sec-WebSocket-Extensions:');
})->with([
    'valid offer' => ['permessage-deflate; client_max_window_bits', 101],
    'valid list' => ['a; x="bar", b; z=3', 101],
    'escaped token value' => ['a; x="b\ar"', 101],
    'two valid lines' => ["a; x=y\r\nSec-WebSocket-Extensions: b", 101],
    'no parameter name' => ['a; =3', 400],
    'unclosed quote' => ['a; x="bar', 400],
    'quoted non-token' => ['a; x="bar baz"', 400],
]);

it('validates proposed subprotocols across all header lines', function (string $protocol, int $status): void {
    $request = auditUpgradeRequest("Sec-WebSocket-Protocol: {$protocol}");
    $response = (new Handshake(new WebSocketOptions()))->accept($request);
    expect($response->status)->toBe($status)
        ->and($response->accepted)->toBe($status === 101)
        ->and($response->response)->not->toContain('Sec-WebSocket-Protocol:');
})->with([
    'distinct tokens' => ['chat, v2.chat', 101],
    'two valid lines' => ["chat\r\nSec-WebSocket-Protocol: game", 101],
    'case-sensitive tokens' => ['chat, Chat', 101],
    'invalid token' => ['two words', 400],
    'duplicated protocol' => ["chat\r\nSec-WebSocket-Protocol: chat", 400],
]);

it('checks URI characters and percent escapes in the complete resource name', function (string $target, int $status): void {
    $request = auditUpgradeRequest('X-Test: ok', $target);
    $response = (new Handshake(new WebSocketOptions()))->accept($request);
    expect($response->status)->toBe($status);
})->with([
    'valid query' => ['/ws?room=a%20b', 101],
    'query with reserved separators' => ["/ws?next=/a?b:c@d&tag=!\$'()*+,;=~-._", 101],
    'escaped UTF-8 and brackets' => ['https://[::1]/ws?name%5B%5D=%D1%8F', 101],
    'unescaped path delimiter' => ['/ws\room', 400],
    'invalid query character' => ['/ws?room={id}', 400],
    'unescaped UTF-8' => ['https://example.test/ws?room=чат', 400],
    'absolute target fragment' => ['https://example.test/ws?room=a#b', 400],
    'incomplete escape' => ['/ws?room=%A', 400],
    'invalid absolute query' => ['https://example.test/ws?room=%GG', 400],
]);
