<?php

declare(strict_types=1);

use Componenta\Config\Config;
use Componenta\Config\Environment;
use Componenta\WebSocket\Config\ConfigKey;
use Componenta\WebSocket\Config\WebSocketOptions;
use Componenta\WebSocket\Protocol\Handshake\Handshake;

it('rejects configuration paths that cannot match a WebSocket request', function (string $path): void {
    expect(fn () => new WebSocketOptions(path: $path))->toThrow(InvalidArgumentException::class);
    $config = new Config([ConfigKey::PATH => $path], new Environment([]));
    expect(fn () => WebSocketOptions::fromConfig($config))->toThrow(InvalidArgumentException::class);
})->with(['/ws?room=1', '/ws#section', '/ws room', '/ws%2', '/ws\room', '/ws{room}', '/чат']);

it('allows escaped delimiters in a configured path and a query in the request', function (): void {
    $request = "GET /ws%3Froom?room=1 HTTP/1.1\r\nHost: example.test\r\nConnection: Upgrade\r\n"
        . "Upgrade: websocket\r\nSec-WebSocket-Version: 13\r\n"
        . "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n";
    $response = (new Handshake(new WebSocketOptions(path: '/ws%3Froom')))->accept($request);
    expect($response->status)->toBe(101);
});
