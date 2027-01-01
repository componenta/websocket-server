<?php

declare(strict_types=1);

use Componenta\WebSocket\Connection\Connection;
use Componenta\WebSocket\Connection\ConnectionContext;
use Componenta\WebSocket\Connection\ConnectionState;
use Componenta\WebSocket\Protocol\FrameCodec;
use Componenta\WebSocket\Protocol\Handshake\HandshakeRequest;
use Componenta\WebSocket\Protocol\MessageAssembler;
use Componenta\WebSocket\Socket\StreamSocket;

it('releases closed contexts after the last owner leaves without a cycle collection', function (): void {
    $enabled = gc_enabled();
    gc_disable();
    try {
        $transport = new Connection(
            new StreamSocket(fopen('php://temp', 'r+'), 'local'), new FrameCodec(), new MessageAssembler(64),
            64, 'sample', new HandshakeRequest('GET', '/ws', '/ws', []),
            new ConnectionContext(['trace' => 'finished']),
        );
        $weak = WeakReference::create($transport->context);
        $handle = $transport->application;
        $transport->markClosed();
        $transport->socket->close();
        expect($transport->application)->toBe($handle);

        unset($transport);
        expect($handle->state)->toBe(ConnectionState::CLOSED)
            ->and($handle->context->get('trace'))->toBe('finished');
        unset($handle);
        expect($weak->get() === null)->toBeTrue();
    } finally {
        if ($enabled) {
            gc_enable();
        }
        gc_collect_cycles();
    }
});
