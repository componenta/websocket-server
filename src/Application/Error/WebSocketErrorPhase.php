<?php

declare(strict_types=1);

namespace Componenta\WebSocket\Application\Error;

enum WebSocketErrorPhase: string
{
    case LISTEN = 'listen';
    case ACCEPT = 'accept';
    case HANDSHAKE = 'handshake';
    case READ = 'read';
    case WRITE = 'write';
    case APPLICATION = 'application';
    case SELECT = 'select';
    case LOOP = 'loop';
    case SHUTDOWN = 'shutdown';
}
