<?php

declare(strict_types=1);

namespace Componenta\WebSocket\Socket {
    function stream_select(?array &$read, ?array &$write, ?array &$except, ?int $seconds, ?int $microseconds): false
    {
        $message = $GLOBALS['selectorWarning'];
        if ($message !== null) {
            $handler = set_error_handler(static fn (): bool => false);
            restore_error_handler();
            $handler(E_WARNING, $message);
        }
        return false;
    }
}

namespace {
    use Componenta\WebSocket\Socket\StreamSocket;
    use Componenta\WebSocket\Socket\StreamSocketSelector;

    require dirname(__DIR__, 2) . '/vendor/autoload.php';

    $selector = new StreamSocketSelector();
    $socket = new StreamSocket(fopen('php://temp', 'r+b'), 'local');
    $caller = static function (): never { throw new LogicException('A native diagnostic leaked to the caller.'); };
    set_error_handler($caller, E_WARNING);
    try {
        foreach (['interrupted system call', 'Unable to select [10004]'] as $message) {
            $GLOBALS['selectorWarning'] = $message;
            try {
                $selector->assertSelectable($socket);
                throw new LogicException('Interrupted admission must fail.');
            } catch (RuntimeException $error) {
                if ($error->getMessage() !== 'Socket admission check was interrupted.') {
                    throw $error;
                }
            }
            $selection = $selector->select([], [$socket], [], 0);
            if ($selection->readable !== [] || $selection->writable !== [] || $selection->readableListeners !== []) {
                throw new LogicException('Interrupted polling must return an empty selection.');
            }
        }

        foreach ([null, 'descriptor unavailable'] as $message) {
            $GLOBALS['selectorWarning'] = $message;
            try {
                $selector->select([], [$socket], [], 0);
                throw new LogicException('Expected selector I/O failure.');
            } catch (RuntimeException $error) {
                $expected = 'Unable to select WebSocket sockets.' . ($message === null ? '' : ' ' . $message);
                if ($error->getMessage() !== $expected) {
                    throw $error;
                }
            }
        }

        $previous = set_error_handler(static fn (): bool => false);
        restore_error_handler();
        if ($previous !== $caller) {
            throw new LogicException('Native polling did not restore the caller error handler.');
        }
    } finally {
        restore_error_handler();
        $socket->close();
    }

    echo "Selector failures classified.\n";
}
