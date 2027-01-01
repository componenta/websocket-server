<?php

declare(strict_types=1);

use Componenta\Clock\MonotonicClock;
use Componenta\Clock\MonotonicClockInterface;
use Componenta\WebSocket\Loop\EventLoopInterface;
use Componenta\WebSocket\Loop\RevoltEventLoop;
use Componenta\WebSocket\Loop\SelectEventLoop;
use Componenta\WebSocket\Socket\StreamSocket;
use Componenta\WebSocket\Socket\StreamSocketInterface;
use Componenta\WebSocket\Socket\StreamSocketListener;
use Componenta\WebSocket\Socket\StreamSocketSelector;
use Componenta\WebSocket\Tests\Support\LoopbackSocketPair;
use PHPUnit\Framework\MockObject\Runtime\PropertyHook;
use Revolt\EventLoop;

dataset('event loop backends', [
    'Select' => [static fn () => new SelectEventLoop(new StreamSocketSelector(), new MonotonicClock())],
    'Revolt' => [static fn () => new RevoltEventLoop(new MonotonicClock())],
]);

it('runs an empty loop and resumes deferred work in order after stop or failure', function (Closure $create) {
    $loop = $create();
    $loop->run();
    $trace = [];
    $failure = new RuntimeException('worker failed');
    $loop->defer(function () use ($loop, &$trace): void {
        expect(fn () => $loop->run())->toThrow(LogicException::class, 'Event loop is already running.');
        $trace[] = 'first';
        $loop->defer(static function () use (&$trace): void { $trace[] = 'last'; });
        $loop->stop();
    });
    $loop->defer(static function () use ($loop, $failure): never {
        $loop->stop();
        throw $failure;
    });
    $loop->defer(static function () use (&$trace): void { $trace[] = 'next'; });
    $loop->run();
    expect($trace)->toBe(['first']);

    $caught = null;
    try {
        $loop->run();
    } catch (RuntimeException $error) {
        $caught = $error;
    }
    expect($caught)->toBe($failure)
        ->and($trace)->toBe(['first']);
    $loop->run();
    expect($trace)->toBe(['first', 'next', 'last']);
})->with('event loop backends');

it('disables one-shot timers before dispatch and releases cancelled callback captures', function (Closure $create) {
    $loop = $create();
    expect(fn () => $loop->delay(0, static fn () => null))->toThrow(InvalidArgumentException::class);
    $capture = new stdClass();
    $weak = WeakReference::create($capture);
    $later = $loop->delay(100, static fn () => $capture);
    unset($capture);
    $first = $loop->delay(1, static function () use (&$first, $later, $weak): void {
        expect($first->enabled)->toBeFalse();
        $later->cancel();
        $later->cancel();
        expect($weak->get())->toBeNull();
    });
    $loop->run();
    expect($first->enabled)->toBeFalse()->and($later->enabled)->toBeFalse();
    expect(fn () => clone $loop)->toThrow(Error::class);
    expect(fn () => clone $first)->toThrow(Error::class);
})->with('event loop backends');

it('replaces read and write interest on a nonblocking TCP stream', function (Closure $create) {
    $loop = $create();
    [$stream, $peer] = LoopbackSocketPair::open();
    $socket = new StreamSocket($stream, 'loopback');
    $trace = [];
    $unexpected = static fn () => throw new RuntimeException('a retired watcher was called');
    $oldRead = $loop->onReadable($socket, $unexpected);
    $oldWrite = $loop->onWritable($socket, $unexpected);
    $reader = $loop->onReadable($socket, static function () use ($socket, &$reader, &$trace): void {
        $trace[] = $socket->read(8)->bytes;
        $reader->cancel();
    });
    $writer = $loop->onWritable($socket, static function () use (&$writer, &$trace): void {
        $trace[] = 'writable';
        $writer->cancel();
    });
    $deadline = $loop->delay(500, static fn () => $loop->stop());
    try {
        fwrite($peer, 'ready');
        $loop->run();
        expect($trace)->toEqualCanonicalizing(['ready', 'writable'])
            ->and($oldRead->enabled)->toBeFalse()
            ->and($oldWrite->enabled)->toBeFalse();
        expect(fn () => clone $reader)->toThrow(Error::class);
    } finally {
        $deadline->cancel();
        $reader->cancel();
        $writer->cancel();
        $socket->close();
        fclose($peer);
    }
})->with('event loop backends');

it('stops before dispatching later work after noticing a readable listener', function (Closure $create) {
    /** @var EventLoopInterface $loop */
    $loop = $create();
    $stream = stream_socket_server('tcp://127.0.0.1:0');
    $listener = new StreamSocketListener($stream);
    $client = stream_socket_client('tcp://' . stream_socket_get_name($stream, false), timeout: 1);
    $accepted = false;
    $afterStop = false;
    $deadline = $loop->delay(500, static fn () => $loop->stop());
    $watcher = $loop->onReadable($listener, static function () use ($listener, $loop, &$accepted, &$afterStop): void {
        $peer = $listener->accept();
        $accepted = $peer !== null;
        $peer?->close();
        $loop->defer(static function () use (&$afterStop): void { $afterStop = true; });
        $loop->stop();
    });
    try {
        $loop->run();
        expect($accepted)->toBeTrue()->and($afterStop)->toBeFalse();
        $watcher->cancel();
        $deadline->cancel();
        $loop->run();
        expect($afterStop)->toBeTrue();
    } finally {
        $watcher->cancel();
        $deadline->cancel();
        $listener->close();
        fclose($client);
    }
})->with('event loop backends');

it('leaves the host running and keeps stopped Revolt work dormant until restart', function (): void {
    $loop = new RevoltEventLoop(new MonotonicClock());
    $trace = [];
    $identifiers = EventLoop::getIdentifiers();
    $loop->delay(5, static function () use (&$trace): void { $trace[] = 'owned timer'; });
    $loop->defer(static fn () => $loop->stop());
    $loop->defer(static function () use (&$trace): void { $trace[] = 'owned defer'; });
    EventLoop::defer(static function () use ($loop, &$trace): void {
        $loop->run();
        $trace[] = 'server returned';
        EventLoop::delay(0.01, static function () use (&$trace): void { $trace[] = 'host timer'; });
    });
    EventLoop::run();
    expect($trace)->toBe(['server returned', 'host timer'])
        ->and(EventLoop::getIdentifiers())->toBe($identifiers);
    $loop->run();
    expect($trace)->toBe(['server returned', 'host timer', 'owned defer', 'owned timer']);
});

it('lets deferred work resume a suspended Revolt callback in FIFO order', function (bool $nested): void {
    $loop = new RevoltEventLoop(new MonotonicClock());
    $trace = [];
    $waiting = null;
    $resume = static function () use (&$waiting, &$trace): void {
        $trace[] = 'resume';
        $waiting->resume();
    };
    $loop->defer(static function () use ($loop, $nested, $resume, &$trace, &$waiting): void {
        $waiting = EventLoop::getSuspension();
        $trace[] = 'start';
        if ($nested) {
            $loop->defer($resume);
        }
        $waiting->suspend();
        $trace[] = 'done';
    });
    $loop->defer(static function () use (&$trace): void { $trace[] = 'next'; });
    if (!$nested) {
        $loop->defer($resume);
    }

    $deadline = EventLoop::delay(0.5, $loop->stop(...));
    try {
        $loop->run();
        expect($trace)->toBe(['start', 'next', 'resume', 'done']);
    } finally {
        EventLoop::cancel($deadline);
    }
})->with(['already queued' => false, 'nested' => true]);

it('omits later ready socket callbacks after stop', function (Closure $create) {
    $loop = $create();
    [$first, $peerA] = LoopbackSocketPair::open();
    [$second, $peerB] = LoopbackSocketPair::open();
    $a = new StreamSocket($first, 'loopback');
    $b = new StreamSocket($second, 'loopback');
    $calls = 0;
    $stop = static function () use ($loop, &$calls): void {
        ++$calls;
        $loop->stop();
    };
    $firstWatcher = $loop->onWritable($a, $stop);
    $secondWatcher = $loop->onWritable($b, $stop);
    $deadline = $loop->delay(500, $loop->stop(...));
    try {
        $loop->run();
        expect($calls)->toBe(1);
    } finally {
        $firstWatcher->cancel();
        $secondWatcher->cancel();
        $deadline->cancel();
        $a->close();
        $b->close();
        fclose($peerA);
        fclose($peerB);
    }
})->with('event loop backends');

it('cannot deliver readiness from a retired stream to a watcher reusing its socket ID', function (Closure $create) {
    $loop = $create();
    [$first, $peerA] = LoopbackSocketPair::open();
    [$second, $peerB] = LoopbackSocketPair::open();
    $a = $this->createStub(StreamSocketInterface::class);
    $a->method(PropertyHook::get('id'))->willReturn('reused');
    $a->method(PropertyHook::get('resource'))->willReturn($first);
    $b = $this->createStub(StreamSocketInterface::class);
    $b->method(PropertyHook::get('id'))->willReturn('reused');
    $b->method(PropertyHook::get('resource'))->willReturn($second);
    $watcher = $loop->onReadable($a, static fn () => throw new RuntimeException('retired reader invoked'));
    $received = null;
    $replacement = null;
    $deadline = $loop->delay(500, $loop->stop(...));
    try {
        fwrite($peerA, 'old');
        $loop->defer(static function () use ($loop, $b, $second, $peerB, &$replacement, &$received): void {
            $replacement = $loop->onReadable($b, static function () use ($loop, $second, &$received): void {
                $received = fread($second, 3);
                $loop->stop();
            });
            fwrite($peerB, 'new');
        });
        $loop->run();
        expect($received)->toBe('new')->and($watcher->enabled)->toBeFalse();
    } finally {
        $watcher->cancel();
        $replacement?->cancel();
        $deadline->cancel();
        fclose($first);
        fclose($second);
        fclose($peerA);
        fclose($peerB);
    }
})->with('event loop backends');

it('preserves deadline order for Revolt timers across a restart', function (int $restartMs, int $stepMs): void {
    $clock = new class implements MonotonicClockInterface {
        public int $nowMs = 0;
        public int $stepMs = 0;

        public function nowNanoseconds(): int
        {
            $now = $this->nowMs;
            $this->nowMs += $this->stepMs;
            return $now * 1_000_000;
        }
    };
    $loop = new RevoltEventLoop($clock);
    $trace = [];
    $later = $loop->delay(1000, static function () use (&$trace): void { $trace[] = 'later'; });
    $loop->delay(500, static function () use (&$trace, $later): void {
        $trace[] = 'earlier';
        $later->cancel();
    });
    $loop->defer($loop->stop(...));
    $loop->run();
    expect($trace)->toBe([]);

    $clock->nowMs = $restartMs;
    $clock->stepMs = $stepMs;
    $loop->defer(static function () use (&$trace): void { $trace[] = 'deferred'; });
    $loop->run();

    expect($trace)->toBe(['deferred', 'earlier'])
        ->and($later->enabled)->toBeFalse();
})->with([
    'expired while stopped' => [1500, 0],
    'clock advances during registration' => [499, 600],
]);

it('dispatches overdue timers using the backend ordering', function (Closure $create, array $expected): void {
    $loop = $create();
    $order = [];
    $loop->delay(20, static function () use (&$order): void { $order[] = 'later deadline'; });
    $loop->delay(10, static function () use (&$order): void { $order[] = 'earlier deadline'; });
    $loop->defer(static fn () => usleep(30_000));
    $loop->run();
    expect($order)->toBe($expected);
})->with([
    'Select keeps registration order' => [
        static fn () => new SelectEventLoop(new StreamSocketSelector(), new MonotonicClock()),
        ['later deadline', 'earlier deadline'],
    ],
    'Revolt keeps deadline order' => [
        static fn () => new RevoltEventLoop(new MonotonicClock()),
        ['earlier deadline', 'later deadline'],
    ],
]);
