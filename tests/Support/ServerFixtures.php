<?php

declare(strict_types=1);

use Componenta\Clock\MonotonicClockInterface;
use Componenta\WebSocket\Application\Error\WebSocketErrorContextFactory;
use Componenta\WebSocket\Application\Error\WebSocketErrorContextInterface;
use Componenta\WebSocket\Application\SafeWebSocketApplicationInvoker;
use Componenta\WebSocket\Application\WebSocketApplicationInterface;
use Componenta\WebSocket\Application\WebSocketApplicationInvokerInterface;
use Componenta\WebSocket\Config\WebSocketOptions;
use Componenta\WebSocket\Config\WebSocketOptionsInterface;
use Componenta\WebSocket\Connection\Connection;
use Componenta\WebSocket\Connection\ConnectionFactory;
use Componenta\WebSocket\Connection\ConnectionInterface;
use Componenta\WebSocket\Connection\PendingConnectionFactory;
use Componenta\WebSocket\Loop\EventLoopInterface;
use Componenta\WebSocket\Loop\SelectEventLoop;
use Componenta\WebSocket\Protocol\CloseInfo;
use Componenta\WebSocket\Protocol\Frame;
use Componenta\WebSocket\Protocol\FrameCodec;
use Componenta\WebSocket\Protocol\FrameCodecInterface;
use Componenta\WebSocket\Protocol\Handshake\Handshake;
use Componenta\WebSocket\Protocol\Message;
use Componenta\WebSocket\Protocol\MessageAssemblerFactory;
use Componenta\WebSocket\Protocol\Opcode;
use Componenta\WebSocket\Socket\SocketInterface;
use Componenta\WebSocket\Socket\SocketListenerFactoryInterface;
use Componenta\WebSocket\Socket\SocketListenerInterface;
use Componenta\WebSocket\Socket\SocketReadResult;
use Componenta\WebSocket\Socket\SocketReadStatus;
use Componenta\WebSocket\Socket\SocketSelection;
use Componenta\WebSocket\Socket\SocketSelectorInterface;
use Componenta\WebSocket\Socket\SocketWriteResult;
use Componenta\WebSocket\Socket\SocketWriteStatus;
use Componenta\WebSocket\Transport\Server;
use Componenta\WebSocket\Transport\WebSocketServerInterface;

final class ServerBackpressureClock implements MonotonicClockInterface
{
    private int $tick = 0;

    public function __construct(
        private readonly float $stepMs = 0.1,
    ) {}

    public function nowNanoseconds(): int|float
    {
        return ($this->tick++ * $this->stepMs) * 1_000_000;
    }
}

final class ServerBackpressureSocket implements SocketInterface
{
    public string $written = '';
    public int $writeCalls = 0;
    public bool $closed = false;

    /** @var list<SocketReadResult> */
    private array $reads;

    public bool $eof {
        get => false;
    }

    public function __construct(
        public int|string $id,
        public string $remoteAddress,
        SocketReadResult ...$reads,
    ) {
        $this->reads = $reads;
    }

    public function read(int $maxBytes): SocketReadResult
    {
        return array_shift($this->reads) ?? new SocketReadResult(SocketReadStatus::EMPTY);
    }

    public function write(string $bytes): SocketWriteResult
    {
        $this->writeCalls++;

        if ($this->writeCalls === 1) {
            return new SocketWriteResult(SocketWriteStatus::BLOCKED);
        }

        $this->written .= $bytes;

        return new SocketWriteResult(SocketWriteStatus::WRITTEN, strlen($bytes));
    }

    public function close(): void
    {
        $this->closed = true;
    }
}

final class ServerPartialWriteSocket implements SocketInterface
{
    public string $written = '';
    public int $writeCalls = 0;
    public int $partialWriteCalls = 0;
    public bool $closed = false;

    /** @var list<SocketReadResult> */
    private array $reads;

    private bool $handshakeFlushed = false;

    public bool $eof {
        get => false;
    }

    public function __construct(
        public int|string $id,
        public string $remoteAddress,
        private readonly int $partialBytes,
        SocketReadResult ...$reads,
    ) {
        $this->reads = $reads;
    }

    public function read(int $maxBytes): SocketReadResult
    {
        return array_shift($this->reads) ?? new SocketReadResult(SocketReadStatus::EMPTY);
    }

    public function write(string $bytes): SocketWriteResult
    {
        $this->writeCalls++;

        if (!$this->handshakeFlushed && str_starts_with($bytes, 'HTTP/1.1 ')) {
            $this->written .= $bytes;
            $this->handshakeFlushed = str_contains($this->written, "\r\n\r\n");

            return new SocketWriteResult(SocketWriteStatus::WRITTEN, strlen($bytes));
        }

        $writtenBytes = min($this->partialBytes, strlen($bytes));

        if ($writtenBytes === 0) {
            return new SocketWriteResult(SocketWriteStatus::WRITTEN);
        }

        $this->partialWriteCalls++;
        $this->written .= substr($bytes, 0, $writtenBytes);

        return new SocketWriteResult(SocketWriteStatus::WRITTEN, $writtenBytes);
    }

    public function close(): void
    {
        $this->closed = true;
    }
}

final class ServerScriptedSocket implements SocketInterface
{
    public string $written = '';
    public int $writeCalls = 0;
    public bool $closed = false;

    /** @var list<SocketReadResult|Throwable> */
    private array $reads;

    /** @var list<SocketWriteResult|Throwable> */
    private array $writes;

    public bool $eof {
        get => false;
    }

    /**
     * @param list<SocketReadResult|Throwable> $reads
     * @param list<SocketWriteResult|Throwable> $writes
     */
    public function __construct(
        public int|string $id,
        public string $remoteAddress,
        array $reads = [],
        array $writes = [],
        private readonly ?Throwable $closeFailure = null,
    ) {
        $this->reads = $reads;
        $this->writes = $writes;
    }

    public function read(int $maxBytes): SocketReadResult
    {
        $result = array_shift($this->reads);
        if ($result instanceof Throwable) {
            throw $result;
        }

        return $result ?? new SocketReadResult(SocketReadStatus::EMPTY);
    }

    public function write(string $bytes): SocketWriteResult
    {
        $this->writeCalls++;
        $result = array_shift($this->writes);
        if ($result instanceof Throwable) {
            throw $result;
        }

        if ($result === null) {
            $this->written .= $bytes;

            return new SocketWriteResult(SocketWriteStatus::WRITTEN, strlen($bytes));
        }

        if ($result->status === SocketWriteStatus::WRITTEN) {
            $writtenBytes = $result->writtenBytes === 0 ? strlen($bytes) : min($result->writtenBytes, strlen($bytes));
            $this->written .= substr($bytes, 0, $writtenBytes);

            return new SocketWriteResult(SocketWriteStatus::WRITTEN, $writtenBytes, $result->reason);
        }

        return $result;
    }

    public function close(): void
    {
        $this->closed = true;
        if ($this->closeFailure !== null) {
            throw $this->closeFailure;
        }
    }
}

final class ServerBackpressureListener implements SocketListenerInterface
{
    public function __construct(
        public int|string $id,
        private ?SocketInterface $socket,
    ) {}

    public function accept(): ?SocketInterface
    {
        $socket = $this->socket;
        $this->socket = null;

        return $socket;
    }

    public function close(): void {}
}

final class ServerQueueListener implements SocketListenerInterface
{
    public bool $closed = false;

    /** @var list<SocketInterface|Throwable> */
    private array $sockets;

    public function __construct(
        public int|string $id,
        SocketInterface|Throwable ...$sockets,
    ) {
        $this->sockets = $sockets;
    }

    public bool $hasPending {
        get => $this->sockets !== [];
    }

    public function accept(): ?SocketInterface
    {
        $next = array_shift($this->sockets);
        if ($next instanceof Throwable) {
            throw $next;
        }
        return $next;
    }

    public function close(): void
    {
        $this->closed = true;
    }
}

final readonly class ServerBackpressureListenerFactory implements SocketListenerFactoryInterface
{
    public function __construct(
        private SocketListenerInterface $listener,
    ) {}

    public function listen(WebSocketOptionsInterface $options): SocketListenerInterface
    {
        return $this->listener;
    }
}

final class ServerQueueSelector implements SocketSelectorInterface
{
    public function assertSelectable(SocketInterface|SocketListenerInterface $target): void {}

    public function select(iterable $listeners, iterable $read, iterable $write, int $timeoutUsec): SocketSelection
    {
        $readableListeners = [];
        $readable = [];
        $writable = [];

        foreach ($listeners as $listener) {
            if (!$listener instanceof ServerQueueListener || !$listener->hasPending) {
                continue;
            }

            $readableListeners[$listener->id] = $listener;
        }

        foreach ($read as $socket) {
            $readable[$socket->id] = $socket;
        }

        foreach ($write as $socket) {
            $writable[$socket->id] = $socket;
        }

        return new SocketSelection($readableListeners, $readable, $writable);
    }
}

final readonly class ServerFailingSelector implements SocketSelectorInterface
{
    public function __construct(private RuntimeException $error) {}

    public function assertSelectable(SocketInterface|SocketListenerInterface $target): void {}

    public function select(iterable $listeners, iterable $read, iterable $write, int $timeoutUsec): SocketSelection
    {
        throw $this->error;
    }
}

final class ServerBackpressureSelector implements SocketSelectorInterface
{
    public function assertSelectable(SocketInterface|SocketListenerInterface $target): void {}

    private int $calls = 0;

    public function select(iterable $listeners, iterable $read, iterable $write, int $timeoutUsec): SocketSelection
    {
        $this->calls++;

        if ($this->calls === 1) {
            $listener = $this->first($listeners);

            return new SocketSelection($listener === null ? [] : [$listener->id => $listener], [], []);
        }

        if ($this->calls === 2) {
            $socket = $this->first($read);

            return new SocketSelection([], $socket === null ? [] : [$socket->id => $socket], []);
        }

        $socket = $this->first($write);

        return new SocketSelection([], [], $socket === null ? [] : [$socket->id => $socket]);
    }

    /**
     * @template T
     * @param iterable<T> $items
     * @return T|null
     */
    private function first(iterable $items): mixed
    {
        foreach ($items as $item) {
            return $item;
        }

        return null;
    }
}

final class ServerBackpressureApplication implements WebSocketApplicationInterface
{
    public ?WebSocketServerInterface $server = null;
    public int $connected = 0;
    public int $disconnected = 0;
    public ?CloseInfo $lastClose = null;

    /** @var list<WebSocketErrorContextInterface> */
    public array $errors = [];

    public function __construct(
        private readonly bool $stopOnConnected = true,
        private readonly bool $stopOnDisconnected = false,
        private readonly bool $stopOnFailed = false,
    ) {}

    public function connected(ConnectionInterface $connection): void
    {
        $this->connected++;

        if ($this->stopOnConnected) {
            $this->server?->stop();
        }
    }

    public function received(ConnectionInterface $connection, Message $message): void {}

    public function disconnected(ConnectionInterface $connection, CloseInfo $close): void
    {
        $this->disconnected++;
        $this->lastClose = $close;

        if ($this->stopOnDisconnected) {
            $this->server?->stop();
        }
    }

    public function failed(WebSocketErrorContextInterface $context): void
    {
        $this->errors[] = $context;

        if ($this->stopOnFailed) {
            $this->server?->stop();
        }
    }
}

final class ServerRuntimeApplication implements WebSocketApplicationInterface
{
    public ?WebSocketServerInterface $server = null;
    public int $connected = 0;
    public int $received = 0;
    public int $disconnected = 0;
    public ?CloseInfo $lastClose = null;

    /** @var list<WebSocketErrorContextInterface> */
    public array $errors = [];

    public function __construct(
        private readonly ?string $sendOnConnected = null,
        private readonly bool $stopOnReceived = false,
        private readonly bool $stopOnDisconnected = false,
        private readonly bool $stopOnFailed = false,
    ) {}

    public function connected(ConnectionInterface $connection): void
    {
        $this->connected++;

        if ($this->sendOnConnected !== null) {
            $connection->sendText($this->sendOnConnected);
        }
    }

    public function received(ConnectionInterface $connection, Message $message): void
    {
        $this->received++;

        if ($this->stopOnReceived) {
            $this->server?->stop();
        }
    }

    public function disconnected(ConnectionInterface $connection, CloseInfo $close): void
    {
        $this->disconnected++;
        $this->lastClose = $close;

        if ($this->stopOnDisconnected) {
            $this->server?->stop();
        }
    }

    public function failed(WebSocketErrorContextInterface $context): void
    {
        $this->errors[] = $context;

        if ($this->stopOnFailed) {
            $this->server?->stop();
        }
    }
}

function serverTestHandshake(string $path = '/ws', string $key = 'dGhlIHNhbXBsZSBub25jZQ=='): string
{
    return "GET {$path} HTTP/1.1\r\n"
        . "Host: example.com\r\n"
        . "Connection: Upgrade\r\n"
        . "Upgrade: websocket\r\n"
        . "Sec-WebSocket-Version: 13\r\n"
        . "Sec-WebSocket-Key: {$key}\r\n"
        . "\r\n";
}

function serverTestErrorFactory(): WebSocketErrorContextFactory
{
    return new WebSocketErrorContextFactory();
}

function serverTestApplicationInvoker(): SafeWebSocketApplicationInvoker
{
    return new SafeWebSocketApplicationInvoker(serverTestErrorFactory());
}

function serverTestClientFrame(Opcode $opcode, string $payload, bool $masked = true): string
{
    return (new FrameCodec())->encode(new Frame($opcode, $payload), masked: $masked, maskKey: 'test');
}

function serverTestRuntime(
    WebSocketOptions $options,
    SocketListenerInterface $listener,
    MonotonicClockInterface $clock,
    ?EventLoopInterface $loop = null,
    FrameCodecInterface $codec = new FrameCodec(),
    ?WebSocketApplicationInvokerInterface $invoker = null,
): Server {
    return new Server(
        $options,
        new ServerBackpressureListenerFactory($listener),
        $loop ?? new SelectEventLoop(new ServerQueueSelector(), $clock, $options->selectTimeoutUsec),
        new Handshake($options),
        new ConnectionFactory($codec, $options, new MessageAssemblerFactory()),
        new PendingConnectionFactory($clock),
        $invoker ?? serverTestApplicationInvoker(),
        serverTestErrorFactory(),
        $clock,
    );
}
