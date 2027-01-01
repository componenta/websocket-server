# Componenta WebSocket Server

WebSocket server, protocol, socket, and connection primitives for Componenta. The package contains the low-level server runtime and application contracts; `componenta/websocket-app` connects it to the Componenta application boot process.

## Installation

```bash
composer require componenta/websocket-server
```

The package requires PHP `^8.4`, `componenta/arrayable`, `componenta/clock`, `componenta/config`, `componenta/http`, and PSR-11.

## Application Contract

Implement `WebSocketApplicationInterface` to handle lifecycle events:

```php
use Componenta\WebSocket\Application\WebSocketApplicationInterface;
use Componenta\WebSocket\Application\Error\WebSocketErrorContextInterface;
use Componenta\WebSocket\Connection\ConnectionInterface;
use Componenta\WebSocket\Protocol\CloseInfo;
use Componenta\WebSocket\Protocol\Message;

final class EchoApplication implements WebSocketApplicationInterface
{
    public function connected(ConnectionInterface $connection): void {}

    public function received(ConnectionInterface $connection, Message $message): void
    {
        $connection->send($message);
    }

    public function disconnected(ConnectionInterface $connection, CloseInfo $close): void {}

    public function failed(WebSocketErrorContextInterface $context): void {}
}
```

Application callbacks receive a stable, restricted `ConnectionInterface` handle, not the transport connection or its socket. Connection data is read-only except for the replaceable context:

| API | Meaning |
|---|---|
| `$connection->id` | Framework connection id. |
| `$connection->remoteAddress` | Remote socket address. |
| `$connection->request` | Parsed WebSocket handshake request. |
| `$connection->context` | Replaceable context; `with()` and `without()` return new contexts, without cloning stored objects. |
| `$connection->state` | Current connection state. |
| `$connection->closeInfo` | Close metadata, or `null` before closing begins. |
| `$connection->send(Message|string $message)` | Queue an existing `Message` or a text string. |
| `$connection->sendText(string $payload)` | Queue a text message. |
| `$connection->sendBinary(string $payload)` | Queue a binary message. |
| `$connection->close(int $code, string $reason)` | Queue a close frame and move the connection toward closing. |

Write methods return `SendResult`. An accepted result means queued, not delivered to the peer. Rejected results include a `$reason` and the current `$queuedBytes` value. Both per-connection and shared outgoing limits apply; handle backpressure rather than assuming sends succeed. Text must be valid UTF-8.

`close()` starts the closing handshake; the connection stops accepting application messages and writes. The runtime waits for the peer's close frame and drains pending bytes within the configured deadline. `CloseInfo::clean` in the disconnect callback is true only for a completed, non-failed closing handshake. Abnormal transport termination is reported as such. Status 1010 is client-only: the server rejects a request to send it and acknowledges an incoming 1010 close without echoing that status. When stopping, the listening socket is closed before existing sessions are drained. Queues on other active connections are scheduled for writing even when those connections are idle.

For a completed close, the reported code and reason describe the side that initiated closing. A locally initiated close retains its local code and reason when the peer acknowledges with different values. A transport failure can replace the handshake metadata.

## Message Routing

For applications that only need message dispatch, use `RoutedWebSocketApplication` with a `MessageRouterInterface`:

```php
use Componenta\WebSocket\Application\CallableMessageRouter;
use Componenta\WebSocket\Application\InMemoryConnectionRegistry;
use Componenta\WebSocket\Application\RoutedWebSocketApplication;

$app = new RoutedWebSocketApplication(
    new CallableMessageRouter(static function ($connection, $message): void {
        $connection->send($message);
    }),
    new InMemoryConnectionRegistry(),
);
```

`RoutedWebSocketApplication` adds connections to the registry on connect, delegates incoming messages to the router, and removes connections on disconnect. The default invoker and server isolate handler exceptions to the affected session. The server attempts Close 1011 before calling `WebSocketApplicationInterface::failed()`. A standalone `SafeWebSocketApplicationInvoker` still queues the close and reports the error itself.

## Configuration

`WebSocketOptions::fromConfig()` reads keys from `Componenta\WebSocket\Config\ConfigKey`:

| Key | Default |
|---|---|
| `HOST` | `127.0.0.1` |
| `PORT` | `8080` |
| `PATH` | `/ws` |
| `ALLOWED_ORIGINS` | `['*']` |
| `MAX_FRAME_PAYLOAD_SIZE` | `1048576` |
| `MAX_MESSAGE_PAYLOAD_SIZE` | `1048576` |
| `HEARTBEAT_INTERVAL_MS` | `30000` |
| `PONG_TIMEOUT_MS` | `10000` |
| `MAX_CONNECTIONS` | `1024` |
| `MAX_OUTGOING_BUFFER_SIZE` | `4194304` |
| `MAX_TOTAL_OUTGOING_BUFFER_SIZE` | `67108864` |
| `MAX_TOTAL_INCOMING_BUFFER_SIZE` | `67108864` |
| `MAX_PENDING_HANDSHAKE_BYTES` | `8192` |
| `PENDING_HANDSHAKE_TIMEOUT_MS` | `10000` |
| `MAX_PENDING_CONNECTIONS` | `128` |
| `IDLE_TIMEOUT_MS` | `0` |
| `CLOSE_HANDSHAKE_TIMEOUT_MS` | `5000` |
| `SHUTDOWN_DRAIN_TIMEOUT_MS` | `1000` |
| `SELECT_TIMEOUT_USEC` | `200000` (Select) |
| `BACKLOG` | `128` |

The shared outgoing limit counts queued wire bytes for established connections within a single server run, not total process memory. The shared incoming limit counts undecoded bytes and retained fragmented payloads across established connections, including each newly received chunk before parsing. Exhaustion fails the affected connection with code 1009 when a close frame can be queued. It does not account for PHP object overhead, temporary copies or data retained by the application. Frame and message payload limits also apply. Pending handshakes have their own size, count and absolute time limits; receiving more bytes does not reset their deadline. Heartbeats use matching Ping/Pong payloads, and the Pong timeout starts when the Ping has been fully written. Time intervals use a monotonic clock. Heartbeat and idle checks are periodic; their observed timeout may be later than the configured interval because of the scan cadence, I/O scheduling or synchronous application callbacks. A zero heartbeat interval or idle timeout disables that feature; a zero shutdown drain timeout disables waiting.

The default `ALLOWED_ORIGINS` permits any origin for compatibility. For browser-facing deployments configure an explicit allowlist of trusted origins. An empty list rejects all supplied origins; an absent Origin is still permitted for non-browser clients. Invalid origin entries are not silently converted to a wildcard. Origin validation is not authentication. The validated origin list and parsed handshake header values are independent of direct PHP references passed by callers.

The configured `PATH` is an absolute URI path, matched without decoding. Use percent escapes for non-ASCII bytes, spaces, literal question marks and hash signs. Queries are allowed on requests. For example, send `/ws?room%5B%5D=one` for the query key `room[]`. Invalid URI characters and malformed entries anywhere in the `Upgrade` and `Connection` lists result in HTTP 400.

The endpoint rejects requests declaring a body or using transfer encoding with HTTP 400, even when they include `Expect`. On an otherwise valid bodyless request, a nonempty expectation such as `Expect: 100-continue` results in HTTP 417.

The incoming frame limit applies to control frames as well. The server uses up to eight bytes for its heartbeat payload. A peer can send an empty Close payload when the configured limit is one byte. The default `FrameCodec` rejects fragmented control frames and control frames over 125 bytes. Both `encodedSize()` and `encode()` throw `InvalidArgumentException` for these frames.

The default server rejects impossible UTF-8 byte sequences in text messages with code 1007, even before a frame or fragmented message is complete. A character can span multiple reads or frames, including a Ping between fragments. If a frame's declared length would exceed the message limit, code 1009 takes precedence over text validation. Standalone frame decoding still waits for the full frame. Custom codecs and assemblers keep their existing interfaces and control when they validate text.

## Registered Services

The provider factories accept `Componenta\Config\ContainerValue` from Config 4.1. They resolve dependencies through `service()` and read options directly from the configuration. The application resolver uses the underlying PSR-11 container for service IDs, including callable and router bindings.

`Componenta\WebSocket\ConfigProvider` registers defaults for:

- `WebSocketServerInterface`
- `WebSocketOptionsInterface`
- `HandshakeInterface`
- `ConnectionFactoryInterface`
- `EventLoopInterface`
- `Componenta\Clock\MonotonicClockInterface`
- `SocketListenerFactoryInterface`
- `SocketSelectorInterface`
- `WebSocketApplicationResolverInterface`
- `WebSocketApplicationInvokerInterface`

The default server uses stream sockets and a select-based event loop. IPv6 bind addresses may be supplied with or without brackets. A stopped server does not stop unrelated loop work. Registered timers, watchers, their owning event loop, and live stream socket and listener wrappers cannot be cloned. Default stream wrappers reject resources that refuse nonblocking mode; on construction failure the supplied resource remains owned by its caller. Pending handshake read errors are reported without announcing an application connection. Native stream I/O failures return typed error results even with a caller diagnostic handler installed; that handler is restored after the operation. Shutdown I/O errors are reported separately from ordinary EOF. Error reporting is best effort: failure to construct an error context or invoke the reporter does not stop other sessions or interrupt cleanup. An unexpected exception from a custom application invoker is handled as an application failure, not as a client protocol violation. `MAX_CONNECTIONS` is an application admission limit, not a guarantee that the operating system or `stream_select()` can support that many file descriptors. Unselectable sockets are rejected at admission. For larger deployments, provide a compatible selector or event loop.

Fatal failures during listener creation, polling or loop callbacks reach the caller of `run()` as the original throwable after cleanup. The application receives a best-effort `failed()` notification with phase `LISTEN`, `SELECT` or `LOOP`. A CLI launcher can let that exception propagate for a nonzero exit status. Normal stops return normally, and failures scoped to a single connection are handled inside the server.

On a terminal socket read or write failure the server removes the session and closes the socket before calling `failed()`. The connection handle rejects new writes. A shutdown I/O failure keeps its transport cause even if the reporter suspends beyond the drain deadline. When the server can queue an error Close, it attempts an immediate write before notifying the application. If scheduling or writing the Close also fails, the application receives the original `READ` or `APPLICATION` error before the `WRITE` error. When the error Close does not fit, the server retires the session before reporting the failure.

## Revolt event loop

Install the optional scheduler with `composer require 'revolt/event-loop:^1.0'`. In the application's Componenta config, add this alias after loading the WebSocket server provider.

```php
use Componenta\Config\ConfigKey;
use Componenta\WebSocket\Loop\EventLoopInterface;
use Componenta\WebSocket\Loop\RevoltEventLoop;

return [
    ConfigKey::DEPENDENCIES => [
        ConfigKey::ALIASES => [EventLoopInterface::class => RevoltEventLoop::class],
    ],
];
```

For direct server construction, pass `new RevoltEventLoop($clock)` as the loop argument. The adapter uses the host's Revolt driver. It accepts open nonblocking socket streams. `SelectEventLoop` is the default binding. To switch back, remove the alias and restart the worker.

Revolt dispatches overdue timers by deadline, including timers that expired between runs. Select dispatches the ready snapshot in registration order. Revolt starts deferred callbacks in FIFO order. A suspended callback can be resumed by another defer on the same loop.

Suspending `connected()` or `received()` pauses I/O and heartbeat checks for that connection. The time spent handling input is excluded from an outstanding Ping write or Pong wait on Revolt. Idle, close and shutdown deadlines still apply. Set a deadline for application work that can suspend indefinitely. Other connections continue receiving heartbeat checks even if a disconnect handler suspends.

Stopping the server closes the listener and drains active sockets up to the shared deadline using Revolt. If a handler still owns the decoder when draining starts, the server can send Close and finalize the connection by the deadline. The server releases all remaining sockets before dispatching shutdown notifications, including when the drain timeout is zero. On Revolt those notifications start independently. A suspended handler may resume after `run()` returns and observes a closed connection.

With the Revolt stream driver, platform select limits still apply. The test workflows report the driver and compare it with Select and the native uv driver. See [runtime benchmarks](benchmarks/README.md).

## Upgrading from 2.0

Review launchers that assumed every `run()` returned normally. Handle the new `LISTEN` and `LOOP` phases in exhaustive matches on `WebSocketErrorPhase`. Check configured paths and HTTP upgrade headers against the stricter validation rules above. Select remains the default.

## Migrating custom runtime implementations

Application callback signatures and `ConnectionInterface` are unchanged. Applications must not cast their connection handles to a concrete transport class or depend on socket operations.

Custom runtime adapters need to implement the following contracts:

| Contract | Migration |
|---|---|
| `Componenta\Clock\MonotonicClockInterface` | Supply monotonic nanoseconds through `nowNanoseconds(): int\|float`. WebSocket options and event-loop delays remain in milliseconds. |
| `TransportConnectionInterface` | Provide the stable restricted `application` handle, `setWriteNotifier()`, `readyToClose`, `failProtocol()`, `awaitingPong` and `pingSent`. Replace `appendBytes()` with `receiveBytes(string $bytes, Closure $onMessage): void`; dispatch messages synchronously in wire order before processing later frames. Notify the runtime when the queue becomes nonempty or closing begins. |
| `PendingConnectionInterface` | Use `append(string $bytes)` and `expired(float $nowMs, int $timeoutMs)`; the former activity timestamps and redundant remote address are no longer exposed. |
| `ConnectionFactoryInterface` | Accept optional shared `BufferBudget` instances for outgoing and incoming bytes; enforce reservations until the bytes are sent, consumed or discarded. Message assemblers must be dedicated to a connection and report retained payload bytes via `bufferedBytes`. `Connection` rejects an assembler already owned by another live connection, even if it is empty. |
| `WebSocketApplicationInvokerInterface` | Return a boolean from `connected()` and `received()` to indicate callback completion; false indicates callback failure, with best-effort reporting. |
| `SocketSelectorInterface` | Implement `assertSelectable()` to reject unusable targets before registering watchers. |
| `WebSocketOptionsInterface` | Provide `closeHandshakeTimeoutMs`, `maxTotalOutgoingBufferSize` and `maxTotalIncomingBufferSize`. |

## Boundary

This package does not provide application entry points, `config/websocket.php` loading, or Componenta bootloader registration. Use `componenta/websocket-app` for Componenta application integration.

Supervisor contracts such as `WorkerInterface`, `WorkerRegistryInterface`, and `WorkerMessageBusInterface` are declared here because they describe the socket server runtime. A concrete multi-process supervisor is an application/deployment concern.

## Development checks

Install development dependencies and run `vendor/bin/pest`. With Xdebug enabled, `XDEBUG_MODE=coverage vendor/bin/pest --coverage --coverage-clover=coverage.xml` measures in-process source line coverage. See [benchmarks](benchmarks/README.md), [targeted mutation checks](tests/Mutation/README.md) and [TCP stress acceptance](tests/Stress/README.md). Subprocess workloads are not included in the in-process coverage report.
