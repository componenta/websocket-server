<?php

declare(strict_types=1);

namespace Componenta\WebSocket\Config;

use Componenta\Config\Config;
use Componenta\WebSocket\Protocol\ResourceName;

final readonly class WebSocketOptions implements WebSocketOptionsInterface
{
    /** @var list<string> */
    public array $allowedOrigins;

    /**
     * @param array<array-key, string> $allowedOrigins
     */
    public function __construct(
        public string $host = '127.0.0.1',
        public int $port = 8080,
        public string $path = '/ws',
        array $allowedOrigins = ['*'],
        public int $maxFramePayloadSize = 1_048_576,
        public int $maxMessagePayloadSize = 1_048_576,
        public int $maxOutgoingBufferSize = 4_194_304,
        public int $maxPendingHandshakeBytes = 8192,
        public int $pendingHandshakeTimeoutMs = 10_000,
        public int $maxPendingConnections = 128,
        public int $heartbeatIntervalMs = 30_000,
        public int $pongTimeoutMs = 10_000,
        public int $idleTimeoutMs = 0,
        public int $shutdownDrainTimeoutMs = 1_000,
        public int $maxConnections = 1024,
        public int $selectTimeoutUsec = 200_000,
        public int $backlog = 128,
        public int $closeHandshakeTimeoutMs = 5_000,
        public int $maxTotalOutgoingBufferSize = 67_108_864,
        public int $maxTotalIncomingBufferSize = 67_108_864,
    ) {
        $this->allowedOrigins = self::copyOrigins($allowedOrigins);

        if ($this->port < 1 || $this->port > 65_535) {
            throw new \InvalidArgumentException('WebSocket port must be between 1 and 65535.');
        }

        if (!ResourceName::isValid($this->path)) {
            throw new \InvalidArgumentException('WebSocket path must start with "/" and use valid URI path characters or percent escapes.');
        }

        if ($this->maxFramePayloadSize < 1) {
            throw new \InvalidArgumentException('WebSocket max frame payload size must be positive.');
        }

        if ($this->maxMessagePayloadSize < 1) {
            throw new \InvalidArgumentException('WebSocket max message payload size must be positive.');
        }

        if ($this->maxOutgoingBufferSize < 1) {
            throw new \InvalidArgumentException('WebSocket max outgoing buffer size must be positive.');
        }

        if ($this->maxTotalOutgoingBufferSize < 1) {
            throw new \InvalidArgumentException('WebSocket total outgoing buffer size must be positive.');
        }

        if ($this->maxTotalIncomingBufferSize < 1) {
            throw new \InvalidArgumentException('WebSocket total incoming buffer size must be positive.');
        }

        if ($this->maxPendingHandshakeBytes < 1) {
            throw new \InvalidArgumentException('WebSocket max pending handshake bytes must be positive.');
        }

        if ($this->pendingHandshakeTimeoutMs < 1) {
            throw new \InvalidArgumentException('WebSocket pending handshake timeout must be positive.');
        }

        if ($this->maxPendingConnections < 1) {
            throw new \InvalidArgumentException('WebSocket max pending connections must be positive.');
        }

        if ($this->heartbeatIntervalMs < 0) {
            throw new \InvalidArgumentException('WebSocket heartbeat interval must be zero or positive.');
        }

        if ($this->pongTimeoutMs < 1) {
            throw new \InvalidArgumentException('WebSocket pong timeout must be positive.');
        }

        if ($this->idleTimeoutMs < 0) {
            throw new \InvalidArgumentException('WebSocket idle timeout must be zero or positive.');
        }

        if ($this->shutdownDrainTimeoutMs < 0) {
            throw new \InvalidArgumentException('WebSocket shutdown drain timeout must be zero or positive.');
        }

        if ($this->maxConnections < 1) {
            throw new \InvalidArgumentException('WebSocket max connections must be positive.');
        }

        if ($this->selectTimeoutUsec < 0) {
            throw new \InvalidArgumentException('WebSocket select timeout must be zero or positive.');
        }

        if ($this->closeHandshakeTimeoutMs < 1) {
            throw new \InvalidArgumentException('WebSocket close handshake timeout must be positive.');
        }

        if ($this->backlog < 1) {
            throw new \InvalidArgumentException('WebSocket backlog must be positive.');
        }
    }

    /**
     * Detach caller-owned references and keep the input order.
     * @param array<array-key, mixed> $origins
     * @return list<string>
     */
    private static function copyOrigins(array $origins): array
    {
        $result = [];
        foreach ($origins as $origin) {
            if (!is_string($origin) || $origin === '' || trim($origin) !== $origin) {
                throw new \InvalidArgumentException('WebSocket allowed origins must be non-empty strings without surrounding whitespace.');
            }
            $result[] = $origin;
        }
        return $result;
    }

    public static function fromConfig(Config $config): self
    {
        $defaults = new self();
        return new self(
            host: $config->string(ConfigKey::HOST, $defaults->host),
            port: $config->int(ConfigKey::PORT, $defaults->port),
            path: $config->string(ConfigKey::PATH, $defaults->path),
            allowedOrigins: self::normalizeOrigins($config->array(ConfigKey::ALLOWED_ORIGINS, $defaults->allowedOrigins)),
            maxFramePayloadSize: $config->int(ConfigKey::MAX_FRAME_PAYLOAD_SIZE, $defaults->maxFramePayloadSize),
            maxMessagePayloadSize: $config->int(ConfigKey::MAX_MESSAGE_PAYLOAD_SIZE, $defaults->maxMessagePayloadSize),
            maxOutgoingBufferSize: $config->int(ConfigKey::MAX_OUTGOING_BUFFER_SIZE, $defaults->maxOutgoingBufferSize),
            maxPendingHandshakeBytes: $config->int(ConfigKey::MAX_PENDING_HANDSHAKE_BYTES, $defaults->maxPendingHandshakeBytes),
            pendingHandshakeTimeoutMs: $config->int(ConfigKey::PENDING_HANDSHAKE_TIMEOUT_MS, $defaults->pendingHandshakeTimeoutMs),
            maxPendingConnections: $config->int(ConfigKey::MAX_PENDING_CONNECTIONS, $defaults->maxPendingConnections),
            heartbeatIntervalMs: $config->int(ConfigKey::HEARTBEAT_INTERVAL_MS, $defaults->heartbeatIntervalMs),
            pongTimeoutMs: $config->int(ConfigKey::PONG_TIMEOUT_MS, $defaults->pongTimeoutMs),
            idleTimeoutMs: $config->int(ConfigKey::IDLE_TIMEOUT_MS, $defaults->idleTimeoutMs),
            shutdownDrainTimeoutMs: $config->int(ConfigKey::SHUTDOWN_DRAIN_TIMEOUT_MS, $defaults->shutdownDrainTimeoutMs),
            maxConnections: $config->int(ConfigKey::MAX_CONNECTIONS, $defaults->maxConnections),
            selectTimeoutUsec: $config->int(ConfigKey::SELECT_TIMEOUT_USEC, $defaults->selectTimeoutUsec),
            backlog: $config->int(ConfigKey::BACKLOG, $defaults->backlog),
            closeHandshakeTimeoutMs: $config->int(ConfigKey::CLOSE_HANDSHAKE_TIMEOUT_MS, $defaults->closeHandshakeTimeoutMs),
            maxTotalOutgoingBufferSize: $config->int(ConfigKey::MAX_TOTAL_OUTGOING_BUFFER_SIZE, $defaults->maxTotalOutgoingBufferSize),
            maxTotalIncomingBufferSize: $config->int(ConfigKey::MAX_TOTAL_INCOMING_BUFFER_SIZE, $defaults->maxTotalIncomingBufferSize),
        );
    }

    /**
     * @param array<array-key, mixed> $origins
     * @return list<string>
     */
    private static function normalizeOrigins(array $origins): array
    {
        $normalized = [];

        foreach ($origins as $origin) {
            if (!is_string($origin) || trim($origin) === '') {
                throw new \InvalidArgumentException('WebSocket allowed origins must be non-empty strings.');
            }

            $normalized[] = trim($origin);
        }

        return array_values(array_unique($normalized));
    }
}
