<?php

declare(strict_types=1);

namespace Componenta\WebSocket;

use Componenta\Clock\MonotonicClock;
use Componenta\Clock\MonotonicClockInterface;
use Componenta\Config\ConfigProvider as BaseConfigProvider;
use Componenta\Config\ContainerValue;
use Componenta\WebSocket\Application\ConnectionRegistryInterface;
use Componenta\WebSocket\Application\Error\WebSocketErrorContextFactory;
use Componenta\WebSocket\Application\Error\WebSocketErrorContextFactoryInterface;
use Componenta\WebSocket\Application\InMemoryConnectionRegistry;
use Componenta\WebSocket\Application\MessageRouterInterface;
use Componenta\WebSocket\Application\NullMessageRouter;
use Componenta\WebSocket\Application\SafeWebSocketApplicationInvoker;
use Componenta\WebSocket\Application\WebSocketApplicationFactory;
use Componenta\WebSocket\Application\WebSocketApplicationFactoryInterface;
use Componenta\WebSocket\Application\WebSocketApplicationInterface;
use Componenta\WebSocket\Application\WebSocketApplicationInvokerInterface;
use Componenta\WebSocket\Application\WebSocketApplicationResolver;
use Componenta\WebSocket\Application\WebSocketApplicationResolverInterface;
use Componenta\WebSocket\Config\WebSocketOptions;
use Componenta\WebSocket\Config\WebSocketOptionsInterface;
use Componenta\WebSocket\Connection\ConnectionFactory;
use Componenta\WebSocket\Connection\ConnectionFactoryInterface;
use Componenta\WebSocket\Connection\PendingConnectionFactory;
use Componenta\WebSocket\Connection\PendingConnectionFactoryInterface;
use Componenta\WebSocket\Loop\EventLoopInterface;
use Componenta\WebSocket\Loop\RevoltEventLoop;
use Componenta\WebSocket\Loop\SelectEventLoop;
use Componenta\WebSocket\Protocol\FrameCodec;
use Componenta\WebSocket\Protocol\FrameCodecInterface;
use Componenta\WebSocket\Protocol\Handshake\Handshake;
use Componenta\WebSocket\Protocol\Handshake\HandshakeInterface;
use Componenta\WebSocket\Protocol\MessageAssemblerFactory;
use Componenta\WebSocket\Protocol\MessageAssemblerFactoryInterface;
use Componenta\WebSocket\Socket\SocketListenerFactoryInterface;
use Componenta\WebSocket\Socket\SocketSelectorInterface;
use Componenta\WebSocket\Socket\StreamSocketListenerFactory;
use Componenta\WebSocket\Socket\StreamSocketSelector;
use Componenta\WebSocket\Transport\Server;
use Componenta\WebSocket\Transport\WebSocketServerInterface;

class ConfigProvider extends BaseConfigProvider
{
    protected function getFactories(): array
    {
        return [
            WebSocketOptions::class => static fn(ContainerValue $container): WebSocketOptions
                => WebSocketOptions::fromConfig($container->config),
            Handshake::class => static fn(ContainerValue $container): Handshake
                => new Handshake($container->service(WebSocketOptionsInterface::class)),
            ConnectionFactory::class => static fn(ContainerValue $container): ConnectionFactory
                => new ConnectionFactory(
                    $container->service(FrameCodecInterface::class),
                    $container->service(WebSocketOptionsInterface::class),
                    $container->service(MessageAssemblerFactoryInterface::class),
                ),
            PendingConnectionFactory::class => static fn(ContainerValue $container): PendingConnectionFactory
                => new PendingConnectionFactory(
                    $container->service(MonotonicClockInterface::class),
                ),
            SelectEventLoop::class => static fn(ContainerValue $container): SelectEventLoop
                => new SelectEventLoop(
                    $container->service(SocketSelectorInterface::class),
                    $container->service(MonotonicClockInterface::class),
                    $container->service(WebSocketOptionsInterface::class)->selectTimeoutUsec,
                ),
            RevoltEventLoop::class => static fn(ContainerValue $container): RevoltEventLoop
                => new RevoltEventLoop($container->service(MonotonicClockInterface::class)),
            Server::class => static fn(ContainerValue $container): Server
                => new Server(
                    $container->service(WebSocketOptionsInterface::class),
                    $container->service(SocketListenerFactoryInterface::class),
                    $container->service(EventLoopInterface::class),
                    $container->service(HandshakeInterface::class),
                    $container->service(ConnectionFactoryInterface::class),
                    $container->service(PendingConnectionFactoryInterface::class),
                    $container->service(WebSocketApplicationInvokerInterface::class),
                    $container->service(WebSocketErrorContextFactoryInterface::class),
                    $container->service(MonotonicClockInterface::class),
                ),
            WebSocketApplicationFactory::class => static fn(ContainerValue $container): WebSocketApplicationFactory
                => new WebSocketApplicationFactory(
                    $container->service(ConnectionRegistryInterface::class),
                ),
            WebSocketApplicationResolver::class => static fn(ContainerValue $container): WebSocketApplicationResolver
                => new WebSocketApplicationResolver(
                    $container->container,
                    $container->service(WebSocketApplicationFactoryInterface::class),
                ),
            WebSocketApplicationInterface::class => static fn(ContainerValue $container): WebSocketApplicationInterface
                => $container
                    ->service(WebSocketApplicationFactoryInterface::class)
                    ->fromRouter($container->service(MessageRouterInterface::class)),
        ];
    }

    protected function getAliases(): array
    {
        return [
            ConnectionFactoryInterface::class => ConnectionFactory::class,
            ConnectionRegistryInterface::class => InMemoryConnectionRegistry::class,
            EventLoopInterface::class => SelectEventLoop::class,
            MonotonicClockInterface::class => MonotonicClock::class,
            FrameCodecInterface::class => FrameCodec::class,
            HandshakeInterface::class => Handshake::class,
            MessageAssemblerFactoryInterface::class => MessageAssemblerFactory::class,
            MessageRouterInterface::class => NullMessageRouter::class,
            PendingConnectionFactoryInterface::class => PendingConnectionFactory::class,
            SocketListenerFactoryInterface::class => StreamSocketListenerFactory::class,
            SocketSelectorInterface::class => StreamSocketSelector::class,
            WebSocketApplicationFactoryInterface::class => WebSocketApplicationFactory::class,
            WebSocketApplicationInvokerInterface::class => SafeWebSocketApplicationInvoker::class,
            WebSocketApplicationResolverInterface::class => WebSocketApplicationResolver::class,
            WebSocketErrorContextFactoryInterface::class => WebSocketErrorContextFactory::class,
            WebSocketOptionsInterface::class => WebSocketOptions::class,
            WebSocketServerInterface::class => Server::class,
        ];
    }
}
