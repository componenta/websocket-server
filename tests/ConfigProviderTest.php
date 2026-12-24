<?php

declare(strict_types=1);

use Componenta\Config\Config;
use Componenta\Config\ConfigKey;
use Componenta\Config\ContainerValue;
use Componenta\Config\Environment;
use Componenta\Config\Exception\InvalidContainerValueException;
use Componenta\WebSocket\Application\ConnectionRegistryInterface;
use Componenta\WebSocket\Application\Error\WebSocketErrorContextFactory;
use Componenta\WebSocket\Application\Error\WebSocketErrorContextFactoryInterface;
use Componenta\WebSocket\Application\InMemoryConnectionRegistry;
use Componenta\WebSocket\Application\MessageRouterInterface;
use Componenta\WebSocket\Application\NullMessageRouter;
use Componenta\WebSocket\Application\WebSocketApplicationInterface;
use Componenta\WebSocket\ConfigProvider as WebSocketConfigProvider;
use Componenta\WebSocket\Config\ConfigKey as WebSocketConfigKey;
use Componenta\WebSocket\Config\WebSocketOptions;
use Componenta\WebSocket\Config\WebSocketOptionsInterface;
use Componenta\WebSocket\Loop\EventLoopInterface;
use Componenta\WebSocket\Loop\SelectEventLoop;
use Componenta\WebSocket\Protocol\Handshake\Handshake;
use Componenta\WebSocket\Transport\Server;
use Componenta\WebSocket\Transport\WebSocketServerInterface;
use Psr\Container\ContainerInterface;

describe('WebSocket config provider', function () {
    it('exposes one constant for each WebSocket setting', function () {
        $keys = (new ReflectionClass(WebSocketConfigKey::class))->getConstants();
        expect(WebSocketConfigKey::APPLICATION)->toBe('componenta.websocket.application')
            ->and(array_unique($keys))->toBe($keys);
    });

    it('does not declare a dependency on the app integration package', function () {
        $manifest = json_decode(
            file_get_contents(dirname(__DIR__) . '/composer.json'),
            true,
            flags: JSON_THROW_ON_ERROR,
        );

        expect($manifest['require'])->not->toHaveKey('componenta/app')
            ->and($manifest['require'])->not->toHaveKey('componenta/websocket-app');
    });

    it('builds options from the supplied config without a separate config service', function (): void {
        $services = $this->createMock(ContainerInterface::class);
        $services->expects($this->never())->method('get');
        $container = new ContainerValue($services, new Config([WebSocketConfigKey::PORT => 9123], new Environment([])));
        $factories = (new WebSocketConfigProvider())()[ConfigKey::DEPENDENCIES][ConfigKey::FACTORIES];

        expect($factories[WebSocketOptions::class]($container)->port)->toBe(9123);
    });

    it('rejects invalid options at the handshake factory boundary', function (): void {
        $services = $this->createStub(ContainerInterface::class);
        $services->method('get')->willReturn(new stdClass());
        $container = new ContainerValue($services, new Config([], new Environment([])));
        $factories = (new WebSocketConfigProvider())()[ConfigKey::DEPENDENCIES][ConfigKey::FACTORIES];

        expect(fn () => $factories[Handshake::class]($container))
            ->toThrow(InvalidContainerValueException::class, WebSocketOptionsInterface::class);
    });

    it('registers WebSocket contracts in the WebSocket provider', function () {
        $config = (new WebSocketConfigProvider())();
        $dependencies = $config[ConfigKey::DEPENDENCIES];

        expect($dependencies[ConfigKey::ALIASES][WebSocketServerInterface::class])->toBe(Server::class)
            ->and($dependencies[ConfigKey::ALIASES][WebSocketOptionsInterface::class])->toBe(WebSocketOptions::class)
            ->and($dependencies[ConfigKey::ALIASES][EventLoopInterface::class])->toBe(SelectEventLoop::class)
            ->and($dependencies[ConfigKey::ALIASES][ConnectionRegistryInterface::class])
            ->toBe(InMemoryConnectionRegistry::class)
            ->and($dependencies[ConfigKey::ALIASES][MessageRouterInterface::class])->toBe(NullMessageRouter::class)
            ->and($dependencies[ConfigKey::ALIASES][WebSocketErrorContextFactoryInterface::class])
            ->toBe(WebSocketErrorContextFactory::class)
            ->and($dependencies[ConfigKey::FACTORIES])->toHaveKey(WebSocketApplicationInterface::class);
    });
});
