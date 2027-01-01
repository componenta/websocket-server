<?php

declare(strict_types=1);

namespace Componenta\WebSocket\Protocol\Handshake;

/** @internal Check offers even when no extension or subprotocol will be selected. */
final class HandshakeOfferValidator
{
    private const string TOKEN_CHAR = '[!#$%&\'*+.^_\x60|~0-9A-Za-z-]';
    private const string TOKEN = self::TOKEN_CHAR . '++';
    private const string PROTOCOL = self::TOKEN . '(?:/' . self::TOKEN . ')?';

    /** @param array<string, string> $headers */
    public static function error(array $headers): ?string
    {
        if ((isset($headers['sec-websocket-protocol']) && !self::validProtocols($headers['sec-websocket-protocol']))
            || (isset($headers['sec-websocket-extensions']) && !self::validExtensions($headers['sec-websocket-extensions']))
        ) {
            return 'Bad Request';
        }

        return self::listError($headers['upgrade'] ?? '', self::PROTOCOL, 'websocket', 'Missing WebSocket upgrade header')
            ?? self::listError($headers['connection'] ?? '', self::TOKEN, 'upgrade', 'Missing connection upgrade token');
    }

    /** Validate all nonempty members, including those after the required token. */
    private static function listError(string $value, string $member, string $required, string $missing): ?string
    {
        if (strcasecmp($value, $required) === 0) {
            return null;
        }

        $pattern = '@\A' . $member . '\z@';
        $found = false;
        foreach (explode(',', $value) as $part) {
            $part = trim($part, " \t");
            if ($part === '') {
                continue;
            }
            if (strcasecmp($part, $required) === 0) {
                $found = true;
            } elseif (preg_match($pattern, $part) !== 1) {
                return 'Bad Request';
            }
        }
        return $found ? null : $missing;
    }

    private static function validProtocols(string $value): bool
    {
        $seen = [];
        foreach (explode(',', $value) as $part) {
            $part = trim($part, " \t");
            if ($part === '') {
                continue;
            }
            if (isset($seen[$part]) || preg_match('/\A' . self::TOKEN . '\z/', $part) !== 1) {
                return false;
            }
            $seen[$part] = true;
        }
        return $seen !== [];
    }

    private static function validExtensions(string $value): bool
    {
        $token = self::TOKEN_CHAR;
        // A quoted extension value must still be a token after unescaping.
        // Neither comma nor semicolon can be part of a valid quoted value.
        $quoted = '"(?:\\\\?' . $token . ')++"';
        $parameter = '/\A' . $token . '++(?:[ \t]*=[ \t]*(?:' . $token . '++|' . $quoted . '))?\z/';
        $present = false;
        foreach (explode(',', $value) as $extension) {
            if (trim($extension, " \t") === '') {
                continue;
            }
            $present = true;
            $parts = explode(';', $extension);
            if (preg_match('/\A' . $token . '++\z/', trim(array_shift($parts), " \t")) !== 1) {
                return false;
            }
            foreach ($parts as $part) {
                if (preg_match($parameter, trim($part, " \t")) !== 1) {
                    return false;
                }
            }
        }
        return $present;
    }
}
