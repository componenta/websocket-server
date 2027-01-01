<?php

declare(strict_types=1);

namespace Componenta\WebSocket\Protocol\Handshake;

/** @internal Check offers even when no extension or subprotocol will be selected. */
final class HandshakeOfferValidator
{
    private const string TOKEN_CHAR = '[!#$%&\'*+.^_\x60|~0-9A-Za-z-]';

    public static function isValid(?string $protocols, ?string $extensions): bool
    {
        return ($protocols === null || self::validProtocols($protocols))
            && ($extensions === null || self::validExtensions($extensions));
    }

    private static function validProtocols(string $value): bool
    {
        $seen = [];
        foreach (explode(',', $value) as $part) {
            $part = trim($part, " \t");
            if ($part === '') {
                continue;
            }
            if (isset($seen[$part]) || preg_match('/\A' . self::TOKEN_CHAR . '++\z/', $part) !== 1) {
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
