<?php

declare(strict_types=1);

namespace Componenta\WebSocket\Protocol;

/** @internal RFC 3986 §§3.3–3.4. Compare paths exactly as sent, without decoding escapes. */
final class ResourceName
{
    private const string PCHAR = 'a-zA-Z0-9._~!$&\'()*+,;=:@%';
    private const string BAD_ESCAPE = '%(?![0-9A-Fa-f]{2})';

    public static function isValid(string $path, ?string $query = null): bool
    {
        return str_starts_with($path, '/')
            && preg_match('#[^' . self::PCHAR . '/-]|' . self::BAD_ESCAPE . '#', $path) === 0
            && ($query === null || preg_match('#[^' . self::PCHAR . '/?-]|' . self::BAD_ESCAPE . '#', $query) === 0);
    }
}
