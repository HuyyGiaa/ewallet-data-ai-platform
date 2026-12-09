"""Parse a Feast Redis connection string with an explicit database (Fraud Feast Online tools).

Accepts ``host:port[,password=...][,ssl=true],db=N`` and ``redis[s]://[:password@]host:port/N``.
Without an explicit database Redis would silently use production DB 0, so it is mandatory.
"""

from __future__ import annotations

from dataclasses import dataclass
from urllib.parse import unquote, urlsplit


class RedisConnectionError(ValueError):
    """The connection string is malformed or does not select a database; never holds the password."""


@dataclass(frozen=True)
class RedisEndpoint:
    host: str
    port: int
    database: int
    password: str | None = None
    ssl: bool = False

    def __repr__(self) -> str:  # never show the password
        return f"RedisEndpoint(host={self.host!r}, port={self.port}, database={self.database}, ssl={self.ssl})"


def parse_connection(connection_string: str) -> RedisEndpoint:
    value = (connection_string or "").strip()
    if not value:
        raise RedisConnectionError("the Redis connection string is empty")
    if value.startswith(("redis://", "rediss://")):
        parsed = urlsplit(value)
        path = parsed.path.strip("/")
        if not parsed.hostname or not parsed.port:
            raise RedisConnectionError("the Redis URL must name host and port")
        if not path.isdigit():
            raise RedisConnectionError("the Redis URL must select a database explicitly (redis://host:port/N)")
        password = unquote(parsed.password) if parsed.password else None
        return RedisEndpoint(parsed.hostname, parsed.port, int(path), password, parsed.scheme == "rediss")
    first, *segments = value.split(",")
    host, separator, port = first.rpartition(":")
    if not separator or not host or not port.isdigit():
        raise RedisConnectionError("the Redis connection must start with host:port")
    options: dict[str, str] = {}
    for segment in segments:
        key, equals, option = segment.partition("=")
        if not equals:
            raise RedisConnectionError("every Redis connection option must be key=value")
        options[key.strip()] = option
    if "db" not in options or not options["db"].strip().isdigit():
        raise RedisConnectionError("the Redis connection must select a database explicitly (,db=N)")
    return RedisEndpoint(host, int(port), int(options["db"]), options.get("password") or None,
                         options.get("ssl", "").lower() == "true")
