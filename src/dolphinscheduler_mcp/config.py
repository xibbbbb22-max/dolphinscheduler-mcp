"""Configuration, read from environment variables."""

from __future__ import annotations

import os
from dataclasses import dataclass, replace
from urllib.parse import urlsplit, urlunsplit

DEFAULT_API_URL = "http://localhost:12345/dolphinscheduler"

_TRUE = {"1", "true", "yes", "on", "y"}
_FALSE = {"0", "false", "no", "off", "n", ""}


def _bool(name: str, default: bool) -> bool:
    raw = os.environ.get(name)
    if raw is None:
        return default
    value = raw.strip().lower()
    if value in _TRUE:
        return True
    if value in _FALSE:
        return False
    raise ValueError(f"{name} must be a boolean (true/false), got {raw!r}")


def _str(name: str, default: str | None = None) -> str | None:
    raw = os.environ.get(name)
    if raw is None or raw.strip() == "":
        return default
    return raw.strip()


def normalize_api_url(url: str) -> str:
    """Strip trailing slashes and add the default `/dolphinscheduler` context path if none is given."""
    url = url.strip().rstrip("/")
    if "://" not in url:
        url = "http://" + url
    parts = urlsplit(url)
    if parts.path in ("", "/"):
        parts = parts._replace(path="/dolphinscheduler")
    return urlunsplit(parts).rstrip("/")


@dataclass(frozen=True)
class Settings:
    """Runtime settings for the MCP server."""

    api_url: str = DEFAULT_API_URL
    token: str | None = None
    username: str | None = None
    password: str | None = None
    read_only: bool = False
    timeout: float = 30.0
    verify_ssl: bool | str = True
    default_project: str | None = None
    default_tenant: str = "default"
    default_worker_group: str = "default"
    default_timezone: str | None = None

    @classmethod
    def from_env(cls) -> Settings:
        verify_raw = _str("DS_VERIFY_SSL", "true")
        verify: bool | str
        if verify_raw.lower() in _TRUE:
            verify = True
        elif verify_raw.lower() in _FALSE:
            verify = False
        else:
            # Treat anything else as a path to a CA bundle.
            verify = verify_raw

        timeout_raw = _str("DS_TIMEOUT", "30")
        try:
            timeout = float(timeout_raw)
        except ValueError as exc:
            raise ValueError(f"DS_TIMEOUT must be a number of seconds, got {timeout_raw!r}") from exc

        token = _str("DS_TOKEN")
        username = _str("DS_USERNAME")
        password = os.environ.get("DS_PASSWORD") or None
        if not token:
            # Fail at startup (not on the first tool call), e.g. when a password read from the
            # macOS Keychain came back empty.
            if bool(username) != bool(password):
                missing = "DS_PASSWORD is empty" if username else "DS_USERNAME is empty"
                raise ValueError(
                    f"DS_USERNAME and DS_PASSWORD must be set together ({missing}). If the password is "
                    "read from the macOS Keychain, check that `security find-generic-password -s <service> -w` "
                    "prints it."
                )
            if not username:
                raise ValueError(
                    "No credentials: set DS_TOKEN, or DS_USERNAME and DS_PASSWORD "
                    "(see README: macOS Keychain setup)."
                )

        return cls(
            api_url=normalize_api_url(_str("DS_API_URL", DEFAULT_API_URL)),
            token=token,
            username=username,
            password=password,
            read_only=_bool("DS_READ_ONLY", False),
            timeout=timeout,
            verify_ssl=verify,
            default_project=_str("DS_DEFAULT_PROJECT"),
            default_tenant=_str("DS_DEFAULT_TENANT", "default"),
            default_worker_group=_str("DS_DEFAULT_WORKER_GROUP", "default"),
            default_timezone=_str("DS_DEFAULT_TIMEZONE"),
        )

    def with_overrides(self, **changes) -> Settings:
        changes = {k: v for k, v in changes.items() if v is not None}
        return replace(self, **changes)

    def describe_auth(self) -> str:
        if self.token:
            return "access token (DS_TOKEN)"
        if self.username and self.password:
            return f"username/password login as {self.username!r}"
        return "none (set DS_TOKEN, or DS_USERNAME and DS_PASSWORD)"
