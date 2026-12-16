"""Render terminates TLS, so the API must trust its private proxy hops only."""

from __future__ import annotations

import asyncio
import re
from pathlib import Path
from typing import Any

from uvicorn.middleware.proxy_headers import ProxyHeadersMiddleware

RENDER_BLUEPRINT = Path(__file__).resolve().parents[2] / "render.yaml"


def _render_forwarded_allow_ips() -> str | None:
    text = RENDER_BLUEPRINT.read_text(encoding="utf-8")
    match = re.search(
        r"-\s*key:\s*FORWARDED_ALLOW_IPS\s*\n\s*value:\s*[\"']?([^\"'\n]+)[\"']?", text
    )
    return None if match is None else match.group(1).strip()


def _proxied_request(
    trusted_hosts: str, *, peer: str, forwarded_for: str, forwarded_proto: str
) -> dict[str, Any]:
    seen: dict[str, Any] = {}

    async def app(scope: Any, receive: Any, send: Any) -> None:
        seen["scheme"] = scope["scheme"]
        seen["client"] = scope["client"][0]

    middleware = ProxyHeadersMiddleware(app, trusted_hosts=trusted_hosts)
    scope = {
        "type": "http",
        "scheme": "http",
        "client": (peer, 40000),
        "headers": [
            (b"x-forwarded-for", forwarded_for.encode("latin1")),
            (b"x-forwarded-proto", forwarded_proto.encode("latin1")),
        ],
    }
    asyncio.run(middleware(scope, None, None))  # type: ignore[arg-type]
    return seen


def test_render_blueprint_trusts_private_proxy_hops_without_a_wildcard() -> None:
    value = _render_forwarded_allow_ips()

    assert value is not None, "render.yaml must set FORWARDED_ALLOW_IPS"
    entries = {entry.strip() for entry in value.split(",")}
    # A wildcard makes uvicorn take the leftmost, client-written X-Forwarded-For
    # entry, which lets any caller pick its own OAuth rate-limit bucket.
    assert "*" not in entries
    assert {"10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16"} <= entries


def test_render_proxy_scheme_and_client_address_are_recovered() -> None:
    value = _render_forwarded_allow_ips()
    assert value is not None

    seen = _proxied_request(
        value,
        peer="10.204.7.12",
        forwarded_for="203.0.113.7",
        forwarded_proto="https",
    )

    # check_origin compares scheme://host with the https public origin.
    assert seen == {"scheme": "https", "client": "203.0.113.7"}


def test_client_written_forwarded_entries_cannot_choose_the_rate_limit_key() -> None:
    value = _render_forwarded_allow_ips()
    assert value is not None

    for forged in ("10.9.9.9", "198.51.100.1", "127.0.0.1"):
        seen = _proxied_request(
            value,
            peer="10.204.7.12",
            forwarded_for=f"{forged}, 203.0.113.7",
            forwarded_proto="https",
        )
        assert seen["client"] == "203.0.113.7"


def test_default_loopback_trust_ignores_a_private_proxy() -> None:
    # Documents the failure the blueprint setting prevents: without it the
    # app sees plain http from the proxy and rejects every auth request.
    seen = _proxied_request(
        "127.0.0.1,::1",
        peer="10.204.7.12",
        forwarded_for="203.0.113.7",
        forwarded_proto="https",
    )

    assert seen == {"scheme": "http", "client": "10.204.7.12"}
