"""Exports download several artifacts through one pooled storage client."""

from __future__ import annotations

import asyncio
import threading
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

import pytest

from continuum_api.artifacts.archives import ArchiveFile, create_archive
from continuum_api.connectivity.storage import SupabaseStorage
from continuum_api.portable_exports import PortableExportError, _download_objects

_BUNDLES = {
    f"owner/artifact-{index}": create_archive((ArchiveFile("a.py", b"x" * index),))
    for index in range(1, 4)
}


def _rows() -> list[dict[str, Any]]:
    return [
        {
            "object_key": key,
            "archive_sha256": bundle.archive_sha256,
            "tree_sha256": bundle.manifest.tree_sha256,
        }
        for key, bundle in _BUNDLES.items()
    ]


@pytest.fixture
def keep_alive_origin() -> Iterator[tuple[str, set[Any]]]:
    connections: set[Any] = set()

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def do_GET(self) -> None:
            connections.add(self.client_address)
            key = "/".join(self.path.split("/")[-2:])
            content = _BUNDLES[key].archive
            self.send_response(200)
            self.send_header("Content-Length", str(len(content)))
            self.end_headers()
            self.wfile.write(content)

        def log_message(self, *_args: Any) -> None:
            return None

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    server.daemon_threads = True
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}", connections
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def test_every_artifact_downloads_over_one_reused_connection(
    keep_alive_origin: tuple[str, set[Any]],
) -> None:
    origin, connections = keep_alive_origin
    storage = SupabaseStorage(
        "https://example.supabase.co", "sb_secret_test", "artifacts", fixture_byte_limit=1024 * 1024
    )
    storage._base_url = origin

    with asyncio.Runner() as runner:
        objects = _download_objects(storage, _rows(), runner)
        runner.run(storage.aclose())

    assert objects == {
        f"objects/{bundle.archive_sha256}.tar.gz": bundle.archive for bundle in _BUNDLES.values()
    }
    # Reuse is what broke when each download had its own event loop.
    assert len(connections) == 1


def test_artifact_that_does_not_match_its_record_is_rejected() -> None:
    class WrongReader:
        async def download(self, object_key: str) -> bytes:
            del object_key
            return next(iter(_BUNDLES.values())).archive

    with asyncio.Runner() as runner:
        with pytest.raises(PortableExportError, match="export_artifact_verification_failed"):
            _download_objects(WrongReader(), _rows(), runner)
