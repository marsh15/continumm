"""Round-trip the exported patch through Git."""

from __future__ import annotations

import subprocess
from pathlib import Path

from continuum_api.artifacts.archives import ArchiveFile, create_archive, verify_archive
from continuum_api.artifacts.patches import render_download_patch


def test_download_patch_applies_with_missing_final_newline_and_added_deleted_files(
    tmp_path: Path,
) -> None:
    before = (
        ArchiveFile("hello world.txt", b"before"),
        ArchiveFile("deleted.txt", b"delete\n"),
    )
    after = (
        ArchiveFile("hello world.txt", b"after\n"),
        ArchiveFile("new.txt", b"new"),
    )
    for item in before:
        (tmp_path / item.path).write_bytes(item.content)

    def verified(files: tuple[ArchiveFile, ...]):
        archive = create_archive(files)
        return verify_archive(
            archive.archive,
            expected_archive_sha256=archive.archive_sha256,
            expected_tree_sha256=archive.manifest.tree_sha256,
        )

    patch = render_download_patch(
        verified(before), verified(after), ("deleted.txt", "hello world.txt", "new.txt")
    )
    subprocess.run(["git", "apply", "-"], cwd=tmp_path, input=patch, check=True)
    assert {path.name: path.read_bytes() for path in tmp_path.iterdir()} == {
        item.path: item.content for item in after
    }
