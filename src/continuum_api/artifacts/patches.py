"""Render a bounded Git patch from the changed files of two verified archives."""

from __future__ import annotations

from collections.abc import Iterable
from difflib import diff_bytes, unified_diff

from continuum_api.artifacts.archives import ArchiveFile, VerifiedArchive
from continuum_api.tools.source_tools import MAX_DIFF_LINE_COUNT, MAX_PATCH_FILE_BYTES

MAX_DOWNLOAD_PATCH_BYTES = 24 * 1024 * 1024


class DownloadPatchError(ValueError):
    """The patch cannot be rendered within the download contract."""


def _path(prefix: str, path: str) -> bytes:
    raw = f"{prefix}/{path}".encode()
    escaped = bytearray(b'"')
    for char in raw:
        if char in (34, 92):
            escaped.extend(b"\\")
            escaped.append(char)
        elif not 32 <= char < 127:
            escaped.extend(f"\\{char:03o}".encode())
        else:
            escaped.append(char)
    escaped.extend(b'"')
    return bytes(escaped)


def _lines(content: bytes) -> list[bytes]:
    *complete, last = content.split(b"\n")
    lines = [line + b"\n" for line in complete]
    if last:
        lines.append(last)
    return lines


def _body(before: bytes, after: bytes, old_path: bytes, new_path: bytes) -> Iterable[bytes]:
    # For very line-heavy files, one replacement hunk avoids an expensive diff.
    if before.count(b"\n") + after.count(b"\n") + 2 > MAX_DIFF_LINE_COUNT:
        old_count = before.count(b"\n") + int(bool(before) and not before.endswith(b"\n"))
        new_count = after.count(b"\n") + int(bool(after) and not after.endswith(b"\n"))
        yield b"--- " + old_path + b"\n"
        yield b"+++ " + new_path + b"\n"
        old_range = f"{int(bool(old_count))},{old_count}"
        new_range = f"{int(bool(new_count))},{new_count}"
        yield f"@@ -{old_range} +{new_range} @@\n".encode()
        for prefix, content in ((b"-", before), (b"+", after)):
            yield from (prefix + line for line in _lines(content))
        return
    yield from diff_bytes(unified_diff, _lines(before), _lines(after), old_path, new_path)


def _file_patch(path: str, old: ArchiveFile | None, new: ArchiveFile | None) -> Iterable[bytes]:
    if old is None and new is None:
        raise DownloadPatchError("artifact_patch_mismatch")
    before = old.content if old is not None else b""
    after = new.content if new is not None else b""
    a, b = _path("a", path), _path("b", path)
    yield b"diff --git " + a + b" " + b + b"\n"
    if old is None and new is not None:
        yield f"new file mode 100{new.mode:03o}\n".encode()
    elif old is not None and new is None:
        yield f"deleted file mode 100{old.mode:03o}\n".encode()
    elif old is not None and new is not None and old.mode != new.mode:
        yield f"old mode 100{old.mode:03o}\nnew mode 100{new.mode:03o}\n".encode()
    if before == after:
        return
    if max(len(before), len(after)) > MAX_PATCH_FILE_BYTES or b"\x00" in before + after:
        raise DownloadPatchError("artifact_patch_unsupported")
    for line in _body(
        before,
        after,
        a if old is not None else b"/dev/null",
        b if new is not None else b"/dev/null",
    ):
        yield line if line.endswith(b"\n") else line + b"\n\\ No newline at end of file\n"


def render_download_patch(
    baseline: VerifiedArchive, candidate: VerifiedArchive, changed_paths: Iterable[str]
) -> bytes:
    """Create a git-apply-compatible patch for the manifest's approved paths."""
    old = {file.path: file for file in baseline.files}
    new = {file.path: file for file in candidate.files}
    output = bytearray()
    for path in changed_paths:
        for chunk in _file_patch(path, old.get(path), new.get(path)):
            if len(output) + len(chunk) > MAX_DOWNLOAD_PATCH_BYTES:
                raise DownloadPatchError("artifact_patch_limit")
            output.extend(chunk)
    return bytes(output)
