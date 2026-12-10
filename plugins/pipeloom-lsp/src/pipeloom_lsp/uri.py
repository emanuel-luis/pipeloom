"""File URIs and paths, with Windows drive letters on every platform.

VS Code sends `file:///c%3A/dir/file.py`; other clients send `file:///C:/dir/file.py`. Paths here are
strings with forward slashes (`C:/dir/file.py`, `/home/me/file.py`), so the same code runs and
tests the same on Windows, Linux and macOS.
"""

from __future__ import annotations

import re
from urllib.parse import quote, unquote, urlsplit

_DRIVE = re.compile(r"^/[A-Za-z]:")


def path_from_uri(uri: str) -> str:
    parts = urlsplit(uri)
    path = unquote(parts.path)
    if parts.netloc and parts.netloc != "localhost":
        return f"//{parts.netloc}{path}"  # UNC share
    return path[1:] if _DRIVE.match(path) else path


def uri_from_path(path: str) -> str:
    """The URI VS Code would send: lowercase drive letter and an encoded colon."""
    p = path.replace("\\", "/")
    if len(p) > 1 and p[1] == ":" and p[0].isalpha():
        p = f"/{p[0].lower()}{p[1:]}"
    elif p.startswith("//"):
        host, _, rest = p[2:].partition("/")
        return f"file://{host}/{quote(rest, safe='/')}"
    elif not p.startswith("/"):
        p = f"/{p}"
    return f"file://{quote(p, safe='/')}"
