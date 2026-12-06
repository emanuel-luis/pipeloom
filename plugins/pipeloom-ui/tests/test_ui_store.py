from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from pipeloom_ui.store import Store

RUN = "20261206T000000Z-abc123"


def _append(path: Path, rows: list[tuple[str, int]]) -> None:
    with path.open("a", encoding="utf-8") as f:
        for ts, seq in rows:
            f.write(json.dumps({"ts": ts, "seq": seq, "type": f"{path.stem}-{seq}"}) + "\n")


def _tail(store: Store, cursor: str | None) -> tuple[list[Any], str]:
    page = store.events(RUN, cursor)
    assert page is not None
    return [e["type"] for e in page["events"]], page["next"]


def test_event_tail_keeps_one_cursor_per_file(tmp_path: Path) -> None:
    events = tmp_path / "runs" / RUN / "events"
    events.mkdir(parents=True)
    (tmp_path / "runs" / RUN / "manifest.json").write_text("{}")
    a, b = events / "aaa.jsonl", events / "bbb.jsonl"
    store = Store(tmp_path)
    _append(a, [("2026-12-06T00:00:01Z", 1)])
    _append(b, [("2026-12-06T00:00:02Z", 1)])
    seen, cursor = _tail(store, None)
    assert seen == ["aaa-1", "bbb-1"]
    # the earlier-sorting file grows, and the other one too: nothing is skipped or repeated
    _append(a, [("2026-12-06T00:00:03Z", 2), ("2026-12-06T00:00:05Z", 3)])
    _append(b, [("2026-12-06T00:00:04Z", 2)])
    seen, cursor = _tail(store, cursor)
    assert seen == ["aaa-2", "bbb-2", "aaa-3"]
    assert _tail(store, cursor)[0] == []
    # a half-written last line waits for its newline
    with b.open("a", encoding="utf-8") as f:
        f.write('{"ts": "2026-12-06T00:00:06Z", "seq": 3, "type": "bbb-3"}')
    assert _tail(store, cursor)[0] == []
    with b.open("a", encoding="utf-8") as f:
        f.write("\n")
    assert _tail(store, cursor)[0] == ["bbb-3"]


def test_bad_cursor_starts_over(tmp_path: Path) -> None:
    events = tmp_path / "runs" / RUN / "events"
    events.mkdir(parents=True)
    (tmp_path / "runs" / RUN / "manifest.json").write_text("{}")
    _append(events / "x.jsonl", [("2026-12-06T00:00:01Z", 1)])
    assert _tail(Store(tmp_path), "not-a-cursor!")[0] == ["x-1"]
