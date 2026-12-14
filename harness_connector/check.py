"""``harness-connector check``: did the last wrap run, what waits for the next one, and what the last wrap dropped.

Read only: it opens state.json, worklog.jsonl, rolling.md, rolling.prev.md and history/ for reading, writes nothing and takes no lock,
so it runs beside a serving process. It never opens the signing key or a token file. No model is called: "dropped" is a word
match, so a reworded line shows up too.
"""
from __future__ import annotations

import os
import re
import time
from datetime import datetime
from pathlib import Path

from .store import EMPTY_ROLLING, STOPPED_UNDO_STEPS, Store

CHECK_READ_BYTES = 1 << 20      # rolling.md and rolling.prev.md are read up to this much
_WORD = re.compile(r"\w+")

DROP_RULE = ("A line counts as kept when one line of rolling.md holds all of its words (letters and digits, case ignored). "
             "A line the wrap reworded shows up here too, so this is a list to read, not a verdict.")


def _words(line: str) -> set[str]:
    return set(_WORD.findall(line.casefold()))


def dropped_lines(prev: str, current: str) -> list[str]:
    """The lines of ``prev`` (stripped, each once, in order) whose words are not all found in a single line of ``current``.
    Lines with no words (blank lines, rules like ``---``) are skipped. CRLF and LF read the same."""
    kept = [_words(line) for line in current.splitlines()]
    out: list[str] = []
    for line in prev.splitlines():
        words = _words(line)
        text = line.strip()
        if words and text not in out and not any(words <= k for k in kept):
            out.append(text)
    return out


def _read(path: Path) -> tuple[str | None, bool]:
    """(the file's first CHECK_READ_BYTES as text, or None if it is missing; whether the file was longer and so cut).
    Raises OSError if it cannot be read."""
    try:
        with open(path, "rb") as fh:
            raw = fh.read(CHECK_READ_BYTES + 1)
    except FileNotFoundError:
        return None, False
    return raw[:CHECK_READ_BYTES].decode("utf-8", errors="replace"), len(raw) > CHECK_READ_BYTES


def _age_hours(at: object, now: float) -> float | None:
    if not isinstance(at, str):
        return None
    try:
        return (now - datetime.strptime(at, "%Y-%m-%dT%H:%M:%S%z").timestamp()) / 3600
    except ValueError:
        return None


def _when(at: object, now: float) -> str:
    age = _age_hours(at, now)
    return f"{at} ({age:.1f} hours ago)" if age is not None else f"{at!s} (time not readable)"


def report(data: Path, max_age_hours: float, now: float | None = None) -> tuple[int, str]:
    """(exit code, plain text): 0 fine, 1 the oldest waiting log entry is older than ``max_age_hours``, 2 unreadable data
    (not a data directory, a damaged or unreadable file, an undo that stopped part-way, rolling.md or rolling.prev.md missing after a wrap, or a waiting entry whose time
    cannot be read when no readable one is already late). state.json is read once; every line uses that one marker."""
    now = time.time() if now is None else now
    out = [f"harness-connector check: {data}"]

    def cannot(reason: str) -> tuple[int, str]:
        return 2, "\n".join(out + [f"CANNOT READ: {reason}", "result: exit 2"]) + "\n"

    if not os.path.isdir(data):      # Path.is_dir raises when a parent directory cannot be searched
        return cannot(f"{data} is not a directory, or cannot be reached.")
    store = Store(data)
    try:            # a directory that can be listed but not searched raises here, before the reads below
        known = any(p.exists() for p in (store.profile_path, store.rolling_path, store.state_path, store.worklog_path))
    except OSError as e:
        return cannot(f"{data} cannot be searched ({e.strerror or type(e).__name__}).")
    if not known:
        return cannot(f"{data} is not a harness-connector data directory (it holds no profile.md, rolling.md, state.json "
                      "or worklog.jsonl); pass the directory `serve --data` uses, or run `harness-connector init` there.")
    try:
        try:
            st = store.state()
        except ValueError as e:      # bad JSON, bad UTF-8, or a marker or revision that is not a whole number
            raise ValueError(f"state.json is damaged ({e})") from None
        state_missing = not store.state_path.exists()
        waiting = [r for r in store.worklog() if r["seq"] > st["last_wrap_seq"]]
        current, current_cut = _read(store.rolling_path)
        prev, prev_cut = _read(store.prev_path)
        stopped = store.stopped_undo(st)
        if stopped and _read(stopped.path)[0] == current:      # it stopped after rolling.md was written: nothing is owed
            stopped = None
    except (OSError, ValueError) as e:
        if isinstance(e, OSError):
            name = Path(e.filename).name + ": " if e.filename else ""
            reason = name + (e.strerror or type(e).__name__)
        else:
            reason = str(e)
        return cannot(reason)
    if current is None and not state_missing:
        return cannot("rolling.md is missing, though state.json records a wrap: the memory file was moved or deleted "
                      "(history/ and rolling.prev.md may hold a copy).")
    if prev is None and not state_missing:
        return cannot("rolling.prev.md is missing, though state.json records a wrap: the backup of the version the last "
                      "wrap replaced was moved or deleted (history/ may hold a copy).")

    if stopped:
        return cannot(f"an undo stopped before it put back history/{stopped.path.name}, so rolling.md may still hold the memory it "
                      f"was taking out. {STOPPED_UNDO_STEPS}.")

    if state_missing:
        out.append("last wrap: none has run yet (no state.json)")
    elif "at" in st:
        out.append(f"last wrap: {_when(st['at'], now)}, through log entry {st['last_wrap_seq']}")
    elif "undone_at" in st:
        out.append(f"last wrap: not dated (an undo put back an earlier version, and the wrap that wrote it is not in "
                   f"history/, or there was none), through log entry {st['last_wrap_seq']}")
    else:
        out.append(f"last wrap: time not recorded (state.json was written by an older version), through log entry "
                   f"{st['last_wrap_seq']}")
    if "undone_at" in st:
        out.append(f"last undo: {_when(st['undone_at'], now)}")

    late, undated = False, []
    if not waiting:
        out.append("waiting: no log entries since the last wrap")
    else:
        aged = [(age, r) for r in waiting if (age := _age_hours(r.get("at"), now)) is not None]
        undated = [r["seq"] for r in waiting if _age_hours(r.get("at"), now) is None]
        line = f"waiting: {len(waiting)} log entr{'y' if len(waiting) == 1 else 'ies'} since the last wrap"
        if aged:
            age, oldest = max(aged, key=lambda a: a[0])
            late = age > max_age_hours
            line += f"; the oldest readable (entry {oldest['seq']}) was logged {_when(oldest.get('at'), now)}"
        out.append(line)
        if undated:
            out.append(f"  {len(undated)} of them ha{'s' if len(undated) == 1 else 've'} no readable time (entr"
                       f"{'y' if len(undated) == 1 else 'ies'} {', '.join(map(str, undated))})")

    if prev is None:
        out.append("dropped: nothing to compare (no rolling.prev.md: no wrap has replaced a memory yet)")
    elif prev == EMPTY_ROLLING:
        out.append("dropped: nothing (the previous version was the empty placeholder)")
    else:
        gone = dropped_lines(prev, current or "")
        if gone:
            out.append(f"dropped: {len(gone)} line{'' if len(gone) == 1 else 's'} of rolling.prev.md not found in rolling.md:")
            out.extend(f"  - {line}" for line in gone)
        else:
            out.append("dropped: none (every line of rolling.prev.md is found in rolling.md)")
        out.append(f"  ({DROP_RULE})")
        for name, cut in (("rolling.prev.md", prev_cut), ("rolling.md", current_cut)):
            if cut:
                out.append(f"  ({name} is longer than {CHECK_READ_BYTES} bytes: only its first {CHECK_READ_BYTES} were compared.)")
        if "undone_at" in st:
            out.append("  (An undo ran since: rolling.prev.md is what the last wrap replaced, not what the undo replaced.)")

    if late:
        out.append(f"result: LATE, the oldest waiting entry is older than {max_age_hours:g} hours (exit 1)")
        return 1, "\n".join(out) + "\n"
    if undated:
        out.append("result: UNKNOWN, a waiting entry's time cannot be read, so whether the backlog is late cannot be judged "
                   "(exit 2)")
        return 2, "\n".join(out) + "\n"
    out.append(f"result: OK (exit 0; the limit is {max_age_hours:g} hours)")
    return 0, "\n".join(out) + "\n"
