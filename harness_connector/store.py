"""The data directory: plain files the operator can read, back up and edit with any tool.

    profile.md        who the user is and how to work with them (the operator writes it; ``init`` seeds an example)
    rolling.md        the rolling memory, rewritten at each wrap (rolling.prev.md keeps the version before)
    worklog.jsonl     what the chats logged, one JSON line each, with an ever-increasing seq
    state.json        {"last_wrap_seq": n, "at": time, "rev": r}: the log entries up to n are folded into rolling.md; "at" is
                      when the last wrap ran (an undo sets "undone_at" and gives "at" the time of the wrap whose version it put
                      back); "rev" goes up by one at every commit and every undo (see ``Store.state``)
    history/          the last HISTORY_KEEP versions of rolling.md that a wrap or an undo replaced, dated (see ``keep_history``)
    receipts.jsonl    every call to one of the five tools with its arguments, written before the tool runs, and its outcome after
    outbox.jsonl      every approved outward action: an "approved" line before delivery, then a line with the delivery result
    consumed.jsonl    spent outward-action nonces (one answer per form; it only grows)
    .state_key        the HMAC key for pending forms (0600)
    .lock             held by the one ``serve`` process for this directory

One server process per directory (``serve`` holds an exclusive lock on ``.lock``). While serving, a tool runs under the
session's lock (an approved send's delivery runs after the lock is released: see ``session.py``). Whole-file writes
(``atomic_write``, and the signing key via ``install_file``) are write-temp, fsync, rename or link, then fsync the directory,
so a crash never leaves a short file; appends (``append_line``) start on a fresh line even after a torn one, loop over short
writes and fsync, and fsync the directory too when the append created the file. Every fsync goes through ``full_fsync``.
The signing key and the spent-nonce file are written by ``gate.py`` through these helpers, the key once at startup and the
nonces under the session lock.

A wrap's commit and ``undo`` (run from the command line, in another process) both hold ``wrap_lock``, an flock on the data
directory itself, for as long as they write, so neither sees the other half done. ``check`` takes no lock and writes nothing.
"""
from __future__ import annotations

import calendar
import fcntl
import hashlib
import hmac
import itertools
import json
import logging
import os
import re
import sys
import time
from contextlib import contextmanager
from dataclasses import dataclass
from importlib import resources
from pathlib import Path
from typing import Any

MAX_PROFILE_BYTES = 32 * 1024
EXAMPLE_PROFILE = resources.files(__package__).joinpath("profile.example.md").read_bytes()    # read once: a missing file fails at start
DEFAULT_ROLLING_CAP = 6000
MIN_ROLLING_CAP = 200     # smaller caps are refused at the command line: a wrap needs room for a few lines
ROLLING_READ_FACTOR = 8   # rolling.md is read up to this many bytes per character of the cap (UTF-8 needs at most 4)
MAX_ARG_DEPTH = 32        # a receipt's copy of the arguments stops descending at this nesting depth (the cut is marked)
EMPTY_ROLLING = "(empty: no wrap has run yet. The first wrap writes this file.)\n"
MAX_WORKLOG_SHOWN = 200
MAX_PACKET_CHARS = 60_000
ARG_CHARS = 4000     # one argument value is cut to this in a receipt (the cut is marked)
_TORN_SEQ = re.compile(r'\{"seq":(\d{1,15}),')   # a torn worklog line that got past its seq
HISTORY_KEEP = 14
STOPPED_UNDO_STEPS = ("Compare that file with rolling.md. If rolling.md does not hold its text, keep a copy of rolling.md and put the "
                      "file's text in rolling.md (the wrap marker already matches it). Then move the file out of history/ and keep it")
# history/<UTC time>.<wrap|undone>.<marker while this version was current>-<marker after it was replaced>
#         .r<revision that made this version current>-<revision of the step that replaced it>.md
_HISTORY_NAME = re.compile(r"^(\d{8}T\d{6}\.\d{6}Z)\.(wrap|undone)\.(\d{1,15})-(\d{1,15})\.r(\d{1,15})-(\d{1,15})\.md$")

logger = logging.getLogger("harness-connector")


def now_iso() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%S%z")


def sha(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def wrap_base(key: bytes, rolling: str, through: int, last: int, rev: int) -> str:
    """A wrap's ``base``: an HMAC-SHA256 under the session key that binds the rolling memory (the whole file, as
    ``Store.rolling_bytes`` returns it, decoded with ``surrogateescape``), the last log entry the packet held, where the
    last wrap ended when the packet was made, AND state.json's revision then, so a change anywhere in the file, a commit
    with a different ``through`` (entries the packet never showed), a marker moved back by ``undo``, or any commit or undo
    since the packet (even one that left the file and the marker as they were) is refused, and a base cannot be computed
    without the packet. ``surrogateescape`` turns the file's text back into its exact bytes."""
    return hmac.new(key, (rolling + "\0" + str(through) + "\0" + str(last) + "\0" + str(rev)).encode("utf-8", "surrogateescape"),
                    hashlib.sha256).hexdigest()


def full_fsync(fd: int) -> None:
    """Flush ``fd`` to stable storage. On macOS, ``os.fsync`` only reaches the drive's cache, so ``F_FULLFSYNC`` is tried
    first; if it fails (a file system without it), ``os.fsync`` runs instead."""
    if sys.platform == "darwin":
        try:
            fcntl.fcntl(fd, fcntl.F_FULLFSYNC)
            return
        except (OSError, AttributeError):
            pass
    os.fsync(fd)


def _fsync_dir(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY)
    try:
        full_fsync(fd)
    finally:
        os.close(fd)


def write_all(fd: int, data: bytes) -> None:
    """Write every byte of ``data`` to ``fd``, looping over short writes; a write that makes no progress raises OSError."""
    view = memoryview(data)
    while view:
        n = os.write(fd, view)
        if n <= 0:
            raise OSError("short write: the file system accepted no bytes")
        view = view[n:]


def install_file(path: Path, data: bytes, *, replace: bool) -> bool:
    """Put ``data`` at ``path`` whole or not at all: write a temp file and fsync it, then rename it over the path
    (``replace``), or link it in only if the path does not exist yet (not ``replace``: returns False if it already did).
    A crash leaves the old file (or none) or the new one, never a short one. A temp file left at the temp name is removed
    first and the new one is created exclusively, so its mode is 0600 and it is never a link to somewhere else."""
    tmp = path.with_name(f"{path.name}.{os.getpid()}.tmp")
    try:
        tmp.unlink()
    except FileNotFoundError:
        pass
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        write_all(fd, data)
        full_fsync(fd)
    finally:
        os.close(fd)
    if replace:
        os.replace(tmp, path)
    else:
        try:
            os.link(tmp, path)
        except FileExistsError:
            return False
        finally:
            tmp.unlink()
    _fsync_dir(path.parent)
    return True


def atomic_write(path: Path, text: str) -> None:
    install_file(path, text.encode("utf-8"), replace=True)


def append_bytes(path: Path, data: bytes) -> None:
    """Append ``data`` (whole lines, ending in a newline) and fsync. If the file's last byte is not a newline (a line torn
    by a crash mid-append), a newline goes first, so the new line never glues onto the torn one. Whether this call created
    the file is decided by the open itself (O_EXCL first, then the existing file; three tries if it vanishes in between),
    and if it did, the directory is fsynced right after that open and before any byte is written, so the file's entry is
    durable even when the write then fails (an existing file that is still empty gets the same sync, in case a creating call
    died before it). Raises OSError if it cannot be written. Callers hold the session lock, so the
    checks and the append are one step."""
    for _ in range(3):
        try:
            fd, created = os.open(path, os.O_RDWR | os.O_APPEND | os.O_CREAT | os.O_EXCL, 0o600), True
            break
        except FileExistsError:
            pass
        try:
            fd, created = os.open(path, os.O_RDWR | os.O_APPEND), False
            break
        except FileNotFoundError:     # removed between the two opens: start again
            continue
    else:
        raise OSError(f"{path} was removed each time it was opened for append")
    try:
        size = os.fstat(fd).st_size
        if created or size == 0:    # an empty file may be one whose creating call died before the directory sync
            _fsync_dir(path.parent)
        if size and os.pread(fd, 1, size - 1) != b"\n":
            data = b"\n" + data
        write_all(fd, data)
        full_fsync(fd)
    finally:
        os.close(fd)


def append_line(path: Path, record: dict[str, Any]) -> None:
    """One JSON line, appended (torn-line safe) and fsynced. Raises OSError if it cannot be written, and ValueError
    (UnicodeEncodeError) if a string in the record cannot be encoded as UTF-8; callers decide what either means."""
    append_bytes(path, (json.dumps(record, ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8"))


def cut_args(value: Any, depth: int = 0) -> Any:
    """A receipt's copy of a tool's arguments: strings and dict keys cut (at ARG_CHARS and 80 characters) and containers past 40 entries sliced, each cut marked, containers walked down to
    MAX_ARG_DEPTH levels (a container below that is replaced by a marker, so deep nesting cannot exhaust the stack)."""
    if isinstance(value, str):
        return value if len(value) <= ARG_CHARS else value[:ARG_CHARS] + f"...[cut, {len(value)} chars]"
    if isinstance(value, (dict, list)) and depth >= MAX_ARG_DEPTH:
        return "...[cut, nested too deep]"
    if isinstance(value, dict):
        out: dict[str, Any] = {}

        def put(key: str, item: Any) -> None:    # two keys that cut to the same text stay two entries, never one overwriting the other
            name, n = key, 2
            while name in out:
                name, n = f"{key} #{n}", n + 1
            out[name] = item

        for k, v in itertools.islice(value.items(), 40):
            key = str(k)
            put(key if len(key) <= 80 else key[:80] + f"...[cut, {len(key)} chars]", cut_args(v, depth + 1))
        if len(value) > 40:
            put(f"...[cut, {len(value) - 40} more keys]", None)
        return out
    if isinstance(value, list):
        kept = [cut_args(v, depth + 1) for v in value[:40]]
        if len(value) > 40:
            kept.append(f"...[cut, {len(value) - 40} more items]")
        return kept
    return value


class RollingChanged(ValueError):
    """rolling.md, or the wrap marker or revision, is no longer what a wrap (or an undo) was checked against, so nothing was
    replaced (see ``commit_wrap`` for the one short step in which rolling.prev.md was already rewritten)."""


class NothingToUndo(ValueError):
    """undo found no version it can put back, or a history that does not line up with state.json; nothing was changed."""


@dataclass(frozen=True)
class HistoryEntry:
    path: Path
    stamp: str         # UTC, 20261213T174500.123456Z: when this version was replaced
    kind: str          # "wrap" (a wrap replaced it; undo can put it back) or "undone" (an undo replaced it; never put back)
    before: int        # the wrap marker while this version was rolling.md
    after: int         # the wrap marker once it was replaced
    rev_made: int      # the revision at which this version became rolling.md (state.json's "text_rev" while it was)
    rev_after: int     # state.json's revision once it was replaced (the step that replaced it wrote this revision)

    @property
    def when(self) -> str:
        """The stamp in the form ``now_iso`` writes: 2026-12-13T17:45:00+0000."""
        s = self.stamp
        return f"{s[0:4]}-{s[4:6]}-{s[6:8]}T{s[9:11]}:{s[11:13]}:{s[13:15]}+0000"


class Store:
    def __init__(self, root: str | Path, rolling_cap: int = DEFAULT_ROLLING_CAP) -> None:
        self.root = Path(root)
        self.rolling_cap = rolling_cap
        self.profile_path = self.root / "profile.md"
        self.rolling_path = self.root / "rolling.md"
        self.prev_path = self.root / "rolling.prev.md"
        self.worklog_path = self.root / "worklog.jsonl"
        self.state_path = self.root / "state.json"
        self.receipts_path = self.root / "receipts.jsonl"
        self.outbox_path = self.root / "outbox.jsonl"
        self.consumed_path = self.root / "consumed.jsonl"
        self.key_path = self.root / ".state_key"
        self.history_dir = self.root / "history"

    # -- reads --
    def profile(self) -> str:
        """The first MAX_PROFILE_BYTES of profile.md (only those are read), or a one-line placeholder naming the problem."""
        try:
            with open(self.profile_path, "rb") as fh:
                raw = fh.read(MAX_PROFILE_BYTES)
        except FileNotFoundError:
            return "(no profile.md in the data directory yet: the operator writes one; run `harness-connector init`, which seeds an example)\n"
        except OSError as e:
            return f"(profile.md could not be read: {e.strerror or type(e).__name__}; the operator should check the file)\n"
        if raw.replace(b"\r\n", b"\n") == EXAMPLE_PROFILE.replace(b"\r\n", b"\n"):     # either side may be a CRLF checkout
            return "(profile not set up: the operator should edit profile.md; it still holds the shipped example)\n"
        return raw.decode("utf-8", errors="replace")

    def rolling(self) -> str:
        """rolling.md, read up to ROLLING_READ_FACTOR bytes per character of the cap; a longer file is cut there and the
        text says so. A file that cannot be read is a one-line placeholder naming the problem."""
        bound = self.rolling_bound
        try:
            with open(self.rolling_path, "rb") as fh:
                raw = fh.read(bound + 1)
        except FileNotFoundError:
            return EMPTY_ROLLING
        except OSError as e:
            return f"(rolling.md could not be read: {e.strerror or type(e).__name__}; the operator should check the file)\n"
        if len(raw) <= bound:
            return raw.decode("utf-8", errors="replace")
        return (raw[:bound].decode("utf-8", errors="replace")
                + f"\n[cut: rolling.md is longer than {bound} bytes and only its start is shown; the operator should shorten it]\n")

    @property
    def rolling_bound(self) -> int:
        """The most bytes of rolling.md that ``rolling`` shows and a wrap will take."""
        return ROLLING_READ_FACTOR * self.rolling_cap

    def rolling_bytes(self) -> bytes:
        """rolling.md as one read of at most ``rolling_bound`` + 1 bytes (EMPTY_ROLLING's bytes if it is missing); a result
        longer than ``rolling_bound`` means the file is too long, and the rest is never read. The wrap shows a chat and signs
        its ``base`` from this one read, so what was shown is what was signed. Raises OSError if the file cannot be read."""
        try:
            with open(self.rolling_path, "rb") as fh:
                return fh.read(self.rolling_bound + 1)
        except FileNotFoundError:
            return EMPTY_ROLLING.encode("utf-8")

    def state(self) -> dict[str, Any]:
        """state.json, with "rev" and "text_rev" always present. "rev" goes up by one at every commit and every undo (a wrap's
        base binds it, so a packet made before either is refused). "text_rev" is the revision at which the current
        rolling.md became current: an undo writes it (it puts back an older version), otherwise it equals "rev". A file
        without them (the released version wrote none) reads as revision 0. A missing file is a directory that never
        wrapped. Raises ValueError if the file is damaged."""
        try:
            st = json.loads(self.state_path.read_text(encoding="utf-8"))
        except FileNotFoundError:
            return {"last_wrap_seq": 0, "rev": 0, "text_rev": 0}
        if not isinstance(st, dict):
            raise ValueError("state.json is damaged: refusing to guess where the last wrap ended")
        st.setdefault("rev", 0)
        st.setdefault("text_rev", st["rev"])
        for name in ("last_wrap_seq", "rev", "text_rev"):
            v = st[name] if name in st else None
            if not isinstance(v, int) or isinstance(v, bool) or v < 0:
                raise ValueError("state.json is damaged: refusing to guess where the last wrap ended")
        return st

    def _worklog_scan(self) -> tuple[list[dict[str, Any]], int]:
        """(the readable entries, the highest seq any line names). A torn line is skipped, never fatal, but if it got as far
        as its seq (``log_work`` writes seq as the first key) that seq still counts as used."""
        out: list[dict[str, Any]] = []
        top = 0
        try:
            with open(self.worklog_path, "r", encoding="utf-8", errors="replace") as fh:
                for line in fh:
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        rec = json.loads(line)
                    except ValueError:
                        top = max([top, *(int(n) for n in _TORN_SEQ.findall(line))])
                        continue
                    if isinstance(rec, dict) and isinstance(rec.get("seq"), int) and not isinstance(rec["seq"], bool):
                        out.append(rec)
                        top = max(top, rec["seq"])
        except FileNotFoundError:
            pass
        return out, top

    def worklog(self) -> list[dict[str, Any]]:
        return self._worklog_scan()[0]

    def top_seq(self) -> int:
        """The highest seq ever handed out, as far as the files show: the worklog's lines, or the wrap marker if it is higher
        (a truncated, rotated or restored worklog must never make the next entries fall at or below the marker)."""
        return max(self._worklog_scan()[1], self.state()["last_wrap_seq"])

    def since_wrap(self) -> list[dict[str, Any]]:
        last = self.state()["last_wrap_seq"]
        return [r for r in self.worklog() if r["seq"] > last]

    # -- writes (callers hold the session lock) --
    def log_work(self, connector: str | None, kind: str, text: str) -> int:
        seq = self.top_seq() + 1
        append_line(self.worklog_path, {"seq": seq, "at": now_iso(), "connector": connector, "kind": kind, "text": text})
        return seq

    @staticmethod
    def stored_rolling(text: str) -> str:
        """A new rolling memory as ``commit_wrap`` stores it: trailing newlines stripped, exactly one put back."""
        return text.rstrip("\n") + "\n"

    def commit_wrap(self, new_text: str, through: int, old: bytes, last: int, rev: int) -> None:
        """Install a wrap checked against ``old`` (rolling.md's bytes), ``last`` (the wrap marker) and ``rev`` (state.json's
        revision), all read when its base was checked. Under ``wrap_lock`` (which ``undo`` also holds, so an undo lands
        wholly before or after this), before anything is written: state.json is read again and ``RollingChanged`` is raised
        if its marker or revision moved (another commit or an undo ran since the check, even one that left rolling.md's
        bytes as they were), and so it is if rolling.md no longer equals ``old``. Then ``old`` is kept as .prev, the new
        rolling file is installed, and the marker is advanced with the revision one up (in that order, so a crash between the
        last two leaves entries to fold again rather than entries marked folded that were not). The previous version is
        written before the replace (a slow fsync), so rolling.md is read once more after it and ``RollingChanged`` is raised
        if it changed, so only the new file's own write and rename (a short step) sit between that read and the replace. A
        file cannot be locked against an editor, so an edit landing in that step is still lost; an edit landing during the
        .prev write is refused with ``rolling.prev.md`` already holding ``old``. Once the marker is written, ``old`` is also
        kept in history/ under the new revision; a failure there is logged and the wrap stands."""
        with self.wrap_lock():
            st = self.state()
            if st["last_wrap_seq"] != last or st["rev"] != rev:
                raise RollingChanged("a commit or an undo ran after the wrap was checked")
            self._still(old)
            install_file(self.prev_path, old, replace=True)
            self._still(old)
            atomic_write(self.rolling_path, self.stored_rolling(new_text))
            atomic_write(self.state_path, json.dumps({"last_wrap_seq": through, "at": now_iso(), "rev": rev + 1}) + "\n")
            try:
                self.keep_history(old, "wrap", last, through, st["text_rev"], rev + 1)
            except (OSError, ValueError) as e:
                logger.error("the wrap is installed, but the version it replaced was not kept in history/: %s", e)

    def _still(self, old: bytes) -> None:
        """Raise ``RollingChanged`` unless rolling.md still holds ``old`` (OSError if it cannot be read)."""
        try:
            now = self.rolling_bytes()
        except OSError as e:
            raise OSError(f"rolling.md could not be read again before the replace ({e.strerror or type(e).__name__})") from None
        if now != old:
            raise RollingChanged("rolling.md changed while the wrap was being checked")

    # -- history and undo --
    @contextmanager
    def wrap_lock(self):
        """An exclusive flock on the data directory, held by a wrap's commit and by ``undo`` (blocking: each holds it for a
        few writes). It is not ``.lock``, which ``serve`` holds for as long as it runs."""
        fd = os.open(self.root, os.O_RDONLY)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX)
            yield
        finally:
            os.close(fd)      # closing the descriptor releases the lock

    def history(self) -> list[HistoryEntry]:
        """history/'s entries, oldest first (a missing folder is an empty history; other files in it are ignored)."""
        try:
            names = os.listdir(self.history_dir)
        except FileNotFoundError:
            return []
        out = []
        for name in sorted(names):
            m = _HISTORY_NAME.match(name)
            if m:
                out.append(HistoryEntry(self.history_dir / name, m[1], m[2], int(m[3]), int(m[4]), int(m[5]), int(m[6])))
        return out

    def keep_history(self, data: bytes, kind: str, before: int, after: int, rev_made: int, rev_after: int,
                     trim: bool = True) -> HistoryEntry:
        """Install ``data`` whole in history/ (0700 folder, 0600 file, like rolling.md), named so that the names sort in the
        order they were written (a stamp at or before the newest one is moved just past it), then trim (``undo`` passes
        ``trim=False`` and trims once its restore is done). Raises OSError if the entry cannot be written."""
        try:
            os.mkdir(self.history_dir, 0o700)
            os.chmod(self.history_dir, 0o700)       # mkdir's mode is filtered by the umask
        except FileExistsError:
            pass
        entries = self.history()
        ns = time.time_ns() // 1000 * 1000
        if entries:
            newest = entries[-1].stamp
            last_ns = calendar.timegm(time.strptime(newest[:15], "%Y%m%dT%H%M%S")) * 10**9 + int(newest[16:22]) * 1000
            ns = max(ns, last_ns + 1000)
        stamp = time.strftime("%Y%m%dT%H%M%S", time.gmtime(ns // 10**9)) + f".{ns % 10**9 // 1000:06d}Z"
        path = self.history_dir / f"{stamp}.{kind}.{before}-{after}.r{rev_made}-{rev_after}.md"
        install_file(path, data, replace=True)
        if trim:
            self.trim_history()
        return HistoryEntry(path, stamp, kind, before, after, rev_made, rev_after)

    def trim_history(self) -> None:
        """Drop all but the newest HISTORY_KEEP entries; a file that cannot be removed is only logged."""
        for gone in self.history()[:-HISTORY_KEEP]:
            try:
                gone.path.unlink()
            except OSError as e:
                logger.error("an old history entry was not removed (%s): %s", gone.path.name, e)

    def stopped_undo(self, st: dict[str, Any]) -> HistoryEntry | None:
        """The history entry an undo was putting back when it stopped after writing ``st`` (state.json), or None. That undo's
        state names the revision the entry was made at, and only its last step takes the entry out of history/. An entry newer than ``st`` is a wrap that ran after ``st`` was read."""
        if "undone_at" not in st:
            return None
        wraps = [e for e in self.history() if e.kind == "wrap" and e.rev_after < st["rev"]]
        if wraps and wraps[-1].rev_made == st["text_rev"] and wraps[-1].before == st["last_wrap_seq"]:
            return wraps[-1]
        return None

    def undo(self) -> dict[str, Any]:
        """Put back the version the newest wrap in history/ replaced, and move the wrap marker back to where it was before
        that wrap, so the log entries it folded in wait for the next wrap again. The version being replaced goes into
        history/ as "undone" (never put back by a later undo, so a second undo steps further back, never forward).
        Raises NothingToUndo (nothing changed) when no wrap is in history/ or the newest one is not the step that made the
        current rolling.md (its revision is not state.json's "text_rev", or it did not end at the current marker: a history
        entry is missing), RollingChanged when rolling.md changed during the undo (its copy may already be in history/),
        ValueError for a damaged state.json and OSError for a file that cannot be read or written (the log is read before
        anything is written, so an unreadable log changes nothing).

        Order: read the log, keep the current version, read rolling.md again, write the marker back (with the revision one
        up and "text_rev" set to the revision at which the restored version became current), then rolling.md, then drop the
        restored entry and trim history/ (last, so an undo that fails has removed no older version). A crash after the marker and before rolling.md leaves entries to fold again, never entries marked
        folded that the memory does not hold; a crash before the entry is dropped leaves it in history/, no longer the step
        that made the current version, so the next undo refuses rather than stepping twice. Never delete that entry: if the
        crash came before rolling.md was written, it can hold the only copy of the version being put back (three wraps, an
        undo, then a second undo stopped there). Keep it and compare it with rolling.md; if rolling.md does not hold its
        text, keep a copy of rolling.md and put the entry's text in rolling.md (the marker already matches it). To let a
        later undo step further back, move the entry out of history/ (keep it). A file cannot be locked against an editor: an edit saved to rolling.md between the second read
        and the replace is lost (the edge ``commit_wrap`` has too). A wrap that began before this undo is refused at
        commit: the revision its ``base`` binds has moved."""
        with self.wrap_lock():
            st0 = self.state()
            marker = st0["last_wrap_seq"]
            log = self.worklog()
            entries = self.history()
            wraps = [e for e in entries if e.kind == "wrap"]
            if not wraps:
                raise NothingToUndo("history/ holds no version a wrap replaced, so there is nothing to put back"
                                    + (" (rolling.prev.md is there, but putting it back by hand leaves the log entries that wrap "
                                       "folded in marked as folded, so the next wrap will not see them)" if self.prev_path.exists() else ""))
            e = wraps[-1]
            if self.stopped_undo(st0):
                raise NothingToUndo(f"an earlier undo stopped while it was putting back history/{e.path.name}. {STOPPED_UNDO_STEPS}")
            if e.after != marker or e.rev_after != st0["text_rev"]:
                raise NothingToUndo(f"the newest version in history/ ({e.path.name}) was replaced by the wrap that ended at log "
                                    f"entry {e.after} at revision {e.rev_after}, but state.json says the current memory was made "
                                    f"at revision {st0['text_rev']} and the last wrap ended at {marker}, so a step is missing "
                                    "from history/ (a history write failed, or the files were edited)")
            restore = e.path.read_bytes()
            try:
                current = self.rolling_path.read_bytes()
            except FileNotFoundError:
                current = None
            rev = st0["rev"] + 1
            undone = self.keep_history(current, "undone", marker, e.before, st0["text_rev"], rev, trim=False) if current is not None else None
            try:
                again = self.rolling_path.read_bytes()
            except FileNotFoundError:
                again = None
            if again != current:
                raise RollingChanged("rolling.md changed while the undo was running")
            st: dict[str, Any] = {"last_wrap_seq": e.before, "undone_at": now_iso(), "rev": rev, "text_rev": e.rev_made}
            if len(wraps) > 1 and wraps[-2].rev_after == e.rev_made:
                st["at"] = wraps[-2].when      # the wrap that wrote the version put back (when history still holds it)
            atomic_write(self.state_path, json.dumps(st) + "\n")
            install_file(self.rolling_path, restore, replace=True)
            e.path.unlink(missing_ok=True)      # its bytes are rolling.md now
            self.trim_history()
            _fsync_dir(self.history_dir)
        folded = [r for r in log if e.before < r["seq"] <= e.after]
        return {"restored": e, "undone": undone, "before": e.before, "after": e.after, "entries": folded}

    def receipt(self, record: dict[str, Any]) -> None:
        append_line(self.receipts_path, {"at": now_iso(), **record})

    def outbox(self, record: dict[str, Any]) -> None:
        append_line(self.outbox_path, {"at": now_iso(), **record})
