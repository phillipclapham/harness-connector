"""The HTTP server and the command line: ``harness-connector init``, ``serve``, ``check`` and ``undo``.

The HTTP front is anneal-memory's own remote handler (bearer tokens, the one-user OAuth sign-in claude.ai needs, body and
reply limits, request timeouts, its own request log lines). This process changes one thing in its own copy of that module:
the 2026-07-28 protocol version is added to the versions its MCP-Protocol-Version header check accepts. The handler is
subclassed only to record that header for the session, which compares it with the request's ``_meta`` version.
"""
from __future__ import annotations

import argparse
import fcntl
import json
import logging
import os
import sys
import threading
from importlib import resources
from pathlib import Path
from typing import Any

from anneal_memory import remote as r
from anneal_memory.remote_oauth import OAuth

from . import check as check_mod
from .session import HEADER_MISMATCH, MODERN, HarnessSession, webhook_sender
from .store import DEFAULT_ROLLING_CAP, EMPTY_ROLLING, MIN_ROLLING_CAP, NothingToUndo, RollingChanged, Store, install_file

logger = logging.getLogger("harness-connector")


def init_data_dir(root: Path) -> list[str]:
    """Create the data directory (0700) if it is missing and seed profile.md and rolling.md (0600, installed whole) if they
    are missing. An existing directory keeps its mode (it may be a home directory); a warning is logged if group or others
    can reach it. Returns what it created."""
    made = []
    if not root.exists():
        root.mkdir(parents=True, mode=0o700)
        os.chmod(root, 0o700)            # mkdir's mode is filtered by the umask
        made.append(str(root))
    elif root.stat().st_mode & 0o077:
        logger.warning("data directory %s is accessible to group or others; consider chmod 700 (it is left as it is)", root)
    example = resources.files("harness_connector").joinpath("profile.example.md").read_bytes()
    for name, data in (("profile.md", example), ("rolling.md", EMPTY_ROLLING.encode("utf-8"))):
        if install_file(root / name, data, replace=False):
            made.append(str(root / name))
    return made


def _rolling_cap(value: str) -> int:
    cap = int(value)
    if cap < MIN_ROLLING_CAP:       # below this a wrap could not store even a short note
        raise argparse.ArgumentTypeError(f"must be at least {MIN_ROLLING_CAP}")
    return cap


def undo_data_dir(data: Path) -> tuple[int, str]:
    """(exit code, plain text) for ``harness-connector undo``: 0 done, 1 nothing to undo or refused (nothing changed, or as
    said), 2 data that cannot be read or written."""
    if not os.path.isdir(data):      # Path.is_dir raises when a parent directory cannot be searched
        return 2, f"error: {data} is not a directory, or cannot be reached. Nothing changed.\n"
    try:
        done = Store(data).undo()
    except NothingToUndo as e:
        return 1, f"Nothing undone: {e}. Nothing changed.\n"
    except RollingChanged:
        return 1, ("Not undone: rolling.md changed while the undo ran (an edit by hand?), so it was left as it is and the wrap "
                   "marker did not move. A copy of what it held before the edit may now be in history/. Run undo again if you "
                   "still mean it.\n")
    except ValueError as e:
        return 2, f"error: {e}. Nothing changed.\n"
    except OSError as e:
        return 2, (f"error: {e.strerror or type(e).__name__}{' (' + Path(e.filename).name + ')' if e.filename else ''}. The undo may "
                   "have stopped part-way; run `harness-connector check` and look at history/.\n")
    e, undone, entries = done["restored"], done["undone"], done["entries"]
    lines = [f"Undone. rolling.md now holds the version the wrap of {e.when} replaced (taken out of history/, since it is "
             "rolling.md again)."]
    lines.append(f"The version it replaced is kept as history/{undone.path.name}." if undone else
                 "There was no rolling.md to keep.")
    if done["after"] > done["before"]:
        seqs = ", ".join(str(r["seq"]) for r in entries) or "none readable in worklog.jsonl"
        lines.append(f"The wrap marker moved back from log entry {done['after']} to {done['before']}: the entries that wrap folded in "
                     f"wait for the next wrap again ({len(entries)}: {seqs}).")
    else:
        lines.append("That wrap folded in no log entries, so the wrap marker did not move.")
    lines.append("rolling.prev.md is unchanged. A wrap that began before this undo will be refused at commit; begin it again.")
    return 0, "\n".join(lines) + "\n"


def make_harness_server(data: Path, tokens_path: str | Path, host: str, port: int, oauth_issuer: str | None,
                        webhook_url: str | None = None, rolling_cap: int = DEFAULT_ROLLING_CAP):
    r.load_tokens(tokens_path)
    if MODERN not in r.SUPPORTED_PROTOCOL_VERSIONS:
        r.SUPPORTED_PROTOCOL_VERSIONS = (*r.SUPPORTED_PROTOCOL_VERSIONS, MODERN)   # appended: older negotiation is unchanged
    oauth = (OAuth(oauth_issuer, r.oauth_pin_path(tokens_path), r.oauth_window_path(tokens_path))
             if oauth_issuer is not None else None)
    token_path = Path(tokens_path)
    seen = threading.local()            # the MCP-Protocol-Version, Mcp-Method and Mcp-Name headers of the request this thread serves
    sess = HarnessSession(Store(data, rolling_cap), webhook_sender(webhook_url) if webhook_url else None,
                          header_version=lambda: getattr(seen, "version", None),
                          routing_headers=lambda: (getattr(seen, "method", None), getattr(seen, "name", None)))

    class Handler(r._Handler):
        tokens_path = token_path
        session = sess
        slots = threading.BoundedSemaphore(r.MAX_CONCURRENT)

        def _one_header(self, name: str) -> str | None:
            """The header's value; a header sent twice reads as a value no body can match, so it is refused, not guessed at."""
            vals = self.headers.get_all(name) or []
            return vals[0] if len(vals) == 1 else (None if not vals else "\0repeated")

        def _send(self, status: int, body: bytes = b"", *a: Any, **k: Any) -> None:
            """A HeaderMismatch is HTTP 400 (the spec); the package's handler would send every session reply as 200."""
            if status == 200 and b"-32020" in body:
                try:
                    if json.loads(body).get("error", {}).get("code") == HEADER_MISMATCH:
                        status = 400
                except (ValueError, AttributeError):
                    pass
            super()._send(status, body, *a, **k)

        def _post(self) -> None:
            seen.version = self._one_header("MCP-Protocol-Version")
            seen.method, seen.name = (self._one_header("Mcp-Method"), self._one_header("Mcp-Name"))
            try:
                super()._post()
            finally:
                seen.version = seen.method = seen.name = None

    Handler.oauth = oauth
    return r._BoundedServer((host, port), Handler)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="harness-connector", description="A small work harness as an MCP connector")
    sub = ap.add_subparsers(dest="cmd", required=True)
    i = sub.add_parser("init", help="create the data directory with an example profile")
    i.add_argument("--data", required=True)
    s = sub.add_parser("serve", help="serve the connector over HTTP (put TLS in front of it)")
    s.add_argument("--data", required=True)
    s.add_argument("--token-file", required=True, help="made with: python -m anneal_memory.remote token-add --token-file F NAME")
    s.add_argument("--host", default="127.0.0.1")
    s.add_argument("--port", type=int, default=8770)
    s.add_argument("--oauth-issuer", default=None, help="the public https origin; needed for claude.ai's sign-in")
    s.add_argument("--webhook-url", default=os.environ.get("HARNESS_WEBHOOK_URL"),
                   help="an https URL the approved outward_send POSTs to; without it the send is recorded in outbox.jsonl only")
    s.add_argument("--rolling-cap", type=_rolling_cap, default=DEFAULT_ROLLING_CAP, help="characters the rolling memory may hold")
    c = sub.add_parser("check", help="read only: when the last wrap ran, what waits, what the last wrap dropped")
    c.add_argument("--data", required=True)
    c.add_argument("--max-age-hours", type=float, default=36.0,
                   help="exit 1 when the oldest log entry waiting for a wrap is older than this (default 36)")
    u = sub.add_parser("undo", help="put back the version of rolling.md the last wrap replaced")
    u.add_argument("--data", required=True)
    a = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, stream=sys.stderr, format="%(asctime)s %(levelname)s %(message)s")
    data = Path(a.data)
    if a.cmd == "init":
        made = init_data_dir(data)
        print("created: " + (", ".join(made) if made else "nothing (already set up)"))
        return 0
    if a.cmd in ("check", "undo"):
        code, text = check_mod.report(data, a.max_age_hours) if a.cmd == "check" else undo_data_dir(data)
        sys.stdout.write(text)
        return code
    if not data.is_dir():
        print(f"error: {data} does not exist; run `harness-connector init --data {data}` first", file=sys.stderr)
        return 2
    lock = open(data / ".lock", "a")
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        print(f"error: another harness-connector already serves {data}", file=sys.stderr)
        return 2
    try:
        httpd = make_harness_server(data, a.token_file, a.host, a.port, a.oauth_issuer, a.webhook_url, a.rolling_cap)
    except (ValueError, OSError) as e:
        print(f"error: {e}", file=sys.stderr)
        return 2
    logger.info("serving on http://%s:%d/mcp (oauth %s, webhook %s)", a.host, a.port, "on" if a.oauth_issuer else "off",
                "set" if a.webhook_url else "none: sends go to outbox.jsonl only")
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        httpd.server_close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
