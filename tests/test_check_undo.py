"""check (read only: did the wrap run, what waits, what it dropped), the rolling history, and undo."""
import fcntl
import json
import os
import stat
import threading
import time

import pytest

from harness_connector import check as check_mod
from harness_connector.serve import init_data_dir, main
from harness_connector.session import K_CAPS, K_INFO, K_VERSION, MODERN, HarnessSession
from harness_connector.store import EMPTY_ROLLING, HISTORY_KEEP, Store, wrap_base

CAPS = {"elicitation": {"form": {}}, "extensions": {}}


@pytest.fixture
def env(tmp_path):
    data = tmp_path / "data"
    init_data_dir(data)
    return data, HarnessSession(Store(data, rolling_cap=500), None)


def call(sess, name, args=None):
    params = {"name": name, "arguments": args or {},
              "_meta": {K_VERSION: MODERN, K_CAPS: CAPS, K_INFO: {"name": "test", "version": "1"}}}
    return sess.handle({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": params}, "chat")["result"]


def text_of(result):
    return result["content"][0]["text"]


def begin(sess):
    packet = text_of(call(sess, "wrap_begin"))
    return packet.split("base: ")[1].split("\n")[0], int(packet.split("through: ")[1].split("\n")[0])


def wrap(sess, text, log=None):
    if log:
        call(sess, "log_work", {"text": log})
    base, through = begin(sess)
    out = call(sess, "wrap_commit", {"text": text, "base": base, "through": through})
    assert not out.get("isError"), text_of(out)
    return out


def run(capsys, *argv):
    code = main(list(argv))
    return code, capsys.readouterr().out


def snapshot(data):
    return {str(p.relative_to(data)): (p.stat().st_mtime_ns, p.stat().st_size) for p in sorted(data.rglob("*"))}


def age_log(data, hours):
    """Rewrite every worklog entry's time to ``hours`` ago."""
    old = time.strftime("%Y-%m-%dT%H:%M:%S%z", time.localtime(time.time() - hours * 3600))
    path = data / "worklog.jsonl"
    path.write_text("".join(json.dumps({**json.loads(x), "at": old}) + "\n" for x in path.read_text().splitlines()))


# ------------------------------------------------------------------ check
def test_check_reads_only_takes_no_lock_and_works_beside_a_running_server(env, capsys):
    data, sess = env
    code, out = run(capsys, "check", "--data", str(data))
    assert code == 0 and "none has run yet" in out and "no rolling.prev.md" in out and "no log entries" in out
    wrap(sess, "first memory", log="did a thing")
    call(sess, "log_work", {"text": "waits"})
    lock = open(data / ".lock", "a")                       # what `serve` holds for as long as it runs
    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    before = snapshot(data)
    try:
        with Store(data).wrap_lock():                      # and a wrap's commit in progress
            code, out = run(capsys, "check", "--data", str(data))
    finally:
        lock.close()
    assert code == 0 and snapshot(data) == before          # wrote nothing, waited on nothing
    assert "last wrap: 20" in out and "through log entry 1" in out
    assert "waiting: 1 log entry" in out and "(entry 2)" in out
    assert "dropped: nothing (the previous version was the empty placeholder)" in out


def test_check_exit_1_when_the_oldest_waiting_entry_is_past_the_limit(env, capsys):
    data, sess = env
    call(sess, "log_work", {"text": "old"})
    call(sess, "log_work", {"text": "older still, by rewrite"})
    age_log(data, 40)
    code, out = run(capsys, "check", "--data", str(data))
    assert code == 1 and "LATE" in out and "older than 36 hours" in out and "40.0 hours ago" in out
    assert run(capsys, "check", "--data", str(data), "--max-age-hours", "48")[0] == 0
    wrap(sess, "folded both")                              # once wrapped, nothing waits
    assert run(capsys, "check", "--data", str(data))[0] == 0


@pytest.mark.parametrize("state", ["{not json", '{"last_wrap_seq": -1}', '{"last_wrap_seq": "3"}', "[]", b"\xff\xfe"])
def test_check_exit_2_on_a_damaged_state_file(env, capsys, state):
    data, _ = env
    path = data / "state.json"
    path.write_bytes(state if isinstance(state, bytes) else state.encode())
    code, out = run(capsys, "check", "--data", str(data))
    assert code == 2 and "CANNOT READ: state.json is damaged" in out


def test_check_exit_2_on_a_missing_dir_or_an_unreadable_file(env, tmp_path, capsys):
    data, sess = env
    assert run(capsys, "check", "--data", str(tmp_path / "nope"))[0] == 2
    call(sess, "log_work", {"text": "x"})
    if os.geteuid() == 0:
        pytest.skip("root reads a 000 file")
    os.chmod(data / "worklog.jsonl", 0)
    try:
        code, out = run(capsys, "check", "--data", str(data))
    finally:
        os.chmod(data / "worklog.jsonl", 0o600)
    assert code == 2 and "worklog.jsonl" in out


def test_check_dropped_lines_crlf_non_ascii_and_an_empty_memory(env, capsys):
    prev = "# Memory\r\n\r\nZoë prefers the café meeting\r\n---\r\nShip über-build on Friday\r\nKeep: owner is Ana\r\n"
    current = "# Memory\nzoë PREFERS the café meeting, still\nKeep: Ana is owner\n"
    assert check_mod.dropped_lines(prev, current) == ["Ship über-build on Friday"]       # CRLF and LF read alike
    assert check_mod.dropped_lines(prev, "") == ["# Memory", "Zoë prefers the café meeting", "Ship über-build on Friday",
                                                 "Keep: owner is Ana"]
    assert check_mod.dropped_lines("", current) == []
    assert check_mod.dropped_lines("dup line\ndup line\n", "") == ["dup line"]
    data, sess = env
    (data / "rolling.prev.md").write_bytes(prev.encode())
    (data / "rolling.md").write_bytes(b"")                                                # an empty memory
    code, out = run(capsys, "check", "--data", str(data))
    assert code == 0 and "dropped: 4 lines" in out and "  - Ship über-build on Friday" in out
    assert "the wrap reworded shows up here too" in out and "not a verdict" in out
    (data / "rolling.md").write_bytes(current.replace("\n", "\r\n").encode())
    code, out = run(capsys, "check", "--data", str(data))
    assert "dropped: 1 line of" in out and "Ship über-build" in out
    (data / "rolling.prev.md").write_bytes(b"")                                           # an empty previous memory
    assert "dropped: none" in run(capsys, "check", "--data", str(data))[1]


def test_check_never_prints_the_key_or_a_token(env, capsys):
    data, sess = env
    secret = "tok_" + "s3cr3t" * 6
    (data / "tokens").write_text(json.dumps({"claude-ai": secret}))
    wrap(sess, "memory", log="note")
    call(sess, "log_work", {"text": "waits"})
    _, out = run(capsys, "check", "--data", str(data))
    key = (data / ".state_key").read_bytes()
    for needle in (secret, key.hex(), key.decode("latin-1").strip(), sess.wrap_key.hex(), sess.form_key.hex()):
        assert needle and needle not in out


# ---------------------------------------------------------------- history
def test_a_wrap_keeps_prev_as_before_and_a_dated_copy_with_rolling_mds_mode(env):
    data, sess = env
    store = sess.store
    wrap(sess, "version one", log="a")
    out = wrap(sess, "version two", log="b")
    assert text_of(out) == ("Wrapped. The rolling memory is 12 characters; log entries through 2 are folded in. "
                            "The previous version is kept as rolling.prev.md.")                # the reply is unchanged
    assert store.prev_path.read_text() == "version one\n"                                          # .prev means what it meant
    hist = store.history()
    assert [(h.kind, h.before, h.after) for h in hist] == [("wrap", 0, 1), ("wrap", 1, 2)]
    assert [h.path.read_bytes() for h in hist] == [EMPTY_ROLLING.encode(), b"version one\n"]
    assert hist[0].stamp < hist[1].stamp and hist[1].when.startswith(time.strftime("%Y-", time.gmtime()))
    mode = stat.S_IMODE(store.rolling_path.stat().st_mode)
    assert all(stat.S_IMODE(h.path.stat().st_mode) == mode == 0o600 for h in hist)
    assert stat.S_IMODE(store.history_dir.stat().st_mode) == 0o700
    assert json.loads(store.state_path.read_text())["last_wrap_seq"] == 2


def test_history_is_trimmed_to_the_newest_14(env):
    data, sess = env
    (sess.store.history_dir).mkdir(mode=0o700)
    (sess.store.history_dir / "notes.txt").write_text("not ours")              # a file that is not an entry is left alone
    for i in range(HISTORY_KEEP + 2):
        wrap(sess, f"version {i}", log=f"entry {i}")
    hist = sess.store.history()
    assert len(hist) == HISTORY_KEEP == 14
    assert [h.path.read_text() for h in hist] == [f"version {i}\n" for i in range(1, HISTORY_KEEP + 1)]   # placeholder, v0 gone
    assert (sess.store.history_dir / "notes.txt").exists()


def test_a_failed_history_write_does_not_lose_the_wrap(env, monkeypatch, capsys):
    data, sess = env
    wrap(sess, "version one", log="a")
    def boom(*a, **k):
        raise OSError(28, "No space left on device")
    monkeypatch.setattr(sess.store, "keep_history", boom)
    out = wrap(sess, "version two", log="b")
    assert text_of(out).startswith("Wrapped.") and sess.store.rolling_path.read_text() == "version two\n"
    assert sess.store.state()["last_wrap_seq"] == 2 and sess.store.prev_path.read_text() == "version one\n"
    before = snapshot(data)                         # the history now misses a step: undo refuses rather than skip two
    code, said = run(capsys, "undo", "--data", str(data))
    assert code == 1 and "a step is missing" in said and "Nothing changed" in said and snapshot(data) == before
    monkeypatch.undo()
    hist_file = data / "history"
    for h in Store(data).history():
        h.path.unlink()
    hist_file.rmdir()
    hist_file.write_text("a file where the folder should be")      # the folder itself cannot be made
    out = wrap(sess, "version three", log="c")
    assert text_of(out).startswith("Wrapped.") and sess.store.rolling_path.read_text() == "version three\n"


# ------------------------------------------------------------------- undo
def test_undo_puts_back_the_previous_version_and_the_folded_entries_wait_again(env, capsys):
    data, sess = env
    crlf = "Zoë’s notes\r\nкофе at 9\r\n".encode()
    (data / "rolling.md").write_bytes(crlf)                          # a hand-written memory with CRLF and non-ASCII text
    wrap(sess, "after wrap one", log="one")
    wrap(sess, "after wrap two", log="two")
    call(sess, "log_work", {"text": "three, still waiting"})
    code, out = run(capsys, "undo", "--data", str(data))
    assert code == 0 and "Undone." in out and "moved back from log entry 2 to 1" in out and "(1: 2)" in out
    assert (data / "rolling.md").read_text() == "after wrap one\n" and sess.store.state()["last_wrap_seq"] == 1
    assert [e["text"] for e in sess.store.since_wrap()] == ["two", "three, still waiting"]   # waits for the next wrap again
    assert (data / "rolling.prev.md").read_text() == "after wrap one\n"                       # unchanged by undo
    undone = [h for h in sess.store.history() if h.kind == "undone"]
    assert [h.path.read_text() for h in undone] == ["after wrap two\n"] and undone[0].path.name in out
    assert stat.S_IMODE((data / "rolling.md").stat().st_mode) == 0o600
    code, out = run(capsys, "undo", "--data", str(data))                                      # a second undo steps back again
    assert code == 0 and (data / "rolling.md").read_bytes() == crlf and sess.store.state()["last_wrap_seq"] == 0
    assert [e["text"] for e in sess.store.since_wrap()] == ["one", "two", "three, still waiting"]
    code, out = run(capsys, "undo", "--data", str(data))                                      # never forward to an undone one
    assert code == 1 and "nothing to put back" in out and (data / "rolling.md").read_bytes() == crlf
    assert sorted(h.path.read_text() for h in sess.store.history()) == ["after wrap one\n", "after wrap two\n"]
    code, out = run(capsys, "check", "--data", str(data))
    assert "last undo: " in out and "waiting: 3 log entries" in out
    wrap(sess, "folded all three")                                                            # the next wrap takes them
    assert sess.store.since_wrap() == [] and sess.store.state()["last_wrap_seq"] == 3


def test_undo_after_a_wrap_that_followed_an_undo_never_steps_forward(env, capsys):
    data, sess = env
    for text in ("R1", "R2"):
        wrap(sess, text, log=text)
    assert run(capsys, "undo", "--data", str(data))[0] == 0                 # back to R1
    wrap(sess, "R3", log="R3")
    assert run(capsys, "undo", "--data", str(data))[0] == 0
    assert (data / "rolling.md").read_text() == "R1\n"                       # R3 undone back to R1, not forward to R2
    assert run(capsys, "undo", "--data", str(data))[0] == 0
    assert (data / "rolling.md").read_text() == EMPTY_ROLLING and sess.store.state()["last_wrap_seq"] == 0


def test_undo_refuses_damaged_or_missing_data(env, tmp_path, capsys):
    data, sess = env
    assert run(capsys, "undo", "--data", str(tmp_path / "nope"))[0] == 2
    wrap(sess, "one", log="a")
    (data / "state.json").write_text("{damaged")
    before = snapshot(data)
    code, out = run(capsys, "undo", "--data", str(data))
    assert code == 2 and "Nothing changed" in out and snapshot(data) == before


def test_undo_racing_a_wrap(env, capsys, monkeypatch):
    data, sess = env
    wrap(sess, "R1", log="one")
    call(sess, "log_work", {"text": "two"})
    # a wrap that began before the undo is refused at commit: its base no longer matches rolling.md
    base, through = begin(sess)
    assert run(capsys, "undo", "--data", str(data))[0] == 0
    late = call(sess, "wrap_commit", {"text": "R2 from a stale packet", "base": base, "through": through})
    assert late["isError"] and "wrap_begin again" in text_of(late)
    assert (data / "rolling.md").read_text() == EMPTY_ROLLING and sess.store.state()["last_wrap_seq"] == 0
    # an undo landing after the commit's base check and before its replace: the commit's re-read refuses it
    wrap(sess, "R1 again")
    base, through = begin(sess)
    orig = sess.store.commit_wrap
    def undo_first(*a, **k):
        assert main(["undo", "--data", str(data)]) == 0
        return orig(*a, **k)
    monkeypatch.setattr(sess.store, "commit_wrap", undo_first)
    out = call(sess, "wrap_commit", {"text": "R2", "base": base, "through": through})
    assert out["isError"] and "changed after wrap_begin" in text_of(out)
    assert (data / "rolling.md").read_text() == EMPTY_ROLLING and sess.store.state()["last_wrap_seq"] == 0
    monkeypatch.undo()
    capsys.readouterr()
    # the lock: an undo waits for a commit in progress, and a commit waits for an undo in progress
    wrap(sess, "R1 third time", log="three")
    results = {}
    with Store(data).wrap_lock():
        t = threading.Thread(target=lambda: results.setdefault("undo", main(["undo", "--data", str(data)])))
        t.start()
        t.join(0.3)
        assert t.is_alive() and (data / "rolling.md").read_text() == "R1 third time\n"
    t.join(5)
    assert results["undo"] == 0 and (data / "rolling.md").read_text() == EMPTY_ROLLING
    base, through = begin(sess)
    raw, rev = sess.store.rolling_bytes(), sess.store.state()["rev"]
    with Store(data).wrap_lock():
        t = threading.Thread(target=lambda: results.setdefault("commit", sess.store.commit_wrap("R4", through, raw, 0, rev)))
        t.start()
        t.join(0.3)
        assert t.is_alive() and (data / "rolling.md").read_text() == EMPTY_ROLLING
    t.join(5)
    assert (data / "rolling.md").read_text() == "R4\n" and base == wrap_base(sess.wrap_key, raw.decode(), through, 0, rev)


def test_a_wrap_begun_before_an_undo_that_left_the_text_alike_cannot_fold_the_reopened_entries(env, capsys):
    data, sess = env
    wrap(sess, "same", log="A")
    wrap(sess, "same", log="B")                         # this wrap leaves rolling.md byte for byte as it was
    call(sess, "log_work", {"text": "C"})
    base, through = begin(sess)                         # its packet holds C only
    assert run(capsys, "undo", "--data", str(data))[0] == 0
    assert [e["text"] for e in sess.store.since_wrap()] == ["B", "C"]
    stale = call(sess, "wrap_commit", {"text": "same plus C", "base": base, "through": through})
    assert stale["isError"] and "wrap_begin again" in text_of(stale)        # B was never shown to it: not marked folded
    assert [e["text"] for e in sess.store.since_wrap()] == ["B", "C"]
    wrap(sess, "same plus B and C")
    assert sess.store.since_wrap() == []


# --------------------------------------------- the revision: races between a commit and an undo
def undo_inside_commit(sess, data, monkeypatch):
    """Make the next commit_wrap run an undo first, as if the undo took the lock between the session's base check and the
    commit; returns a dict that gets the directory's snapshot just after that undo."""
    seen = {}
    orig = sess.store.commit_wrap
    def undo_first(*a, **k):
        assert main(["undo", "--data", str(data)]) == 0
        seen["after_undo"] = snapshot(data)
        return orig(*a, **k)
    monkeypatch.setattr(sess.store, "commit_wrap", undo_first)
    return seen


def test_1_a_commit_checked_before_an_undo_is_refused_under_the_lock(env, capsys, monkeypatch):
    data, sess = env
    wrap(sess, "same", log="A")
    wrap(sess, "same", log="B")                         # identical bytes: only the marker and the revision tell them apart
    call(sess, "log_work", {"text": "C"})
    base, through = begin(sess)                         # the packet holds C only, at marker 2
    undo_inside_commit(sess, data, monkeypatch)         # the undo moves the marker back to 1 after the base check
    out = call(sess, "wrap_commit", {"text": "same plus C", "base": base, "through": through})
    assert out["isError"] and "changed after wrap_begin" in text_of(out)
    assert sess.store.state()["last_wrap_seq"] == 1 and [e["text"] for e in sess.store.since_wrap()] == ["B", "C"]


def test_2_a_retried_commit_does_not_reinstall_the_rewrite_an_undo_took_out(env, capsys):
    data, sess = env
    wrap(sess, "R1", log="one")
    call(sess, "log_work", {"text": "two"})
    base, through = begin(sess)
    args = {"text": "R2, the bad rewrite", "base": base, "through": through}
    assert not call(sess, "wrap_commit", args).get("isError")
    assert run(capsys, "undo", "--data", str(data))[0] == 0      # same bytes and marker as when the packet was made
    retry = call(sess, "wrap_commit", args)                       # a client retrying after a lost reply
    assert retry["isError"] and "wrap_begin again" in text_of(retry)
    assert (data / "rolling.md").read_text() == "R1\n" and sess.store.state()["last_wrap_seq"] == 1


def test_3_undo_refuses_when_a_wrap_that_kept_the_marker_left_no_history(env, capsys, monkeypatch):
    data, sess = env
    wrap(sess, "A", log="a")                            # 0 -> 1
    def boom(*a, **k):
        raise OSError(28, "No space left on device")
    monkeypatch.setattr(sess.store, "keep_history", boom)
    wrap(sess, "B")                                     # no new entries: stays at 1, its history write fails
    monkeypatch.undo()
    before = snapshot(data)
    code, out = run(capsys, "undo", "--data", str(data))
    assert code == 1 and "a step is missing" in out and snapshot(data) == before
    assert (data / "rolling.md").read_text() == "B\n"


def test_4_a_late_commit_refused_after_an_undo_writes_nothing(env, capsys, monkeypatch):
    data, sess = env
    wrap(sess, "R1", log="one")
    wrap(sess, "R2", log="two")
    call(sess, "log_work", {"text": "three"})
    base, through = begin(sess)
    seen = undo_inside_commit(sess, data, monkeypatch)
    out = call(sess, "wrap_commit", {"text": "R3", "base": base, "through": through})
    assert out["isError"]
    after = snapshot(data)
    for name in ("receipts.jsonl",):                    # the session's own record of the call is the one write expected
        seen["after_undo"].pop(name), after.pop(name)
    assert after == seen["after_undo"] and (data / "rolling.prev.md").read_text() == "R1\n"


def test_5_undo_reads_the_worklog_before_it_changes_anything(env, capsys):
    data, sess = env
    wrap(sess, "R1", log="one")
    wrap(sess, "R2", log="two")
    if os.geteuid() == 0:
        pytest.skip("root reads a 000 file")
    before = snapshot(data)
    os.chmod(data / "worklog.jsonl", 0)
    try:
        code, out = run(capsys, "undo", "--data", str(data))
    finally:
        os.chmod(data / "worklog.jsonl", 0o600)
    assert code == 2 and snapshot(data) == before and (data / "rolling.md").read_text() == "R2\n"


def test_legacy_state_without_a_revision_still_wraps_and_undoes(env, capsys):
    data, sess = env
    for t in ("a", "b", "c"):
        call(sess, "log_work", {"text": t})
    (data / "state.json").write_text('{"last_wrap_seq": 2}\n')         # as the released version wrote it
    wrap(sess, "folded c")
    assert sess.store.state()["last_wrap_seq"] == 3
    assert run(capsys, "undo", "--data", str(data))[0] == 0
    assert sess.store.state()["last_wrap_seq"] == 2 and (data / "rolling.md").read_text() == EMPTY_ROLLING


# ------------------------------------------------------------------ check: one read, judged ages, plain refusals
def test_6_check_uses_the_one_marker_it_read(env, capsys, monkeypatch):
    data, sess = env
    wrap(sess, "R1", log="one")
    call(sess, "log_work", {"text": "two"})
    call(sess, "log_work", {"text": "three"})
    orig, calls = Store.state, []
    def state(self):
        st = orig(self)
        if self.root == data and not calls:             # a commit lands just after check's first read
            calls.append(1)
            (data / "state.json").write_text(json.dumps({**st, "last_wrap_seq": 3}))
        return st
    monkeypatch.setattr(Store, "state", state)
    code, out = run(capsys, "check", "--data", str(data))
    assert "through log entry 1" in out and "waiting: 2 log entries" in out


def test_7_an_unreadable_time_never_hides_an_old_entry_or_gives_ok(env, capsys):
    data, sess = env
    call(sess, "log_work", {"text": "garbled time"})
    call(sess, "log_work", {"text": "84 hours old"})
    old = time.strftime("%Y-%m-%dT%H:%M:%S%z", time.localtime(time.time() - 84 * 3600))
    path = data / "worklog.jsonl"
    rows = [json.loads(x) for x in path.read_text().splitlines()]
    rows[0]["at"], rows[1]["at"] = "yesterday-ish", old
    path.write_text("".join(json.dumps(r) + "\n" for r in rows))
    code, out = run(capsys, "check", "--data", str(data))
    assert code == 1 and "LATE" in out and "84.0 hours ago" in out
    rows[1]["at"] = time.strftime("%Y-%m-%dT%H:%M:%S%z")                # the readable one is fresh
    path.write_text("".join(json.dumps(r) + "\n" for r in rows))
    code, out = run(capsys, "check", "--data", str(data))
    assert code == 2 and "result: OK" not in out and "no readable time" in out


def test_8_check_refuses_a_directory_that_is_not_a_data_directory_or_lost_its_memory(env, tmp_path, capsys):
    other = tmp_path / "not-data"
    other.mkdir()
    code, out = run(capsys, "check", "--data", str(other))
    assert code == 2 and "not a harness-connector data directory" in out
    data, sess = env
    assert run(capsys, "check", "--data", str(data))[0] == 0         # freshly initialised, never wrapped
    wrap(sess, "R1", log="one")
    (data / "rolling.md").unlink()
    code, out = run(capsys, "check", "--data", str(data))
    assert code == 2 and "rolling.md is missing" in out


def test_9_check_says_when_a_memory_file_was_cut(env, capsys, monkeypatch):
    data, sess = env
    monkeypatch.setattr(check_mod, "CHECK_READ_BYTES", 64)
    (data / "rolling.prev.md").write_text("kept line one\n" * 20)
    (data / "rolling.md").write_text("kept line one\n" * 20)
    code, out = run(capsys, "check", "--data", str(data))
    assert "rolling.md is longer than 64 bytes" in out and "rolling.prev.md is longer than 64 bytes" in out
    assert "dropped: none" in out


# ------------------------------------------------------------------ round 3
def test_10_an_undo_stopped_before_rolling_md_leaves_the_only_copy_in_history(env, capsys, monkeypatch):
    """Three wraps, an undo, then a second undo stopped between the state write and the rolling.md write: the refused
    history entry is the only copy of the version being put back. Following the docstring's steps puts it back."""
    import harness_connector.store as store_mod
    data, sess = env
    for text in ("R1", "R2", "R3"):
        wrap(sess, text, log=text)
    assert run(capsys, "undo", "--data", str(data))[0] == 0                       # back to R2
    real = store_mod.install_file

    def stop_at_rolling(path, data_, *, replace):
        if path == sess.store.rolling_path:
            raise OSError(5, "stopped here", str(path))
        return real(path, data_, replace=replace)
    monkeypatch.setattr(store_mod, "install_file", stop_at_rolling)
    code, out = run(capsys, "undo", "--data", str(data))
    monkeypatch.setattr(store_mod, "install_file", real)
    assert code == 2 and "part-way" in out
    assert (data / "rolling.md").read_text() == "R2\n" and sess.store.state()["last_wrap_seq"] == 1
    holders = [p for p in data.rglob("*") if p.is_file() and p.read_bytes() == b"R1\n"]
    entry = [h for h in sess.store.history() if h.kind == "wrap"][-1]
    assert holders == [entry.path]                                                 # the only copy of R1
    code, out = run(capsys, "undo", "--data", str(data))
    assert code == 1 and entry.path.name in out and entry.path.exists()            # refused, entry untouched
    assert "earlier undo stopped" in out
    code, out = run(capsys, "check", "--data", str(data))                         # check must not call this fine
    assert code == 2 and entry.path.name in out and "undo stopped" in out
    # the documented steps: keep it, compare with rolling.md, keep a copy of rolling.md, put the entry's text in rolling.md
    assert (data / "rolling.md").read_bytes() != entry.path.read_bytes()
    (data.parent / "rolling.md.kept").write_bytes((data / "rolling.md").read_bytes())
    (data / "rolling.md").write_bytes(entry.path.read_bytes())
    assert [e["text"] for e in sess.store.since_wrap()] == ["R2", "R3"]           # the marker already matches R1
    assert run(capsys, "check", "--data", str(data))[0] == 0                       # put back by hand: fine again
    wrap(sess, "R1 plus R2 and R3")                                                 # and a wrap from there works
    assert sess.store.since_wrap() == [] and entry.path.read_text() == "R1\n"


def test_11_check_exit_2_on_a_directory_it_can_list_but_not_search(env, capsys):
    data, _ = env
    if os.geteuid() == 0:
        pytest.skip("root searches a 0600 directory")
    os.chmod(data, 0o600)
    try:
        code, out = run(capsys, "check", "--data", str(data))
    finally:
        os.chmod(data, 0o700)
    assert code == 2 and "CANNOT READ" in out and "cannot be searched" in out


def test_12_check_exit_2_when_a_recorded_wrap_has_no_backup(env, capsys):
    data, sess = env
    wrap(sess, "R1", log="one")
    (data / "rolling.prev.md").unlink()
    code, out = run(capsys, "check", "--data", str(data))
    assert code == 2 and "rolling.prev.md is missing" in out and "no wrap has replaced" not in out


def test_13_stale_base_refusals_name_an_undo_or_another_wrap(env, capsys):
    data, sess = env
    wrap(sess, "R1", log="one")
    call(sess, "log_work", {"text": "two"})
    base, through = begin(sess)
    assert run(capsys, "undo", "--data", str(data))[0] == 0                       # an undo in between
    out = text_of(call(sess, "wrap_commit", {"text": "R2", "base": base, "through": through}))
    assert "undo" in out and "another wrap" in out
    base, through = begin(sess)
    wrap(sess, "R2b")                                                               # another wrap, same through
    out = text_of(call(sess, "wrap_commit", {"text": "R3", "base": base, "through": through}))
    assert "REFUSED: base does not match" in out and "another wrap" in out
    base, through = begin(sess)
    wrap(sess, "R3b", log="three")                                                  # another wrap, further through
    out = text_of(call(sess, "wrap_commit", {"text": "R4", "base": base, "through": through}))
    assert "outside the log" in out and "Another wrap may have run" in out


def test_14_undo_on_a_full_history_never_drops_an_older_version(env, capsys, monkeypatch):
    import harness_connector.store as store_mod
    data, sess = env
    for i in range(HISTORY_KEEP + 1):
        wrap(sess, f"v{i}", log=f"e{i}")
    full = {h.path.name for h in sess.store.history()}
    assert len(full) == HISTORY_KEEP

    def no_state(path, text):
        raise OSError(28, "No space left on device", str(path))
    with monkeypatch.context() as m:
        m.setattr(store_mod, "atomic_write", no_state)
        assert run(capsys, "undo", "--data", str(data))[0] == 2
    assert full <= {h.path.name for h in sess.store.history()}                      # a failed undo removed nothing
    steps = 0
    while run(capsys, "undo", "--data", str(data))[0] == 0:
        steps += 1
    assert steps == HISTORY_KEEP - 1 and len(sess.store.history()) <= HISTORY_KEEP    # the failed undo's extra copy cost one
    assert (data / "rolling.md").read_text() == "v1\n"


def test_15_a_data_path_under_an_unsearchable_parent_is_exit_2(env, capsys):
    data, _ = env
    if os.geteuid() == 0:
        pytest.skip("root searches any directory")
    os.chmod(data.parent, 0)
    try:
        codes = [run(capsys, cmd, "--data", str(data))[0] for cmd in ("check", "undo")]
    finally:
        os.chmod(data.parent, 0o700)
    assert codes == [2, 2]


def test_16_a_wrap_after_an_undo_is_not_taken_for_a_stopped_undo(env, capsys):
    data, sess = env
    for text in ("R1", "R2"):
        wrap(sess, text, log=text)
    assert run(capsys, "undo", "--data", str(data))[0] == 0
    read_before = sess.store.state()                    # what a check beside the server had read when the next wrap landed
    wrap(sess, "R3")
    assert sess.store.stopped_undo(read_before) is None and sess.store.stopped_undo(sess.store.state()) is None
