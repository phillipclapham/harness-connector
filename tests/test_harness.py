"""The tests, by area: the consent gate, the wrap, the receipts, the tools, the HTTP front, a restart, and review carry."""
import http.client
import json
import os
import socket
import stat
import threading
import time
import urllib.error
import urllib.request

import pytest
from anneal_memory import remote as r

from harness_connector import gate
from harness_connector import store as store_mod
from harness_connector.serve import init_data_dir, main, make_harness_server
from harness_connector.session import (K_CAPS, K_INFO, K_VERSION, LEGACY_VERSIONS, MODERN, ORIENT_RECENT, HarnessSession,
                                       webhook_sender)
from harness_connector.store import Store, sha, wrap_base

CAPS = {"elicitation": {"form": {}}, "extensions": {}}


class Sent(list):
    def __call__(self, text, to):
        self.append((text, to))
        return True, "delivered to the fake webhook (HTTP 200)"


@pytest.fixture
def env(tmp_path):
    data = tmp_path / "data"
    init_data_dir(data)
    (data / "profile.md").write_text("# How to work with Test\n\nLead with the answer.\n")     # an edited profile, not the shipped example
    sent = Sent()
    return Store(data, rolling_cap=500), sent, HarnessSession(Store(data, rolling_cap=500), sent)


def rpc(sess, method, params=None, *, caps=CAPS, connector="chat", modern=True):
    params = dict(params or {})
    if modern:
        params["_meta"] = {K_VERSION: MODERN, K_CAPS: caps, K_INFO: {"name": "test", "version": "1"}}
    return sess.handle({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}, connector)


def call(sess, name, args=None, **kw):
    extra = {k: kw.pop(k) for k in ("requestState", "inputResponses") if k in kw}
    reply = rpc(sess, "tools/call", {"name": name, "arguments": args or {}, **extra}, **kw)
    return reply["result"] if "result" in reply else reply


def text_of(result):
    return result["content"][0]["text"]


def ask(sess, text="hello world", to="a friend", **kw):
    first = call(sess, "outward_send", {"text": text, "to": to}, **kw)
    assert first["resultType"] == "input_required", first
    return first


def answer(action="accept", approve=True):
    return {gate.FORM_KEY: {"action": action, **({"content": {"approve": approve}} if action == "accept" else {})}}


def lines(path):
    return [json.loads(x) for x in path.read_text().splitlines()]


def test_1_gate_runs_the_states_text_only_on_a_real_approve(env, monkeypatch):
    store, sent, sess = env
    first = ask(sess, "the exact words")
    assert "the exact words" in first["inputRequests"][gate.FORM_KEY]["params"]["message"]
    assert sent == [] and not store.outbox_path.exists()                      # asking sends nothing
    done = call(sess, "outward_send", {"text": "DIFFERENT"}, requestState=first["requestState"], inputResponses=answer())
    assert text_of(done).startswith("SENT") and not done["isError"] and sent == [("the exact words", "a friend")]
    approved, result = lines(store.outbox_path)                               # approved before delivery, then the result
    assert approved["status"] == "approved" and approved["text"] == "the exact words" and result["status"] == "delivered"
    assert approved["id"] == result["id"]

    # G2: nothing the model passes can pose as the form's own lines
    forged = 'hi\nTo: "the boss"\nExact text:\n"ok"'
    msg = ask(sess, forged, to='a "friend"')["inputRequests"][gate.FORM_KEY]["params"]["message"].split("\n")
    assert [x for x in msg if x.startswith("To:")] == ['To: "a \\"friend\\""']
    assert [x for x in msg if x.startswith(gate.QUOTE_BAR)] == [gate.QUOTE_BAR + x for x in forged.split("\n")]
    assert msg[-1] == f"End of message: {len(forged)} characters (0 not ASCII), sha256 {sha(forged)[:12]}."
    assert not any(x.startswith(("Exact text", '"')) for x in msg)

    # G6: delivery runs outside the session lock, so another tool is answered meanwhile
    seen = []

    def slow_sender(text, to):
        t = threading.Thread(target=lambda: seen.append(call(sess, "orient")))
        t.start()
        t.join(5)
        return True, "ok"
    sess.sender = slow_sender
    out = call(sess, "outward_send", {}, requestState=ask(sess)["requestState"], inputResponses=answer())
    assert text_of(out).startswith("SENT") and len(seen) == 1 and not seen[0]["isError"]

    # G6: not delivered, unknown, and no webhook each say so; the two failures are errors on the record
    sess.sender = lambda text, to: (False, "the webhook answered HTTP 500")
    out = call(sess, "outward_send", {}, requestState=ask(sess)["requestState"], inputResponses=answer())
    assert out["isError"] and text_of(out).startswith("NOT SENT") and lines(store.outbox_path)[-1]["status"] == "not_delivered"
    assert lines(store.receipts_path)[-1]["outcome"] == "error"

    def cut_off(text, to):
        raise http.client.IncompleteRead(b"")
    sess.sender = cut_off
    out = call(sess, "outward_send", {}, requestState=ask(sess)["requestState"], inputResponses=answer())
    assert out["isError"] and text_of(out).startswith("UNCONFIRMED") and "may have gone out" in text_of(out)
    assert lines(store.outbox_path)[-1]["status"] == "unknown" and lines(store.receipts_path)[-1]["outcome"] == "error"

    sess.sender = None
    out = call(sess, "outward_send", {}, requestState=ask(sess)["requestState"], inputResponses=answer())
    assert not out["isError"] and text_of(out).startswith("APPROVED") and "nothing left the server" in text_of(out)
    assert lines(store.outbox_path)[-1]["status"] == "approved"

    # G6/C: only a 4xx, a failed name lookup or a refused connection prove nothing was taken (False); 3xx, 5xx, timeouts,
    # resets and broken responses may come after the webhook received it (None)
    class Opener:
        def __init__(self, exc):
            self.exc = exc

        def open(self, req, timeout):
            raise self.exc
    for exc, want in ((urllib.error.HTTPError("https://hook.example", 404, "no", {}, None), False),
                      (urllib.error.HTTPError("https://hook.example", 500, "boom", {}, None), None),
                      (urllib.error.HTTPError("https://hook.example", 302, "moved", {}, None), None),
                      (urllib.error.URLError(ConnectionRefusedError()), False),
                      (urllib.error.URLError(socket.gaierror()), False),
                      (urllib.error.URLError(TimeoutError()), None), (urllib.error.URLError(ConnectionResetError()), None),
                      (http.client.BadStatusLine("garbage"), None), (http.client.IncompleteRead(b""), None), (TimeoutError(), None)):
        monkeypatch.setattr(urllib.request, "build_opener", lambda *a, exc=exc: Opener(exc))
        delivered, detail = webhook_sender("https://hook.example")("t", "")
        assert delivered is want and (want is not None or detail.startswith("outcome unknown")), exc

    # G6: an approved line that cannot be written means nothing is delivered
    sess.sender = sent
    state = ask(sess)["requestState"]
    monkeypatch.setattr(Store, "outbox", lambda self, rec: (_ for _ in ()).throw(OSError("disk full")))
    out = call(sess, "outward_send", {}, requestState=state, inputResponses=answer())
    assert out["isError"] and "nothing was sent" in text_of(out) and len(sent) == 1


def test_2_gate_refuses_everything_that_is_not_a_boolean_true(env):
    store, sent, sess = env
    for responses in (answer("decline"), answer("cancel"), answer("accept", False),
                      {gate.FORM_KEY: {"action": "accept", "content": {"approve": "true"}}},
                      {gate.FORM_KEY: {"action": "accept", "content": {"approve": 1}}}, {}, None, {gate.FORM_KEY: {"action": "reject"}}):
        state = ask(sess)["requestState"]
        out = call(sess, "outward_send", {}, requestState=state, **({"inputResponses": responses} if responses is not None else {}))
        assert not text_of(out).startswith("SENT") and "used up" in text_of(out), responses
        # F: whatever the answer was, the form is spent: the SAME state cannot then be approved
        again = call(sess, "outward_send", {}, requestState=state, inputResponses=answer())
        assert again["isError"] and "already answered" in text_of(again), responses
    assert sent == []

    # G1: characters the form would not show are refused before anything is asked
    hidden = [("\U000E0041" * 43, "x"), ("pay ​me", "x"), ("a b", "x"), ("a\rb", "x"), ("a\tb", "x"), ("ab", "x"),
              ("ok", "a\nb"), ("ok", "a\tb"), ("ok", "x‮y"), ("ok", " ")]
    # A: an allowlist, so invisible characters whose category looks harmless are refused too
    smuggled = "hi" + "".join(chr(0xFE01 + i % 14) for i in range(200))               # selectors U+FE01..FE0E after text
    hidden += [(smuggled, "x"), ("a\U000E0100", "x"), ("a\u034fb", "x"), ("a\u3164b", "x"), ("a\u2800b", "x"),
               ("a\u00a0b", "x"), ("ok", "a\u3000b"), ("e\u0301\u0301\u0301\u0301", "x"), ("\u0301a", "x"),
               ("e\u0301\ufe0f", "x"), ("a\ufe0f", "x"), ("1\ufe0f", "x"), ("\u00e9\ufe0f", "x"), ("\u2764\ufe0f", "x"),
               ("\u00a6\ufe0f", "x"), ("\u2764\ufe0f\ufe0f", "x")]
    for text, to in hidden:
        out = call(sess, "outward_send", {"text": text, "to": to})
        assert out["isError"] and "requestState" not in out and "inputRequests" not in out, (text, to)
    assert "U+FE01, U+FE02" in text_of(call(sess, "outward_send", {"text": smuggled}))  # the first offending code points
    assert ask(sess, "line one\nline two")["resultType"] == "input_required"        # a newline is fine in text
    for fine in ("\u2764 love", "cafe\u0301", "e\u0301\u0301\u0301"):  # up to 3 marks after a base
        ask(sess, fine)
    assert ask(sess, "cafe\u0301")["inputRequests"][gate.FORM_KEY]["params"]["message"].endswith(
        "5 characters (1 not ASCII), sha256 " + sha("cafe\u0301")[:12] + ".")
    # A: the Mongolian free variation selectors (Mn, render as nothing) are refused after text
    for cp in (0x180B, 0x180C, 0x180D, 0x180F):
        out = call(sess, "outward_send", {"text": "hi" + chr(cp) * 3})
        assert out.get("isError") and "inputRequests" not in out and f"U+{cp:04X}" in text_of(out), hex(cp)
    # A: every character in _INVISIBLE is refused one after a base, including U+FE0F (it is allowed only after a symbol or keycap base)
    assert [hex(cp) for cp in sorted(gate._INVISIBLE) if not gate.hidden_chars("a" + chr(cp))] == []
    # A: the retry holds the verified state's text to today's rules: a state signed when U+180B passed sends nothing,
    # writes no outbox line, and is spent
    old = gate.make_state(sess.form_key, tool="outward_send", principal="chat", text="hi\u180b", to="")
    out = call(sess, "outward_send", {}, requestState=old, inputResponses=answer())
    assert out["isError"] and "Nothing was sent" in text_of(out) and not store.outbox_path.exists()
    assert "already answered" in text_of(call(sess, "outward_send", {}, requestState=old, inputResponses=answer()))
    assert sent == []


def test_3_a_state_is_single_use_and_bound_to_its_connector_and_expiry(env, monkeypatch):
    store, sent, sess = env
    state = ask(sess)["requestState"]
    ok = call(sess, "outward_send", {}, requestState=state, inputResponses=answer())
    assert "SENT" in text_of(ok) and len(sent) == 1
    replay = call(sess, "outward_send", {}, requestState=state, inputResponses=answer())
    assert replay["isError"] and "already answered" in text_of(replay) and len(sent) == 1
    fresh = ask(sess)["requestState"]
    body, mac = fresh.split(".")
    abc = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
    spare_bit = mac[:-1] + abc[abc.index(mac[-1]) ^ 1]                     # same bytes, non-canonical spelling
    for bad in (body + "." + mac[::-1], body + "x." + mac, "", "nodot", body + "." + mac + "!!!", body + "." + spare_bit,
                body + "!." + mac, body + "." + mac + "="):
        assert call(sess, "outward_send", {}, requestState=bad, inputResponses=answer())["isError"], bad
    assert call(sess, "outward_send", {}, requestState=fresh, inputResponses=answer(), connector="another")["isError"]
    old = gate.make_state(sess.form_key, tool="outward_send", principal="chat", text="x", to="", now=time.time() - 3600)
    assert call(sess, "outward_send", {}, requestState=old, inputResponses=answer())["isError"]
    assert len(sent) == 1

    # G4: a full-size non-ASCII send fits its state (it did not when the state escaped to ASCII)
    big = ask(sess, "é" * 2000, to="é" * 100)
    assert len(big["requestState"]) <= gate.MAX_STATE_BYTES
    assert text_of(call(sess, "outward_send", {}, requestState=big["requestState"], inputResponses=answer())).startswith("SENT")
    assert len(sent) == 2

    # G5: a torn last line in consumed.jsonl must not swallow the next nonce (a replay would send twice)
    store.consumed_path.write_bytes(store.consumed_path.read_bytes() + b"abc")
    state = ask(sess)["requestState"]
    assert text_of(call(sess, "outward_send", {}, requestState=state, inputResponses=answer())).startswith("SENT")
    assert "already answered" in text_of(call(sess, "outward_send", {}, requestState=state, inputResponses=answer()))
    assert len(sent) == 3

    # G4: a state over the cap is refused when asking, before the user sees a form
    monkeypatch.setattr(gate, "MAX_STATE_BYTES", 100)
    over = call(sess, "outward_send", {"text": "hello"})
    assert over["isError"] and "inputRequests" not in over and "too large" in text_of(over)


def test_4_no_form_no_send_when_the_client_cannot_show_one(env):
    store, sent, sess = env
    no_form = call(sess, "outward_send", {"text": "x"}, caps={"extensions": {}})
    legacy = call(sess, "outward_send", {"text": "x"}, modern=False)
    url_only = call(sess, "outward_send", {"text": "x"}, caps={"elicitation": {"url": {}}})
    for res in (no_form, legacy, url_only):
        assert res["isError"] and res.get("resultType") != "input_required" and "inputRequests" not in res
        assert "nothing was sent" in text_of(res)
    assert ask(sess, caps={"elicitation": {}})["resultType"] == "input_required"     # empty means form only

    # G3: a retry from a client without form support, or from the older era, refuses and leaves the nonce unspent
    state = ask(sess)["requestState"]
    for kw in ({"caps": {"extensions": {}}}, {"caps": {"elicitation": {"url": {}}}}, {"modern": False}):
        res = call(sess, "outward_send", {}, requestState=state, inputResponses=answer(), **kw)
        assert res["isError"] and "nothing was sent" in text_of(res), kw
    assert sent == [] and not store.consumed_path.exists()
    assert text_of(call(sess, "outward_send", {}, requestState=state, inputResponses=answer())).startswith("SENT")


def test_4b_an_approval_binds_the_forms_text_and_destination_not_the_retrys_arguments(env):
    """The approval form shows one text and one destination. A retry whose arguments name another text and another
    destination is still approved, with a newer form pending, and what is sent and what the outbox records are the form's, never the retry's."""
    store, sent, sess = env
    first = ask(sess, "Second draft for Sam.", to="Sam")
    second = ask(sess, "Third draft for Bob.", to="Bob")   # a newer form is pending: the retry binds to first's state, not the latest
    assert first["requestState"] != second["requestState"]
    shown = first["inputRequests"][gate.FORM_KEY]["params"]["message"]
    assert "Second draft for Sam." in shown and 'To: "Sam"' in shown
    done = call(sess, "outward_send", {"text": "SOMETHING ELSE", "to": "the boss"},
                requestState=first["requestState"], inputResponses=answer())
    reply = text_of(done)
    assert reply.startswith("SENT") and not done["isError"]
    assert "SOMETHING ELSE" not in reply and "the boss" not in reply
    assert sent == [("Second draft for Sam.", "Sam")]
    approved, result = lines(store.outbox_path)
    assert (approved["text"], approved["to"]) == ("Second draft for Sam.", "Sam") and result["status"] == "delivered"
    assert "SOMETHING ELSE" not in store.outbox_path.read_text() and "the boss" not in store.outbox_path.read_text()


def test_4c_a_retry_that_omits_its_arguments_still_sends_only_the_forms_own_text(env):
    """A retry with no `to` and no `text` while a newer form is pending binds to the approved form's state: the newer form's text never reaches the outbox."""
    store, sent, sess = env
    first = ask(sess, "Second draft for Sam.", to="Sam")
    ask(sess, "Third draft for Bob.", to="Bob")
    done = call(sess, "outward_send", {}, requestState=first["requestState"], inputResponses=answer())
    assert text_of(done).startswith("SENT") and not done["isError"]
    assert sent == [("Second draft for Sam.", "Sam")]
    assert "Third draft for Bob." not in store.outbox_path.read_text() and "Bob" not in store.outbox_path.read_text()


def test_7b_a_cut_dict_key_and_a_cut_dict_are_marked_like_a_cut_string():
    cut = store_mod.cut_args({"k" * 100: 1})
    assert len(cut) == 1 and "[cut, 100 chars]" in next(iter(cut))
    wide = store_mod.cut_args({f"k{i}": i for i in range(45)})
    assert len(wide) == 41 and any("[cut, 5 more" in k for k in wide)


def test_7b_two_keys_that_cut_alike_stay_two_entries():
    cut = store_mod.cut_args({"a" * 80 + "x": 1, "a" * 80 + "y": 2, "k" * 5: 3})
    assert len(cut) == 3 and sorted(cut.values()) == [1, 2, 3]


def test_7b_the_cut_boundaries_are_exact_and_the_result_receipts_detail_is_marked(env):
    store, sent, sess = env
    assert store_mod.cut_args({f"k{i}": i for i in range(40)}) == {f"k{i}": i for i in range(40)}
    assert list(store_mod.cut_args({"a" * 80: 1})) == ["a" * 80]
    assert "[cut, 81 chars]" in next(iter(store_mod.cut_args({"a" * 81: 1})))
    call(sess, "log_work", {"text": "x" * 5000})            # refused or not, the reply text is short; force a long reply with orient on a long profile
    store.profile_path.write_text("p" * 3000)
    call(sess, "orient")
    detail = [x for x in lines(store.receipts_path) if x["type"] == "result"][-1]["detail"]
    assert len(detail) > 120 and detail.endswith(" chars]") and "...[cut, " in detail


def test_7c_a_list_sliced_past_40_items_is_marked():
    cut = store_mod.cut_args(list(range(45)))
    assert len(cut) == 41 and "[cut, 5 more" in cut[-1]
    assert store_mod.cut_args(list(range(40))) == list(range(40))


def test_5_wrap_commit_checks_base_cap_and_the_log_range(env):
    store, sent, sess = env
    call(sess, "log_work", {"text": "decided X", "kind": "decision"})
    packet = text_of(call(sess, "wrap_begin"))
    base = packet.split("base: ")[1].split("\n")[0]
    through = int(packet.split("through: ")[1].split("\n")[0])
    assert through == 1 and "decided X" in packet and base == wrap_base(sess.wrap_key, store.rolling(), 1, 0, 0)
    assert base != sha(store.rolling() + "\0" + "1")                                                             # G: keyed, not a bare hash
    assert call(sess, "wrap_commit", {"text": "new", "base": "0" * 64, "through": through})["isError"]            # stale base
    assert call(sess, "wrap_commit", {"text": "z" * 501, "base": base, "through": through})["isError"]           # over the cap
    assert call(sess, "wrap_commit", {"text": "z" * 500, "base": base, "through": through})["isError"]           # G: cap+1 once stored
    beyond = call(sess, "wrap_commit", {"text": "new", "base": wrap_base(sess.wrap_key, store.rolling(), 99, 0, 0), "through": 99})
    assert beyond["isError"] and "outside the log" in text_of(beyond)                                             # beyond the log
    assert call(sess, "wrap_commit", {"text": "new", "base": base, "through": 0})["isError"]                     # not the packet's through
    assert call(sess, "wrap_commit", {"text": "  ", "base": base, "through": through})["isError"]
    before = store.rolling()
    ok = call(sess, "wrap_commit", {"text": "folded: X decided\n\n", "base": base, "through": through})
    assert not ok.get("isError") and store.rolling_path.read_text() == "folded: X decided\n"                    # G: exactly one newline
    assert store.prev_path.read_text() == before and store.state()["last_wrap_seq"] == 1
    assert call(sess, "wrap_commit", {"text": "again", "base": base, "through": through})["isError"]            # base moved on


def test_6_entries_logged_after_wrap_begin_stay_unwrapped(env):
    store, sent, sess = env
    call(sess, "log_work", {"text": "first"})
    packet = text_of(call(sess, "wrap_begin"))
    base = packet.split("base: ")[1].split("\n")[0]
    through = int(packet.split("through: ")[1].split("\n")[0])
    call(sess, "log_work", {"text": "second, logged mid-wrap"})
    stretched = call(sess, "wrap_commit", {"text": "summary of first", "base": base, "through": through + 1})
    assert stretched["isError"] and "wrap_begin" in text_of(stretched)          # C1: through cannot reach past the packet
    assert [e["text"] for e in store.since_wrap()] == ["first", "second, logged mid-wrap"]
    call(sess, "wrap_commit", {"text": "summary of first", "base": base, "through": through})
    assert [e["text"] for e in store.since_wrap()] == ["second, logged mid-wrap"]
    assert "second, logged mid-wrap" in text_of(call(sess, "wrap_begin"))


def test_7_every_call_is_on_the_record_and_a_failed_receipt_stops_the_send(env, monkeypatch):
    store, sent, sess = env
    call(sess, "log_work", {"text": "a note", "kind": "note"})
    recs = lines(store.receipts_path)
    assert [x["type"] for x in recs] == ["call", "result"]
    assert recs[0]["tool"] == "log_work" and recs[0]["arguments"] == {"text": "a note", "kind": "note"} and recs[1]["outcome"] == "ok"
    assert recs[0]["id"] == recs[1]["id"] and len(recs[0]["id"]) == 32 and int(recs[0]["id"], 16) >= 0   # C4: calls pair

    # C4: null arguments are no arguments; a notification gets no reply, even with bad params
    assert not rpc(sess, "tools/call", {"name": "orient", "arguments": None})["result"]["isError"]
    assert sess.handle({"jsonrpc": "2.0", "method": "tools/call", "params": "not an object"}, "chat") is None

    # C3: a lone surrogate is refused before any receipt, and a receipt that cannot encode is a refusal, not a crash
    n = len(lines(store.receipts_path))
    bad = call(sess, "log_work", {"text": "\ud800"})
    assert bad["isError"] and "cannot be stored" in text_of(bad) and len(lines(store.receipts_path)) == n
    odd_client = sess.handle({"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": {"name": "orient", "arguments": {},
                              "_meta": {K_VERSION: MODERN, K_CAPS: CAPS, K_INFO: {"name": "\ud800", "version": "1"}}}}, "chat")
    assert odd_client["result"]["isError"] and "nothing ran" in text_of(odd_client["result"])

    # G: an argument nested within the encoder's reach (200 levels) is stored cut at the receipt's depth cap, marked
    nested = "x"
    for _ in range(200):
        nested = [nested]
    assert call(sess, "log_work", {"text": nested})["isError"]                        # not a string: log_work refuses it
    assert "nested too deep" in json.dumps(lines(store.receipts_path)[-2]["arguments"])
    # G: one far past any encoder's recursion guard (3.13 encodes 5000 levels and refuses 10000) comes back as a refusal,
    # never an exception, and no receipt is written for it
    n = len(lines(store.receipts_path))
    deep = "x"
    for _ in range(100_000):
        deep = [deep]
    out = call(sess, "log_work", {"text": deep})
    assert out["isError"] and "cannot be stored" in text_of(out) and len(lines(store.receipts_path)) == n

    state = ask(sess)["requestState"]
    monkeypatch.setattr(Store, "receipt", lambda self, rec: (_ for _ in ()).throw(OSError("disk full")))
    out = call(sess, "outward_send", {}, requestState=state, inputResponses=answer())
    assert out["isError"] and "nothing ran" in text_of(out) and sent == []
    assert call(sess, "log_work", {"text": "x"})["isError"]
    assert call(sess, "orient")["isError"]    # even a read: no receipt, no call


def test_8_orient_serves_profile_rolling_and_log_and_log_work_validates(env):
    store, sent, sess = env
    assert call(sess, "log_work", {"text": "t", "kind": "gossip"})["isError"]
    assert call(sess, "log_work", {"text": "x" * 2001})["isError"]
    assert call(sess, "log_work", {"text": "  "})["isError"]
    call(sess, "log_work", {"text": "remember the tax column", "kind": "open"})
    out = text_of(call(sess, "orient"))
    assert "## Profile" in out and "How to work with" in out and "no wrap has run yet" in out
    assert "[open] remember the tax column" in out and "left out" not in out
    assert rpc(sess, "tools/call", {"name": "nope", "arguments": {}})["error"]["code"] == -32602

    # C5: orient says how many entries it left out
    for i in range(ORIENT_RECENT + 1):
        call(sess, "log_work", {"text": f"entry {i}"})
    assert "2 older entries since the last wrap are left out" in text_of(call(sess, "orient"))

    # C2: a worklog moved aside cannot make new entries fall at or below the wrap marker
    store.worklog_path.rename(store.worklog_path.with_name("worklog.old"))
    store.state_path.write_text(json.dumps({"last_wrap_seq": 50}))
    assert text_of(call(sess, "log_work", {"text": "after the reset"})) == "Logged as entry 51."
    assert [e["text"] for e in store.since_wrap()] == ["after the reset"]
    # C2/G5: a torn tail neither swallows the next entry nor has its seq reused
    with open(store.worklog_path, "ab") as fh:
        fh.write(b'{"seq":52,"at":"2026-11-')
    assert text_of(call(sess, "log_work", {"text": "after the tear"})) == "Logged as entry 53."
    assert [e["text"] for e in store.since_wrap()] == ["after the reset", "after the tear"]

    # E: an unreadable profile is a one-line placeholder, in orient and the resource read alike
    store.profile_path.unlink()
    store.profile_path.mkdir()
    out = call(sess, "orient")
    assert not out["isError"] and "profile.md could not be read" in text_of(out)
    assert "could not be read" in rpc(sess, "resources/read", {"uri": "harness://profile"})["result"]["contents"][0]["text"]
    # E: an unreadable rolling.md is a one-line placeholder too
    store.rolling_path.unlink()
    store.rolling_path.mkdir()
    out = call(sess, "orient")
    assert not out["isError"] and "rolling.md could not be read" in text_of(out)
    store.rolling_path.rmdir()
    # E: a directory where rolling.md should be stops a wrap with the reason (not the generic failure text)
    store.rolling_path.mkdir()
    for tool_name, tool_args in (("wrap_begin", {}), ("wrap_commit", {"text": "x", "base": "b", "through": store.top_seq()})):
        refused = call(sess, tool_name, tool_args)
        assert refused["isError"] and "rolling.md could not be read" in text_of(refused), tool_name
    store.rolling_path.rmdir()
    # E: an oversized rolling.md shows its start and a cut note in orient, and a wrap refuses it whole (nothing is shown that
    # was not signed, nothing signed that was not shown); it is never changed
    store.rolling_path.write_text("r" * 5000)
    assert f"[cut: rolling.md is longer than {store_mod.ROLLING_READ_FACTOR * store.rolling_cap} bytes" in text_of(call(sess, "orient"))
    big = call(sess, "wrap_begin")
    assert big["isError"] and "longer than the" in text_of(big) and store.rolling_path.read_text() == "r" * 5000
    # E: the base covers the file as read once: a change after wrap_begin refuses the commit; the old file then still commits
    store.rolling_path.write_text("r" * 3000)
    packet = text_of(call(sess, "wrap_begin"))
    base, through = packet.split("base: ")[1].split("\n")[0], int(packet.split("through: ")[1].split("\n")[0])
    store.rolling_path.write_text("r" * 2999 + "s")
    assert "base does not match" in text_of(call(sess, "wrap_commit", {"text": "short", "base": base, "through": through}))
    store.rolling_path.write_text("r" * 3000)
    assert not call(sess, "wrap_commit", {"text": "short", "base": base, "through": through})["isError"]
    assert store.prev_path.read_text() == "r" * 3000
    # G: a bool or negative wrap marker is damage, not a place to resume from
    for bad in (True, -1):
        store.state_path.write_text(json.dumps({"last_wrap_seq": bad}))
        assert call(sess, "log_work", {"text": "x"})["isError"], bad


def test_8c_a_crlf_install_still_recognises_its_own_seed(tmp_path, monkeypatch):
    from harness_connector import store as store_module
    crlf = store_module.EXAMPLE_PROFILE.replace(b"\r\n", b"\n").replace(b"\n", b"\r\n")      # what a CRLF checkout ships and seeds
    monkeypatch.setattr(store_module, "EXAMPLE_PROFILE", crlf)
    (tmp_path / "profile.md").write_bytes(crlf)
    assert "profile not set up" in Store(tmp_path, rolling_cap=500).profile()


def test_8b_a_profile_still_the_shipped_example_is_not_served_as_the_users(tmp_path):
    data = tmp_path / "data"
    init_data_dir(data)
    sess = HarnessSession(Store(data, rolling_cap=500), Sent())
    out = text_of(call(sess, "orient"))
    assert "profile not set up" in out and "How to work with" not in out and "<your name>" not in out
    assert "profile not set up" in rpc(sess, "resources/read", {"uri": "harness://profile"})["result"]["contents"][0]["text"]
    (data / "profile.md").write_bytes((data / "profile.md").read_bytes().replace(b"\r\n", b"\n").replace(b"\n", b"\r\n"))      # a CRLF copy of the example is still the example
    assert "profile not set up" in text_of(call(sess, "orient"))
    (data / "profile.md").write_text("# How to work with Test\n\nLead with the answer.\n")
    out = text_of(call(sess, "orient"))
    assert "profile not set up" not in out and "Lead with the answer." in out
    # the skill listing is the wrap_skill.md frontmatter, and the packet tells the chat what to do next
    assert rpc(sess, "skills/list")["result"]["skills"][0]["frontmatter"]["description"].startswith("Wrap up a work session.")
    assert "wrap_commit" in text_of(call(sess, "wrap_begin")) and "log_work" in text_of(call(sess, "wrap_begin"))


def test_9_the_http_front_serves_both_eras_and_demands_a_token(tmp_path):
    data = tmp_path / "d"
    init_data_dir(data)
    tokens = tmp_path / "tokens"
    token = r.token_add(tokens, "chat")
    httpd = make_harness_server(data, tokens, "127.0.0.1", 0, None)
    threading.Thread(target=httpd.serve_forever, daemon=True).start()
    url = f"http://127.0.0.1:{httpd.server_address[1]}/mcp"

    def post(method, params=None, bearer=token, modern=True, header=None, omit_header=False, extra_headers=None, drop=()):
        params = dict(params or {})
        if modern:
            params["_meta"] = {K_VERSION: MODERN, K_CAPS: CAPS}
        header = header or (MODERN if modern else "2025-06-18")
        headers = {"Authorization": f"Bearer {bearer}", "Content-Type": "application/json",
                   "Accept": "application/json, text/event-stream", "MCP-Protocol-Version": header}
        if omit_header:
            del headers["MCP-Protocol-Version"]
        if modern:
            headers["Mcp-Method"] = method
            if method in ("tools/call", "resources/read"):
                headers["Mcp-Name"] = params.get("name") or params.get("uri")
        headers.update(extra_headers or {})
        for d in drop:
            headers.pop(d, None)
        req = urllib.request.Request(url, method="POST", data=json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}).encode(),
                                     headers=headers)
        try:
            body = urllib.request.urlopen(req, timeout=10).read().decode()
        except urllib.error.HTTPError as e:
            return e.code if e.code in (401,) else (e.code, json.loads(e.read()))
        if "data:" in body:
            body = [x[5:].strip() for x in body.splitlines() if x.startswith("data:")][0]
        reply = json.loads(body)
        return reply.get("result", reply)
    try:
        # G: init leaves an existing directory's mode alone and seeds 0600 files; a rolling cap below 1 is an argument error
        home = tmp_path / "home"
        home.mkdir()
        os.chmod(home, 0o755)
        init_data_dir(home)
        assert stat.S_IMODE(home.stat().st_mode) == 0o755 and stat.S_IMODE((home / "profile.md").stat().st_mode) == 0o600
        with pytest.raises(SystemExit):
            main(["serve", "--data", str(tmp_path / "absent"), "--token-file", str(tokens), "--rolling-cap", "199"])
        # D: a modern request whose MCP-Protocol-Version header differs from its _meta version is refused, and nothing runs
        n = len(lines(data / "receipts.jsonl")) if (data / "receipts.jsonl").exists() else 0
        wrong = post("tools/call", {"name": "orient", "arguments": {}}, header="2025-06-18")
        assert wrong["error"]["code"] == -32022 and wrong["error"]["message"] == "Protocol version header does not match _meta"
        assert wrong["error"]["data"] == {"supported": [MODERN], "requested": "2025-06-18"}
        missing = post("tools/call", {"name": "orient", "arguments": {}}, omit_header=True)   # D: no header is refused too
        assert missing["error"]["code"] == -32022 and missing["error"]["data"] == {"supported": [MODERN], "requested": None}
        assert (len(lines(data / "receipts.jsonl")) if (data / "receipts.jsonl").exists() else 0) == n
        assert not post("tools/call", {"name": "orient", "arguments": {}})["isError"]          # the matching header works
        assert post("tools/list", bearer="wrong") == 401
        # routing headers over the wire: a mismatch or a missing one is HTTP 400 + -32020 and nothing runs
        for kw in ({"extra_headers": {"Mcp-Method": "tools/list"}}, {"extra_headers": {"Mcp-Name": "log_work"}},
                   {"drop": ("Mcp-Method",)}, {"drop": ("Mcp-Name",)}):
            code, body = post("tools/call", {"name": "orient", "arguments": {}}, **kw)
            assert code == 400 and body["error"]["code"] == -32020, kw
        import base64
        assert not post("tools/call", {"name": "orient", "arguments": {}},
                        extra_headers={"Mcp-Name": "=?base64?" + base64.b64encode(b"orient").decode() + "?="})["isError"]
        assert post("tools/call", {"name": "orient", "arguments": {}}, extra_headers={"Mcp-Name": "=?base64?!!?="})[0] == 400
        assert SKILLS in post("server/discover")["capabilities"]["extensions"]
        skills = post("skills/list")["skills"]
        assert [s["frontmatter"]["name"] for s in skills] == ["wrap"]
        assert "wrap_begin" in post("resources/read", {"uri": skills[0]["uri"]})["contents"][0]["text"]
        assert "profile not set up" in post("resources/read", {"uri": "harness://profile"})["contents"][0]["text"]
        assert len(post("tools/list")["tools"]) == 5
        init = post("initialize", {"protocolVersion": "2025-06-18", "capabilities": {}}, modern=False)
        assert init["serverInfo"]["name"] == "harness-connector" and init["protocolVersion"] == "2025-06-18"
        # C4: the legacy handshake never negotiates the modern version, though the header check now accepts it
        assert MODERN in r.SUPPORTED_PROTOCOL_VERSIONS
        assert post("initialize", {"protocolVersion": MODERN, "capabilities": {}}, modern=False)["protocolVersion"] in LEGACY_VERSIONS
        assert "nothing was sent" in post("tools/call", {"name": "outward_send", "arguments": {"text": "x"}}, modern=False)["content"][0]["text"]
        # the two round trips of the approval form, end to end through the real handler
        first = post("tools/call", {"name": "outward_send", "arguments": {"text": "over the wire", "to": "a friend"}})
        assert first["resultType"] == "input_required" and gate.FORM_KEY in first["inputRequests"]
        done = post("tools/call", {"name": "outward_send", "arguments": {"text": "over the wire", "to": "a friend"},
                                   "requestState": first["requestState"], "inputResponses": answer()})
        assert done["resultType"] == "complete" and not done["isError"] and done["content"][0]["text"].startswith("APPROVED")
        assert lines(data / "outbox.jsonl")[-1]["text"] == "over the wire"
    finally:
        httpd.shutdown()
        httpd.server_close()


SKILLS = "io.modelcontextprotocol/skills"


def test_10_a_pending_form_survives_a_restart_of_the_server(env, tmp_path, monkeypatch):
    store, sent, sess = env
    state = ask(sess)["requestState"]
    again = HarnessSession(Store(store.root), sent)          # a new process reads the same key file
    out = call(again, "outward_send", {}, requestState=state, inputResponses=answer())
    assert "SENT" in text_of(out) and len(sent) == 1

    # G5: a short key file (a crash remnant) is replaced whole, not a reason to fail forever
    other = tmp_path / "other"
    init_data_dir(other)
    (other / ".state_key").write_bytes(b"short")
    fixed = HarnessSession(Store(other), sent)
    assert len(fixed.key) == gate.KEY_BYTES and (other / ".state_key").read_bytes() == fixed.key

    # G5: appends loop over short writes, and a write that makes no progress is a failure, not a torn line
    real_write = os.write
    with monkeypatch.context() as m:
        m.setattr(os, "write", lambda fd, data: real_write(fd, bytes(data[:3])))
        call(sess, "log_work", {"text": "written three bytes at a time"})
    assert store.worklog()[-1]["text"] == "written three bytes at a time"
    with monkeypatch.context() as m:
        m.setattr(os, "write", lambda fd, data: 0)
        stuck = call(sess, "log_work", {"text": "never lands"})
    assert stuck["isError"] and "never lands" not in store.worklog_path.read_text()

    # B: an append that creates its file fsyncs the directory first, then the file; one to an existing file does not sync
    # the directory; no bare os.fsync is left
    synced = []
    with monkeypatch.context() as m:
        m.setattr(store_mod, "full_fsync", lambda fd: synced.append("dir" if stat.S_ISDIR(os.fstat(fd).st_mode) else "file"))
        m.setattr(os, "fsync", lambda fd: (_ for _ in ()).throw(AssertionError("a bare os.fsync")))
        store_mod.append_bytes(tmp_path / "fresh.jsonl", b"one\n")
        assert synced == ["dir", "file"]
        store_mod.append_bytes(tmp_path / "fresh.jsonl", b"two\n")
        assert synced == ["dir", "file", "file"]
        store_mod.install_file(tmp_path / "whole", b"x", replace=True)
        assert synced[3:] == ["file", "dir"]
        # B: a creating append whose write fails has already synced the directory entry
        real_write_all, fails = store_mod.write_all, [OSError("disk full")]

        def write_fails_once(fd, data):
            if fails:
                raise fails.pop()
            real_write_all(fd, data)
        m.setattr(store_mod, "write_all", write_fails_once)
        del synced[:]
        with pytest.raises(OSError):
            store_mod.append_bytes(tmp_path / "torn.jsonl", b"one\n")
        assert synced == ["dir"]
        # B: the file the failed call left is empty, so the next append syncs the directory again before its own bytes
        store_mod.append_bytes(tmp_path / "torn.jsonl", b"one\n")
        assert synced == ["dir", "dir", "file"] and (tmp_path / "torn.jsonl").read_bytes() == b"one\n"
    # B: on macOS the helper tries F_FULLFSYNC and falls back to os.fsync when that fails
    fell_back = []
    with monkeypatch.context() as m:
        m.setattr(store_mod.sys, "platform", "darwin")
        m.setattr(store_mod.fcntl, "fcntl", lambda *a: (_ for _ in ()).throw(OSError("not supported here")))
        m.setattr(os, "fsync", fell_back.append)
        fd = os.open(tmp_path / "fresh.jsonl", os.O_RDONLY)
        try:
            store_mod.full_fsync(fd)
        finally:
            os.close(fd)
    assert fell_back == [fd]

    # E: a temp file left at the installer's temp name cannot carry its mode onto the installed file
    target = tmp_path / "target"
    leftover = target.with_name(f"target.{os.getpid()}.tmp")
    leftover.write_bytes(b"old")
    os.chmod(leftover, 0o644)
    store_mod.install_file(target, b"new", replace=True)
    assert stat.S_IMODE(target.stat().st_mode) == 0o600 and target.read_bytes() == b"new"


def test_11_review_carry_routing_headers_subkeys_wrap_race_408(env, tmp_path, monkeypatch):
    store, sent, sess = env
    # Mcp-Method / Mcp-Name (spec 2026-07-28): required on a modern request and equal to the body; nothing runs otherwise
    hdr = {"m": None, "n": None}
    routed = HarnessSession(Store(tmp_path / "data", rolling_cap=500), sent, routing_headers=lambda: (hdr["m"], hdr["n"]))
    n = len(lines(routed.store.receipts_path)) if routed.store.receipts_path.exists() else 0
    orient = {"name": "orient", "arguments": {}}
    for m, nm in (("tools/list", "orient"), ("tools/call", "log_work"), (None, "orient"), ("tools/call", None),
                  ("tools/call", "=?base64?!!?=")):
        hdr.update(m=m, n=nm)
        assert rpc(routed, "tools/call", orient)["error"]["code"] == -32020, (m, nm)
    assert (len(lines(routed.store.receipts_path)) if routed.store.receipts_path.exists() else 0) == n
    hdr.update(m="tools/call", n="orient")
    assert not rpc(routed, "tools/call", orient)["result"]["isError"]
    hdr.update(m="tools/list", n="x")                            # an Mcp-Name on a method with no name is not read
    assert "tools" in rpc(routed, "tools/list")["result"]
    hdr.update(m="tools/list", n=None)                           # the older era: a present header must match, an absent one is fine
    assert rpc(routed, "tools/call", {"name": "log_work", "arguments": {"text": "x"}}, modern=False)["error"]["code"] == -32020
    hdr.update(m=None, n=None)
    assert not rpc(routed, "tools/call", orient, modern=False)["result"]["isError"]
    assert rpc(routed, "tools/call", orient)["error"]["code"] == -32020
    # one stored key, three purposes: a form's MAC is not a wrap's base and the other way round
    assert len({sess.key, sess.form_key, sess.wrap_key}) == 3
    assert wrap_base(sess.form_key, "x", 1, 0, 0) != wrap_base(sess.wrap_key, "x", 1, 0, 0)
    # a wrap whose rolling.md was edited after the packet is refused and the edit stays
    call(sess, "log_work", {"text": "decided X"})
    packet = text_of(call(sess, "wrap_begin"))
    base = packet.split("base: ")[1].split("\n")[0]
    sess.store.rolling_path.write_text(store.rolling())
    first = [True]
    orig = sess.store.rolling_bytes
    def flip():
        if first[0]:
            first[0] = False
            return orig()
        return b"operator edit\n"
    monkeypatch.setattr(sess.store, "rolling_bytes", flip)
    out = call(sess, "wrap_commit", {"text": "new memory", "base": wrap_base(sess.wrap_key, store.rolling(), 1, 0, 0), "through": 1})
    assert out["isError"] and "changed after wrap_begin" in text_of(out) and "was not replaced" in text_of(out)
    assert sess.store.state()["last_wrap_seq"] == 0 and "new memory" not in sess.store.rolling_path.read_text()
    assert not sess.store.prev_path.exists()                     # refused before anything was written, .prev included
    # a webhook that answers 408 may have read the message: unknown, not "not sent"; another 4xx is a refusal
    from harness_connector import session as sm
    class Op:
        def __init__(self, code): self.code = code
        def open(self, *a, **k): raise urllib.error.HTTPError("https://x/", self.code, "t", {}, None)
    for code, delivered in ((408, None), (422, False)):
        monkeypatch.setattr(sm.urllib.request, "build_opener", lambda *a, c=code: Op(c))
        assert sm.webhook_sender("https://x/")("t", "")[0] is delivered, code
