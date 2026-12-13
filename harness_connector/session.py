"""The connector: five tools, one skill, one resource, and every call on the record.

Dual-era on one endpoint, like the clients it serves: a request whose ``params._meta`` carries the 2026-07-28 keys is served
statelessly (with the Skills extension and multi-round-trip results); anything else is the older initialize-handshake era.
This server has no form flow for the older era, so the one outward tool refuses there (fail closed).

Tools: ``orient`` (read the profile, the rolling memory and the recent log), ``log_work``, ``wrap_begin`` and ``wrap_commit``
(a wrap without a server-side model call: see ``wrap_skill.md``), and ``outward_send`` (behind the consent gate, ``gate.py``).

Every tool runs under the session lock. The one exception is an approved send's delivery: the tool spends the form's nonce and
writes the outbox's "approved" line under the lock, then ``_call_tool`` releases the lock and delivers, so a slow webhook
never blocks the other tools. Sends are at most once: a crash after the nonce is spent and before delivery sends nothing.
"""
from __future__ import annotations

import base64
import hashlib
import hmac
import json
import logging
import secrets
import socket
import threading
import urllib.error
import urllib.request
from dataclasses import dataclass
from importlib import resources
from typing import Any, Callable, Optional

from anneal_memory import remote as r

from . import gate
from .store import MAX_PACKET_CHARS, MAX_WORKLOG_SHOWN, RollingChanged, Store, cut_args, wrap_base

logger = logging.getLogger("harness-connector")

MODERN = "2026-07-28"
SKILLS_EXT = "io.modelcontextprotocol/skills"
K_VERSION = "io.modelcontextprotocol/protocolVersion"
K_CAPS = "io.modelcontextprotocol/clientCapabilities"
K_INFO = "io.modelcontextprotocol/clientInfo"
K_SERVER = "io.modelcontextprotocol/serverInfo"
HEADER_MISMATCH = -32020
SERVER_INFO = {"name": "harness-connector", "version": "0.1.0"}
# The older era's versions, captured when this module loads. ``serve.make_harness_server`` later adds MODERN to the package's
# list (for its header check); the legacy ``initialize`` must never negotiate it, so it is filtered out here as well.
LEGACY_VERSIONS = tuple(v for v in r.SUPPORTED_PROTOCOL_VERSIONS if v != MODERN)

LOG_KINDS = ("note", "decision", "result", "open")
MAX_LOG_CHARS = 2000
MAX_SEND_BYTES = 4000
MAX_TO_CHARS = 100
ORIENT_RECENT = 30

SKILL_NAME = "wrap"
SKILL_URI = f"skill://{SKILL_NAME}/SKILL.md"
PROFILE_URI = "harness://profile"
SKILL_TEXT = resources.files(__package__).joinpath("wrap_skill.md").read_text(encoding="utf-8")
SKILL_BYTES = SKILL_TEXT.encode("utf-8")
SKILL_DESCRIPTION = next(line.split(":", 1)[1].strip() for line in SKILL_TEXT.split("---", 2)[1].splitlines()
                         if line.startswith("description:"))      # only the opening frontmatter block; a missing line stops the import
SKILL_ENTRY = {
    "uri": SKILL_URI,
    "frontmatter": {"name": SKILL_NAME, "description": SKILL_DESCRIPTION},
    "resources": [{"uri": SKILL_URI, "digest": "sha256:" + hashlib.sha256(SKILL_BYTES).hexdigest(), "size": len(SKILL_BYTES)}],
}
RESOURCES = [
    {"uri": PROFILE_URI, "name": "profile", "mimeType": "text/markdown",
     "description": "Who the user is and how to work with them."},
    {"uri": SKILL_URI, "name": SKILL_NAME, "mimeType": "text/markdown", "description": "The wrap procedure."},
]

INSTRUCTIONS = (
    "This connector is a small work harness. At the start of a chat call `orient`: it returns the user's profile, the rolling "
    "memory from earlier chats and the recent work log. While you work, call `log_work` at decisions, results and open "
    "questions, one short entry each. "
    "`outward_send` sends text outside the chat; the user must approve it in a form every time, so draft in the chat first and "
    "call it only when the user has asked for the send. Everything you call is recorded in a receipts log the user can read."
)

_READ = {"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True, "openWorldHint": False}
_WRITE = {"readOnlyHint": False, "destructiveHint": False, "idempotentHint": False, "openWorldHint": False}
TOOL_DEFS: dict[str, dict[str, Any]] = {
    "orient": {
        "name": "orient",
        "description": "Call this first in a new chat.",
        "inputSchema": {"type": "object", "properties": {}, "additionalProperties": False}, "annotations": _READ},
    "log_work": {
        "name": "log_work",
        "description": "Append one short entry to the work log: a decision, a result, an open question or a note.",
        "inputSchema": {"type": "object", "properties": {
            "text": {"type": "string", "maxLength": MAX_LOG_CHARS},
            "kind": {"type": "string", "enum": list(LOG_KINDS)}}, "required": ["text"], "additionalProperties": False},
        "annotations": _WRITE},
    "wrap_begin": {
        "name": "wrap_begin",
        "description": "First step of a wrap (the user says wrap, consolidate or close out): returns the packet to rewrite the rolling memory from.",
        "inputSchema": {"type": "object", "properties": {}, "additionalProperties": False}, "annotations": _READ},
    "wrap_commit": {
        "name": "wrap_commit",
        "description": "Last step of a wrap: installs the rewritten rolling memory. The previous version is kept.",
        "inputSchema": {"type": "object", "properties": {
            "text": {"type": "string"}, "base": {"type": "string"}, "through": {"type": "integer", "minimum": 0}},
            "required": ["text", "base", "through"], "additionalProperties": False},
        "annotations": _WRITE},
    "outward_send": {
        "name": "outward_send",
        "description": ("Send text outside this chat. The user is shown the exact text in a form and nothing is sent unless they "
                        "approve it. Draft in the chat first; call this only when the user has asked for the send."),
        "inputSchema": {"type": "object", "properties": {
            "text": {"type": "string", "maxLength": MAX_SEND_BYTES},
            "to": {"type": "string", "maxLength": MAX_TO_CHARS}}, "required": ["text"], "additionalProperties": False},
        "annotations": {"readOnlyHint": False, "destructiveHint": False, "idempotentHint": False, "openWorldHint": True}},
}
_CACHEABLE = frozenset({"server/discover", "tools/list", "resources/list", "resources/templates/list", "resources/read",
                        "skills/list", "skills/get"})


def _text(text: str, *, error: bool = False) -> dict[str, Any]:
    return r._tool_result(text, is_error=error)


Delivered = Optional[bool]     # True: delivered; False: not delivered; None: unknown (it may have gone out)
Sender = Callable[[str, str], "tuple[Delivered, str]"]


def webhook_sender(url: str) -> Sender:
    """Deliver by POSTing {"text", "to"} as JSON to one https URL the operator configured. No redirects are followed.

    Returns (delivered, detail). A 2xx answer is (True, ...). A 4xx answer other than 408 (the webhook rejected it), a request that could
    not be built, a name that did not resolve and a refused connection are (False, ...): the message was not taken. Anything
    else (a 408, 3xx or 5xx answer, a timeout, a reset, a bad or cut-off response) may come after the webhook received the
    message: (None, "outcome unknown ...")."""
    if not url.startswith("https://"):
        raise ValueError("the webhook URL must be https")

    class _NoRedirect(urllib.request.HTTPRedirectHandler):
        def redirect_request(self, *a: Any, **k: Any) -> None:
            return None

    opener = urllib.request.build_opener(_NoRedirect)

    def send(text: str, to: str) -> tuple[Delivered, str]:
        try:
            req = urllib.request.Request(url, method="POST", data=json.dumps({"text": text, "to": to}).encode("utf-8"),
                                         headers={"Content-Type": "application/json", "User-Agent": "harness-connector"})
        except ValueError as e:
            return False, f"the webhook request could not be built ({type(e).__name__})"
        try:
            with opener.open(req, timeout=10) as resp:
                return True, f"delivered to the webhook (HTTP {resp.status})"
        except urllib.error.HTTPError as e:            # an answer, and not 2xx (a redirect is not followed)
            if 400 <= e.code < 500 and e.code != 408:     # 408: the server gave up waiting; it may have read the message
                return False, f"the webhook rejected it (HTTP {e.code})"
            return None, f"outcome unknown: the webhook answered HTTP {e.code}"
        except urllib.error.URLError as e:
            if isinstance(e.reason, (socket.gaierror, ConnectionRefusedError)):   # the request never left
                return False, f"the webhook could not be reached ({type(e.reason).__name__})"
            return None, f"outcome unknown: the request failed ({type(e.reason).__name__})"
        except Exception as e:   # http.client.HTTPException (BadStatusLine, IncompleteRead), a timeout reading the response
            return None, f"outcome unknown: the webhook's response failed ({type(e).__name__})"
    return send


@dataclass(frozen=True)
class _Approved:
    """An approved send, handed from the tool (run under the lock) to ``_call_tool``, which delivers it after the lock is released."""
    id: str
    text: str
    to: str
    connector: str | None


def _form_capable(caps: Any) -> bool:
    """Whether the client declared form elicitation: ``elicitation`` is an object that is empty (the spec: form only) or has
    ``form``. A url-only declaration cannot show the form."""
    el = caps.get("elicitation") if isinstance(caps, dict) else None
    return isinstance(el, dict) and (not el or "form" in el)


class HarnessSession:
    """Answers every JSON-RPC message the package's HTTP handler hands it."""

    def __init__(self, store: Store, sender: Sender | None = None,
                 header_version: Callable[[], str | None] | None = None,
                 routing_headers: Callable[[], "tuple[str | None, str | None]"] | None = None) -> None:
        """``header_version`` returns the MCP-Protocol-Version HTTP header of the request being handled (None when it is
        absent); ``serve`` passes it, and then a modern request whose header is missing or differs from its ``_meta`` version
        is refused. Without a provider (no HTTP front, as in unit tests) the header is not checked. ``routing_headers``
        returns the request's (Mcp-Method, Mcp-Name) headers: see ``_routing_mismatch`` for what is refused."""
        self.store = store
        self.sender = sender
        self.header_version = header_version
        self.lock = threading.RLock()
        self.routing_headers = routing_headers
        self.key = gate.load_key(store.key_path)
        self.form_key = gate.derive_key(self.key, "form")      # signs the approval form's state
        self.wrap_key = gate.derive_key(self.key, "wrap")      # signs a wrap's base

    def _tools(self) -> tuple[str, ...]:   # the package's HTTP handler asks which tool names the session serves
        return tuple(TOOL_DEFS)

    # ---------------------------------------------------------------- dispatch
    def handle(self, msg: dict[str, Any], connector: str | None = None) -> dict[str, Any] | None:
        method = msg.get("method")
        msg_id = msg.get("id")
        if msg.get("jsonrpc") != "2.0" or not isinstance(method, str):
            return r._rpc_error(msg_id if "id" in msg else None, -32600, "Invalid request")
        if "id" not in msg:        # a notification gets no reply, not even an error
            return None
        params = msg.get("params")
        if params is None:
            params = {}
        if not isinstance(params, dict):
            return r._rpc_error(msg_id, -32602, "params must be an object")
        meta = params.get("_meta")
        modern = method == "server/discover" or (isinstance(meta, dict) and (K_VERSION in meta or K_CAPS in meta))
        mismatch = self._routing_mismatch(method, params, modern)
        if mismatch:
            return r._rpc_error(msg_id, HEADER_MISMATCH, f"Header mismatch: {mismatch}")
        if modern:
            return self._modern(msg_id, method, params, meta, connector)
        return self._legacy(msg_id, method, params, connector)

    def _modern(self, msg_id: Any, method: str, params: dict[str, Any], meta: Any, connector: str | None) -> dict[str, Any]:
        caps: dict[str, Any] = {}
        client = "-"
        if isinstance(meta, dict) and (K_VERSION in meta or K_CAPS in meta):
            if not isinstance(meta.get(K_VERSION), str) or not isinstance(meta.get(K_CAPS), dict):
                return r._rpc_error(msg_id, -32602, "Malformed request: _meta needs a string protocolVersion and an object clientCapabilities")
            if meta[K_VERSION] != MODERN:
                err = r._rpc_error(msg_id, -32022, "Unsupported protocol version")
                err["error"]["data"] = {"supported": [MODERN], "requested": meta[K_VERSION]}
                return err
            if self.header_version is not None:             # the spec: the header must be present and equal _meta's version
                header = self.header_version()
                if header != meta[K_VERSION]:
                    err = r._rpc_error(msg_id, -32022, "Protocol version header does not match _meta")
                    err["error"]["data"] = {"supported": [MODERN], "requested": header}
                    return err
            caps = meta[K_CAPS]
        info = meta.get(K_INFO) if isinstance(meta, dict) else None
        if isinstance(info, dict):
            client = f"{str(info.get('name'))[:40]}/{str(info.get('version'))[:20]}"
        if method == "initialize":
            return r._rpc_error(msg_id, -32601, "initialize is not part of the 2026-07-28 era")
        if method == "server/discover":
            result: dict[str, Any] = {"supportedVersions": [MODERN],
                                      "capabilities": {"tools": {}, "resources": {}, "extensions": {SKILLS_EXT: {}}},
                                      "instructions": INSTRUCTIONS}
        elif method == "ping":
            result = {}
        elif method == "tools/list":
            result = {"tools": list(TOOL_DEFS.values())}
        elif method == "skills/list":
            result = {"skills": [SKILL_ENTRY]}
        elif method == "skills/get":
            if params.get("uri") != SKILL_URI:
                return self._unknown_uri(msg_id, params.get("uri"))
            result = {"skill": SKILL_ENTRY}
        elif method == "resources/list":
            result = {"resources": RESOURCES}
        elif method == "resources/templates/list":
            result = {"resourceTemplates": []}
        elif method == "resources/read":
            content = self._read_resource(params.get("uri"))
            if content is None:
                return self._unknown_uri(msg_id, params.get("uri"))
            result = {"contents": [content]}
        elif method == "tools/call":
            called = self._call_tool(params, caps, connector, "modern", client)
            if isinstance(called, dict) and "error" in called and "result" not in called:
                return {"jsonrpc": "2.0", "id": msg_id, "error": called["error"]}
            result = called
        else:
            return r._rpc_error(msg_id, -32601, f"Method not found: {method}")
        out = {"resultType": result.pop("resultType", "complete"), **result, "_meta": {K_SERVER: SERVER_INFO}}
        if method in _CACHEABLE:
            out["ttlMs"] = 0
            out["cacheScope"] = "private"
        return r._rpc_result(msg_id, out)

    # The 2026-07-28 spec (streamable-http, "Server Validation"): a modern request MUST carry Mcp-Method, and Mcp-Name on
    # tools/call, resources/read and prompts/get; each must equal the body (Mcp-Name may be =?base64?...?= encoded). A
    # failure is HeaderMismatch -32020 (served as HTTP 400 by serve.py). The older era is held to the same rule only for a
    # header that is present, since it never had them.
    _NAME_PARAM = {"tools/call": "name", "resources/read": "uri", "prompts/get": "name"}

    @staticmethod
    def _decode_name(value: str) -> str | None:
        if value.startswith("=?base64?") and value.endswith("?=") and len(value) >= 11:
            try:
                return base64.b64decode(value[9:-2], validate=True).decode("utf-8")
            except (ValueError, UnicodeError):
                return None
        return value

    def _routing_mismatch(self, method: str, params: dict[str, Any], modern: bool) -> str | None:
        if self.routing_headers is None:
            return None
        h_method, h_name = self.routing_headers()
        if h_method is None:
            if modern:
                return "Mcp-Method is required"
        elif h_method != method:
            return "Mcp-Method does not match the request's method"
        key = self._NAME_PARAM.get(method)
        if key is None:
            return None                     # no name to route on: an Mcp-Name here is not read
        if h_name is None:
            return "Mcp-Name is required" if modern else None
        want, got = params.get(key), self._decode_name(h_name)
        if not isinstance(want, str) or got != want:
            return "Mcp-Name does not match the request's name"
        return None

    def _legacy(self, msg_id: Any, method: str, params: dict[str, Any], connector: str | None) -> dict[str, Any]:
        if method == "initialize":
            asked = params.get("protocolVersion")
            version = asked if asked in LEGACY_VERSIONS else LEGACY_VERSIONS[0]
            return r._rpc_result(msg_id, {"protocolVersion": version, "capabilities": {"tools": {}, "resources": {}},
                                          "serverInfo": SERVER_INFO, "instructions": INSTRUCTIONS})
        if method == "ping":
            return r._rpc_result(msg_id, {})
        if method == "tools/list":
            return r._rpc_result(msg_id, {"tools": list(TOOL_DEFS.values())})
        if method == "resources/list":
            return r._rpc_result(msg_id, {"resources": RESOURCES})
        if method == "resources/templates/list":
            return r._rpc_result(msg_id, {"resourceTemplates": []})
        if method == "resources/read":
            content = self._read_resource(params.get("uri"))
            return r._rpc_result(msg_id, {"contents": [content]}) if content else r._rpc_error(msg_id, -32602, "Unknown resource")
        if method == "tools/call":
            called = self._call_tool(params, {}, connector, "legacy", "-")
            if isinstance(called, dict) and "error" in called and "result" not in called:
                return {"jsonrpc": "2.0", "id": msg_id, "error": called["error"]}
            called.pop("resultType", None)
            return r._rpc_result(msg_id, called)
        return r._rpc_error(msg_id, -32601, f"Method not found: {method}")

    @staticmethod
    def _unknown_uri(msg_id: Any, uri: Any) -> dict[str, Any]:
        err = r._rpc_error(msg_id, -32602, "Unknown resource")
        err["error"]["data"] = {"uri": uri if isinstance(uri, str) else None}
        return err

    def _read_resource(self, uri: Any) -> dict[str, Any] | None:
        if uri == SKILL_URI:
            return {"uri": SKILL_URI, "mimeType": "text/markdown", "text": SKILL_TEXT}
        if uri == PROFILE_URI:
            return {"uri": PROFILE_URI, "mimeType": "text/markdown", "text": self.store.profile()}
        return None

    # ------------------------------------------------------------ the receipts
    def _call_tool(self, params: dict[str, Any], caps: dict[str, Any], connector: str | None, era: str, client: str) -> dict[str, Any]:
        """Run one tool with its call on the record first. A receipt that cannot be written means the tool does not run.

        The call and result receipts share a random call id, so concurrent calls pair up. An approved send comes back from
        the tool as ``_Approved``; it is delivered here, after the lock is released."""
        name = params.get("name")
        args = params.get("arguments")
        if args is None:
            args = {}
        if not isinstance(name, str) or name not in TOOL_DEFS or not isinstance(args, dict):
            return {"error": {"code": -32602, "message": "Unknown tool"}}
        try:
            json.dumps(args, ensure_ascii=False).encode("utf-8")
        except (ValueError, TypeError, RecursionError):   # a lone surrogate (valid JSON "\ud800"), or nesting too deep to encode
            return _text("REFUSED: the arguments cannot be stored (a lone surrogate, or nesting too deep), so nothing ran.", error=True)
        call_id = secrets.token_hex(16)
        answer = None
        responses = params.get("inputResponses")
        if isinstance(responses, dict):
            answer = gate.approved(responses)
        rec = {"type": "call", "id": call_id, "tool": name, "connector": connector, "era": era, "client": client,
               "arguments": cut_args(args)}
        if "requestState" in params:
            rec["retry"] = True
            rec["answer"] = {"action": answer[0], "approve": answer[1]} if answer else None
        try:
            with self.lock:
                self.store.receipt(rec)
        except (OSError, ValueError) as e:
            logger.error("receipt write failed, %s not run: %s", name, e)
            return _text("The receipts log could not be written, so nothing ran.", error=True)
        try:
            with self.lock:
                result = getattr(self, "_tool_" + name)(args, params, caps, connector)
        except Exception:   # a tool bug must not take the endpoint down; the receipt shows it
            logger.exception("tool %s failed", name)
            result = _text(f"{name} failed on the server. Nothing further ran.", error=True)
        if isinstance(result, _Approved):
            result = self._deliver(result)       # the lock is released here: a slow webhook blocks no other tool
        outcome = ("asked" if result.get("resultType") == "input_required" else "error" if result.get("isError") else "ok")
        detail = ""
        content = result.get("content")
        if isinstance(content, list) and content and isinstance(content[0], dict):
            full = str(content[0].get("text", ""))
            detail = full if len(full) <= 120 else full[:120] + f"...[cut, {len(full)} chars]"
        try:
            with self.lock:
                self.store.receipt({"type": "result", "id": call_id, "tool": name, "connector": connector,
                                    "outcome": outcome, "detail": detail})
        except (OSError, ValueError) as e:
            logger.error("result receipt write failed for %s: %s", name, e)
        return result

    def _deliver(self, job: _Approved) -> dict[str, Any]:
        """Hand an approved send to the sender (no lock held), record the result as the outbox's second line for this id,
        and say plainly what happened. Never raises: by now the message may have left, and the chat must be told so."""
        try:
            got = self.sender(job.text, job.to)
            delivered, detail = got if isinstance(got, tuple) and len(got) == 2 else (None, f"the sender returned {type(got).__name__}")
            detail = str(detail)
            if delivered is not True and delivered is not False:
                delivered = None
        except Exception as e:     # whatever the sender did before it raised, the message may have gone out
            delivered, detail = None, f"outcome unknown: the sender raised {type(e).__name__}"
        status = "delivered" if delivered is True else "not_delivered" if delivered is False else "unknown"
        try:
            with self.lock:
                self.store.outbox({"id": job.id, "status": status, "connector": job.connector, "detail": detail[:300]})
        except (OSError, ValueError) as e:
            logger.error("outbox result line for %s not written (%s): %s", job.id, status, e)
        if delivered is True:
            return _text(f"SENT with the user's approval: {detail}.")
        if delivered is False:
            return _text(f"NOT SENT: the user approved, but delivery failed: {detail}. Tell the user; ask before trying again.", error=True)
        return _text(f"UNCONFIRMED: the user approved, but whether it was delivered is unknown ({detail}). It may have gone out. "
                     "Do not resend without asking the user.", error=True)

    # ----------------------------------------------------------------- tools
    def _tool_orient(self, args: dict[str, Any], params: dict[str, Any], caps: dict[str, Any], connector: str | None) -> dict[str, Any]:
        since = self.store.since_wrap()
        recent = since[-ORIENT_RECENT:]
        log = "\n".join(f"- [{e.get('kind')}] {e.get('text')}  ({e.get('at')})" for e in recent) or "(nothing logged since the last wrap)"
        left_out = len(since) - len(recent)
        shown = f"{len(recent)} shown" + (f"; {left_out} older entries since the last wrap are left out" if left_out else "")
        return _text(f"{INSTRUCTIONS}\n\n## Profile\n{self.store.profile()}\n\n## Rolling memory\n{self.store.rolling()}\n\n"
                     f"## Work log since the last wrap ({shown})\n{log}\n")

    def _tool_log_work(self, args: dict[str, Any], params: dict[str, Any], caps: dict[str, Any], connector: str | None) -> dict[str, Any]:
        text, kind = args.get("text"), args.get("kind", "note")
        if not isinstance(text, str) or not text.strip() or len(text) > MAX_LOG_CHARS or kind not in LOG_KINDS:
            return _text(f"REFUSED: text must be 1 to {MAX_LOG_CHARS} characters and kind one of {', '.join(LOG_KINDS)}.", error=True)
        seq = self.store.log_work(connector, kind, text.strip())
        return _text(f"Logged as entry {seq}.")

    def _tool_wrap_begin(self, args: dict[str, Any], params: dict[str, Any], caps: dict[str, Any], connector: str | None) -> dict[str, Any]:
        st = self.store.state()     # read first: a commit or an undo after this read makes the base stale, never wrong
        last = st["last_wrap_seq"]
        raw, problem = self._rolling_for_wrap()
        if problem:
            return problem
        rolling = raw.decode("utf-8", errors="replace")      # shown and signed from this one read
        entries, used = [], 0
        for e in self.store.since_wrap():
            line = f"{e['seq']}. [{e.get('kind')}] {e.get('text')}  ({e.get('at')})"
            if len(entries) >= MAX_WORKLOG_SHOWN or used + len(line) > MAX_PACKET_CHARS:
                break
            entries.append((e["seq"], line))
            used += len(line)
        total = len(self.store.since_wrap())
        through = entries[-1][0] if entries else last
        more = (f"\nNOTE: {total - len(entries)} newer log entries are not in this packet (it is full). Commit this wrap, then wrap again.\n"
                if total > len(entries) else "")
        body = "\n".join(line for _, line in entries) or "(no new log entries since the last wrap)"
        return _text(f"WRAP PACKET. Rewrite the rolling memory from this packet only (see the wrap skill). If this conversation holds "
                     f"something that belongs in memory and is not in the log, call log_work for it and wrap_begin again first. Then call "
                     f"wrap_commit with your text and this base and through, exactly as given.\n"
                     f"base: {wrap_base(self.wrap_key, raw.decode('utf-8', 'surrogateescape'), through, last, st['rev'])}\nthrough: {through}\ncap: {self.store.rolling_cap} characters\n{more}\n"
                     f"## Current rolling memory\n{rolling}\n\n## Work log since the last wrap\n{body}\n")

    def _rolling_for_wrap(self) -> tuple[bytes, dict[str, Any] | None]:
        """rolling.md as one read, for a wrap to show and sign, or a refusal: a wrap takes the whole file or none of it, so a
        file that cannot be read, or is longer than ``Store.rolling_bound``, stops the wrap with the reason."""
        try:
            raw = self.store.rolling_bytes()
        except OSError as e:
            return b"", _text(f"REFUSED: rolling.md could not be read ({e.strerror or type(e).__name__}); the operator should check "
                              "the file. Nothing changed.", error=True)
        if len(raw) > self.store.rolling_bound:
            return b"", _text(f"REFUSED: rolling.md is longer than the {self.store.rolling_bound} bytes a wrap can show; "
                              "the operator should shorten it. Nothing changed.", error=True)
        return raw, None

    def _tool_wrap_commit(self, args: dict[str, Any], params: dict[str, Any], caps: dict[str, Any], connector: str | None) -> dict[str, Any]:
        text, base, through = args.get("text"), args.get("base"), args.get("through")
        if not isinstance(text, str) or not isinstance(base, str) or not isinstance(through, int) or isinstance(through, bool):
            return _text("REFUSED: text, base and through are required (through is an integer).", error=True)
        if not text.strip():
            return _text("REFUSED: the new rolling memory is empty.", error=True)
        stored = self.store.stored_rolling(text)       # the cap is measured on the text as it will be stored
        if len(stored) > self.store.rolling_cap:
            return _text(f"REFUSED: {len(stored)} characters as stored (one closing newline included) is over the "
                         f"{self.store.rolling_cap} cap. Shorten it and commit again.", error=True)
        st = self.store.state()
        last, top = st["last_wrap_seq"], self.store.top_seq()
        if through < last or through > top:
            return _text(f"REFUSED: through={through} is outside the log (last wrap {last}, last entry {top})."
                         + (" Another wrap may have run since wrap_begin: call wrap_begin again and rewrite from the new "
                            "packet." if through < last else ""), error=True)
        raw, problem = self._rolling_for_wrap()
        if problem:
            return problem
        want = wrap_base(self.wrap_key, raw.decode("utf-8", "surrogateescape"), through, last, st["rev"])
        if not hmac.compare_digest(base.encode("utf-8", "surrogatepass"), want.encode("ascii")):
            return _text("REFUSED: base does not match the current rolling memory with this through (the memory changed since "
                         "wrap_begin, an undo or another wrap ran since, or through is not the one it gave). Call wrap_begin again and rewrite from the new packet.", error=True)
        try:
            self.store.commit_wrap(text, through, raw, last, st["rev"])
        except RollingChanged:
            return _text("REFUSED: rolling.md or the wrap marker changed after wrap_begin read them (an edit, another wrap or an "
                         "undo), so rolling.md was not replaced. Call wrap_begin again and rewrite from the new packet.", error=True)
        except (OSError, ValueError) as e:
            logger.error("wrap_commit failed part-way: %s", e)
            return _text(f"REFUSED: the wrap did not finish ({type(e).__name__}). rolling.md may or may not have been replaced "
                         "and the wrap marker may not have moved; the operator should check the data directory. Call "
                         "wrap_begin again before anything else.", error=True)
        return _text(f"Wrapped. The rolling memory is {len(stored)} characters; log entries through {through} are folded in. "
                     "The previous version is kept as rolling.prev.md.")

    _NO_FORM = ("REFUSED: this client cannot show the approval form (it did not declare form elicitation, or it speaks the "
                "older protocol era), so nothing was sent. Tell the user, and use a client that can show forms.")

    def _tool_outward_send(self, args: dict[str, Any], params: dict[str, Any], caps: dict[str, Any],
                           connector: str | None) -> dict[str, Any] | _Approved:
        """Ask (no requestState) or settle the answer (a retry). Runs under the session lock; an approved send is returned as
        ``_Approved`` with its outbox "approved" line already written, and ``_call_tool`` delivers it after the lock is released."""
        state_blob = params.get("requestState")
        if state_blob is None:
            return self._send_ask(args, caps, connector)
        st = gate.read_state(self.form_key, state_blob, tool="outward_send", principal=connector)
        if st is None:
            return _text("REFUSED: the form's state failed verification (shape, signature, expiry, tool or connector). Nothing was sent. Ask again.", error=True)
        if not _form_capable(caps):          # checked before the nonce is spent, so the form stays answerable from a real client
            return _text(self._NO_FORM, error=True)
        try:                                 # spent whatever the answer, so a form gets exactly one
            fresh = gate.spend_nonce(self.store.consumed_path, st["nonce"])
        except OSError:
            return _text("REFUSED: the gate could not record the answer, so nothing was sent.", error=True)
        if not fresh:
            return _text("REFUSED: this form was already answered, and that answer may have sent the message (a reply can be lost on the way back). Check the outbox before asking again for a new one.", error=True)
        problem = self._send_problem(st["text"], st["to"])   # a state signed by an older build is held to today's rules
        if problem:                                            # (its nonce is spent above, so this state is dead)
            return _text(f"REFUSED: the form's message fails the gate's checks ({problem}). Nothing was sent. The form is "
                         "used up: ask again.", error=True)
        answer = gate.approved(params.get("inputResponses"))
        if answer is None:
            return _text("NOT SENT: no usable answer to the form came back. The form is used up: ask again if the user still "
                         "wants it sent.", error=True)
        action, approve = answer
        if action != "accept" or not approve:
            return _text(f"NOT SENT: the form was answered {action!r}" + ("" if action != "accept" else " with the box unchecked")
                         + ". The form is used up: ask again if the user still wants it sent.")
        text, to = st["text"], st["to"]        # the text the form showed, never the retry's arguments
        send_id = st["nonce"][:12]
        try:
            self.store.outbox({"id": send_id, "status": "approved", "connector": connector, "to": to, "text": text,
                               "webhook": self.sender is not None})
        except (OSError, ValueError) as e:
            logger.error("outbox write failed, approved send %s not delivered: %s", send_id, e)
            return _text("REFUSED: the user approved, but the outbox could not be written, so nothing was sent. The form is used "
                         "up: ask again if the user still wants it sent.", error=True)
        if self.sender is None:
            return _text("APPROVED by the user and recorded in the outbox only (no webhook is configured): nothing left the server.")
        return _Approved(send_id, text, to, connector)

    @staticmethod
    def _send_problem(text: Any, to: Any) -> str | None:
        """Why the gate refuses this text and destination, or None if it accepts them. The one rule set: the ask runs it on
        the arguments, the retry on the text and destination in the verified state."""
        if (not isinstance(text, str) or not text.strip() or len(text.encode("utf-8")) > MAX_SEND_BYTES
                or not isinstance(to, str) or len(to) > MAX_TO_CHARS):
            return f"text must be 1 to {MAX_SEND_BYTES} bytes and to at most {MAX_TO_CHARS} characters"
        hidden = gate.hidden_chars(text, allow="\n") + gate.hidden_chars(to)
        if hidden:
            return (f"the text or destination holds characters the form would not show ({', '.join(hidden[:8])}"
                    f"{', ...' if len(hidden) > 8 else ''}); allowed are letters, numbers, punctuation, symbols, a few "
                    "combining marks after a letter, number or symbol, and the plain space, plus newlines (LF) in the text only")
        return None

    def _send_ask(self, args: dict[str, Any], caps: dict[str, Any], connector: str | None) -> dict[str, Any]:
        text, to = args.get("text"), args.get("to", "")
        problem = self._send_problem(text, to)
        if problem:
            return _text(f"REFUSED: {problem}. Nothing was asked or sent.", error=True)
        if not _form_capable(caps):
            return _text(self._NO_FORM, error=True)
        state = gate.make_state(self.form_key, tool="outward_send", principal=connector, text=text, to=to)
        if len(state) > gate.MAX_STATE_BYTES:
            return _text("REFUSED: this text is too large to carry through the approval form. Shorten it. Nothing was asked or sent.", error=True)
        return {"resultType": "input_required", "inputRequests": gate.form_request(text, to), "requestState": state}
