"""The consent gate: a pending outward action that runs only when the user answers a form.

MCP 2026-07-28 has no server-to-client requests. A tool that needs the user's answer replies to ``tools/call`` with an interim
result (``resultType: "input_required"``, ``inputRequests``, ``requestState``); the client shows the form, then retries the SAME
call with ``inputResponses`` and the state echoed back. The server keeps nothing between the two round trips, so everything the
second round trip needs travels in ``requestState``, and the spec says to treat that string as attacker-controlled input.

This module is the whole trust boundary, kept small on purpose. The model is the attacker: it controls every tool argument.

* text and destination are held to an allowlist (``hidden_chars``) before anything is asked, and the verified state's text
  and destination again on the retry (``session._send_problem`` runs both), so a state signed under older rules sends
  nothing. Allowed: letters, numbers, punctuation,
  symbols and the plain space U+0020, plus ``\\n`` and ``\\t`` in the text only; a combining mark only right after a letter,
  number or symbol, at most ``MAX_MARKS`` in a row; and never a character from ``_INVISIBLE`` (the default-ignorable
  characters those categories would admit, and the braille blank), except U+FE0F right after a symbol (emoji). Every
  other space, control, format, private-use and unassigned character is refused;
* the form shows the destination JSON-quoted on one labelled line and every line of the text behind a fixed quote bar, then
  the text's length, how many of its characters are not ASCII, and the start of its sha256, so nothing the model supplies
  starts a line of the form (``form_request``);
* the state is HMAC-SHA256 protected, strictly decoded, and carries the principal (the connector token's name), the tool, an
  expiry, a random nonce and the exact text that the form showed;
* the action runs from the text in the VERIFIED state, never from the retry's own arguments;
* the nonce is spent (appended to ``consumed.jsonl`` and fsynced) BEFORE the action runs, on any retry from a form-capable
  client whose state verifies, whatever its answer (a missing or unrecognised one included), so a state is good for one
  answer and a replayed approve sends nothing;
* only ``action == "accept"`` with ``approve is True`` (the JSON boolean, not a truthy string) runs the action.
"""
from __future__ import annotations

import base64
import binascii
import hashlib
import hmac
import json
import logging
import secrets
import time
import unicodedata
from pathlib import Path
from typing import Any

from .store import append_bytes, install_file

logger = logging.getLogger("harness-connector")

STATE_TTL_S = 600
MAX_STATE_BYTES = 16 * 1024
FORM_KEY = "approve_send"
KEY_BYTES = 32
QUOTE_BAR = "| "
HASH_SHOWN = 12          # hex characters of the text's sha256 the form shows
MAX_MARKS = 3            # combining marks allowed in a row after one base character
EMOJI_PRESENTATION = "\ufe0f"
# Characters whose category the allowlist admits but which render as nothing. The set is the Default_Ignorable_Code_Point
# characters (DerivedCoreProperties) whose category is L*, S* or M*, listed one by one, not a regex over a block: the
# combining grapheme joiner U+034F, the Hangul fillers U+115F, U+1160, U+3164, U+FFA0, the Khmer inherent vowels U+17B4,
# U+17B5, the Mongolian free variation selectors U+180B-180D and U+180F, and the variation selectors U+FE00-FE0F and
# U+E0100-E01EF (the carrier of "emoji smuggling"). Every other default-ignorable character is Cf or Cn, which the
# allowlist refuses anyway. Added to them: the braille blank U+2800 (So), which looks blank but is not default-ignorable.
_INVISIBLE = frozenset([0x034F, 0x115F, 0x1160, 0x17B4, 0x17B5, 0x180B, 0x180C, 0x180D, 0x180F, 0x3164, 0xFFA0,
                        *range(0xFE00, 0xFE10), *range(0xE0100, 0xE01F0), 0x2800])


def _emoji_base(c: str) -> bool:
    """Whether U+FE0F can mean something after ``c``: an "Other Symbol" (the emoji, the heart, the check mark). After a letter,
    a digit or any other base it changes nothing on screen, so it is a hiding place. A So symbol with no emoji form still
    takes it unseen (one bit each); the form's non-ASCII count shows that something is there."""
    return unicodedata.category(c) == "So"


def hidden_chars(value: str, *, allow: str = "") -> list[str]:
    """The characters in ``value`` (as U+XXXX) the allowlist refuses: anything but letters, numbers, punctuation, symbols,
    U+0020 and the characters in ``allow``; a combining mark that does not follow a letter, number or symbol (or its marks),
    or is past ``MAX_MARKS`` in a row; and anything in ``_INVISIBLE``, except U+FE0F directly after a symbol (emoji)."""
    bad = []
    marks: int | None = None     # marks since the last base character; None when the previous character takes no marks
    base = ""                    # the last base character: U+FE0F is allowed only directly after one that has an emoji form
    for c in value:
        cat = unicodedata.category(c)
        if cat[0] == "M":
            if (marks is not None and marks < MAX_MARKS
                    and (ord(c) not in _INVISIBLE or (c == EMOJI_PRESENTATION and marks == 0 and _emoji_base(base)))):
                marks += 1
            else:
                bad.append(f"U+{ord(c):04X}")
            continue
        ok = c == " " or c in allow or (cat[0] in "LNPS" and ord(c) not in _INVISIBLE)
        if not ok:
            bad.append(f"U+{ord(c):04X}")
        marks = 0 if ok and cat[0] in "LNS" else None
        base = c
    return bad


def _b64(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def _unb64(text: str) -> bytes:
    """Strict: only the one canonical unpadded URL-safe spelling of the bytes is accepted. The decoder skips characters
    outside its alphabet; re-encoding the result and comparing it to the input rejects those, padding, ``+`` and ``/``, and
    altered spare bits, so nothing can ride along with a MAC that still verifies. Raises ValueError otherwise."""
    try:
        raw = base64.urlsafe_b64decode(text + "=" * (-len(text) % 4))
    except binascii.Error as e:
        raise ValueError(str(e)) from None
    if _b64(raw) != text:
        raise ValueError("not the canonical base64 spelling")
    return raw


def load_key(path: Path) -> bytes:
    """The HMAC key, created once (0600) so a restart between the two round trips does not break a pending form.

    The key file is installed whole (temp file, fsync, link), so a crash cannot leave a short one. A file shorter than the
    key length (left by an older, non-atomic write, or damage) never signed a form, because this function never returns a
    key that short, so it is replaced atomically. Any other read failure raises: a key that pending forms depend on is never
    silently overwritten."""
    for _ in range(3):
        try:
            key = path.read_bytes()
        except FileNotFoundError:
            install_file(path, secrets.token_bytes(KEY_BYTES), replace=False)   # if another process won, its key is read next
            continue
        except OSError as e:
            raise OSError(f"the signing key {path} cannot be read ({e}); fix its permissions, do not delete it while forms are pending") from None
        if len(key) >= KEY_BYTES:
            return key
        logger.warning("signing key %s is %d bytes (a crash remnant): replacing it", path, len(key))
        install_file(path, secrets.token_bytes(KEY_BYTES), replace=True)
    raise OSError(f"the signing key {path} could not be created or read")


def derive_key(master: bytes, purpose: str) -> bytes:
    """A subkey for one use of the stored key (HMAC of the purpose label under it), so a MAC made for the approval form can
    never verify as a wrap's base, nor the other way round."""
    return hmac.new(master, b"harness-connector/" + purpose.encode("ascii"), hashlib.sha256).digest()


def make_state(key: bytes, *, tool: str, principal: str | None, text: str, to: str, now: float | None = None) -> str:
    payload = {"tool": tool, "principal": principal, "exp": (time.time() if now is None else now) + STATE_TTL_S,
               "nonce": secrets.token_hex(16), "text": text, "to": to}
    body = _b64(json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8"))
    return body + "." + _b64(hmac.new(key, body.encode("ascii"), hashlib.sha256).digest())


def read_state(key: bytes, blob: Any, *, tool: str, principal: str | None, now: float | None = None) -> dict[str, Any] | None:
    """The verified payload, or None for anything that fails: shape, size, encoding, MAC, expiry, tool or principal."""
    if not isinstance(blob, str) or blob.count(".") != 1 or len(blob) > MAX_STATE_BYTES:
        return None
    body, mac = blob.split(".")
    try:
        if not hmac.compare_digest(hmac.new(key, body.encode("ascii"), hashlib.sha256).digest(), _unb64(mac)):
            return None
        st = json.loads(_unb64(body))
    except (ValueError, UnicodeError):
        return None
    if not isinstance(st, dict) or st.get("tool") != tool or st.get("principal") != principal:
        return None
    exp = st.get("exp")
    if not isinstance(exp, (int, float)) or isinstance(exp, bool) or exp < (time.time() if now is None else now):
        return None
    if not isinstance(st.get("nonce"), str) or not isinstance(st.get("text"), str) or not isinstance(st.get("to"), str):
        return None
    return st


def spend_nonce(path: Path, nonce: str) -> bool:
    """Record a nonce as spent, durably. True if it was fresh; False if it had been spent already.

    The caller holds the session lock, so the read-then-append is one step. A missing file is an empty set; an unreadable one
    raises OSError (the caller refuses: a gate that cannot tell whether a state was used must not run the action). The append
    starts on its own line even after a torn last line, so the nonce is always found on the next read."""
    want = nonce.encode("ascii")
    try:
        with open(path, "rb") as fh:
            for line in fh:
                if line.strip() == want:
                    return False
    except FileNotFoundError:
        pass
    append_bytes(path, want + b"\n")
    return True


def form_request(text: str, to: str) -> dict[str, Any]:
    """The elicitation form: the destination, the exact text, its length and hash, one checkbox.

    Every line the model's input can reach is behind a label or the quote bar, so an injected "To:" or "Exact text:" line
    still shows as part of the quoted message, and the length and hash line shows whether the client cut the display; the
    count of non-ASCII characters flags look-alikes in a text that reads as plain English."""
    digest = hashlib.sha256(text.encode("utf-8")).hexdigest()[:HASH_SHOWN]
    non_ascii = sum(1 for c in text if ord(c) > 0x7F)
    quoted = "\n".join(QUOTE_BAR + line for line in text.split("\n"))
    return {FORM_KEY: {"method": "elicitation/create", "params": {
        "mode": "form",
        "message": ("A chat wants to send the message below outward. Nothing is sent unless you approve it.\n"
                    f"To: {json.dumps(to, ensure_ascii=False) if to else '(no destination given)'}\n"
                    f"Message (each line starts with \"{QUOTE_BAR.strip()}\"):\n"
                    f"{quoted}\n"
                    f"End of message: {len(text)} characters ({non_ascii} not ASCII), sha256 {digest}."),
        "requestedSchema": {"type": "object",
                            "properties": {"approve": {"type": "boolean", "title": "Send it",
                                                       "description": "Check to send exactly the message above. Decline or leave unchecked to cancel."}},
                            "required": ["approve"]}}}}


def approved(responses: Any) -> tuple[str, bool] | None:
    """(action, approve) from the retry's inputResponses, or None if there is no usable answer under the form's key."""
    got = responses.get(FORM_KEY) if isinstance(responses, dict) else None
    if not isinstance(got, dict) or got.get("action") not in ("accept", "decline", "cancel"):
        return None
    content = got.get("content")
    return got["action"], isinstance(content, dict) and content.get("approve") is True
