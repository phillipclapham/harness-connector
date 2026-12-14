# harness-connector

A small work harness you add to claude.ai as a custom connector. Any chat that has it can learn who you are, what earlier wraps saved and the recent work logged since the last wrap, log what it decides, and wrap up when you say so. Nothing can be sent outward through this connector until you approve the exact text in a form. The gate covers only this connector's own `outward_send` tool, not other connectors in the same chat. The server asks the model to call `orient` first but does not force it.

It is a plain Python server on your own box, with your data in files you can read. Nothing here calls a model.

This is a minimal harness that lives entirely in an MCP connector: a reference you can self-host. If you'd rather not run the box, [Clapham Digital](https://claphamdigital.com) hosts it.

## What a chat gets

| Tool | What it does |
| --- | --- |
| `orient` | Returns your profile, the rolling memory from earlier chats, and the most recent work-log entries since the last wrap (older ones are noted as left out). The server instructions tell the chat to call it first. |
| `log_work` | Appends one short entry: a decision, a result, an open question, a note. |
| `wrap_begin`, `wrap_commit` | A wrap. The server hands over a packet; the chat rewrites the rolling memory from it; the server checks the result and installs it. |
| `outward_send` | The one tool here that sends text outward. It shows you the exact text in a form. It runs only if you check the box and submit. Without `--webhook-url` the approved text is only recorded, in `outbox.jsonl`. |

It also serves the wrap procedure as an MCP skill (and as a resource, for clients that don't list skills) and your profile as a resource.

Every call to one of the five tools is written to `receipts.jsonl` with its arguments (a long string or dict key is cut, a list or dict past 40 entries is sliced, and each cut is marked), before the tool runs. If that write fails, the tool doesn't run.

## What we measured

On 2026-11-29 I put a throwaway server in front of claude.ai and asked it three things. These are the results, and the only claims this README makes about claude.ai.

- **Skills load.** The client listed an MCP skill from the server, read it and ran it.
- **Sampling is out.** The client that ran the tools declared `elicitation`, `extensions` and `roots`, and no `sampling`. A request sent anyway (`sampling/createMessage`) was refused and not retried. So the server can't ask the chat's model for a completion, and the wrap below is built around that. The 2026-07-28 spec also marks sampling deprecated.
- **Elicitation forms work.** The form appeared. Approving it ran the pending action once; declining ran nothing.

One detail worth knowing: the client that made the tool calls identified itself as `claude-code/2.1.333`, reached through the claude.ai connector. The claude.ai web client, in the same minute, declared only `extensions` on `server/discover`. If you run this from a surface that doesn't declare `elicitation`, `outward_send` refuses and nothing is sent.

## The wrap, and its limit

A wrap normally wants a fresh context: a second model call that sees only the old memory and the new log. Without sampling the server can't make that call, so the chat does the rewrite itself.

`wrap_begin` returns a packet: the current rolling memory, the log entries since the last wrap (if they don't all fit, the packet says so and the newest wait for a later wrap), a character cap, a `base` hash and a `through` number. The `base` (an HMAC-SHA256 under a key derived from the server's signing key) covers the whole `rolling.md` file (including any part past what the packet shows), `through`, where the last wrap ended when the packet was made, and a revision number in `state.json` that goes up at every commit and every undo (so any commit or `undo` in between makes it stale, even one that left the file as it was). The wrap skill tells the chat to write the new memory from that packet only. `wrap_commit` then refuses a stale `base` or a `through` other than the packet's (so entries the packet never showed can't be marked folded), an over-cap text, or a `through` outside the log. The cap is measured on the text as stored: trailing newlines are stripped and exactly one is put back, and that one counts. It keeps the previous version as `rolling.prev.md`. Entries logged while the wrap was running stay unwrapped for the next one.

A commit first checks, under the lock it shares with `undo`, that the marker, the revision and `rolling.md` are still what its `base` was checked against, and is refused before it writes anything if not. Then it writes three files in order: `rolling.prev.md`, then `rolling.md`, then the marker (and the revision) in `state.json`. A crash between the rolling write and the marker write leaves the new memory in place with the marker not advanced, so the next packet holds the same entries in both places, folded into the rolling memory and again in the log; the chat should treat a log line the rolling memory already says as folded. `rolling.prev.md` holds what the most recent commit replaced. A crash after it was written and before `rolling.md` was replaced leaves it a copy of `rolling.md`, and the version before that is gone.

The cost is real: the rewrite is the same chat, held to the packet by instructions. It isn't a fresh context. The `.prev` copy and the receipts are what make a bad rewrite recoverable. If you want a true fresh-context rewrite, call a model from the server with your own API key; that's not built here, on purpose, so the server holds no secret and spends nothing.

## Did it run, what did it drop, undo it

A wrap can run in a chat nobody is watching. Two commands on the box look after it; neither calls a model.

```
harness-connector check --data ~/harness-data            # --max-age-hours N, default 36
harness-connector undo --data ~/harness-data
```

`check` only reads: it writes nothing and takes no lock, so it runs while the server does. It prints when the last wrap ran, how many log entries wait for the next one and how old the oldest is, and the lines of `rolling.prev.md` that are not in `rolling.md`. That last list is a word match (a line counts as kept when one line of the new memory holds all its words, case ignored), so a line the wrap only reworded shows up too: read the list, it isn't a verdict. The oldest is taken by time across every waiting entry; an entry whose time can't be read is named. Exit 0 when all is well, 1 when the oldest waiting entry is older than the limit, 2 when the data can't be read (a missing directory, a directory that isn't a data directory, a directory it can't reach or can list but not search, a damaged `state.json`, an undo that stopped before it put `rolling.md` back, `rolling.md` or `rolling.prev.md` missing after a wrap, a file it can't open) or when a waiting entry's time can't be read and no readable one is already late (so it never says OK about a backlog whose age it can't judge). A fresh directory that never wrapped is exit 0. It compares the first 1 MiB of each memory file and says so when a file was longer. It doesn't open the signing key or the token file.

Each wrap also keeps the version it replaced in `history/` (the last 14, 0600 like `rolling.md`). If that copy can't be written, the wrap still stands and the server logs an error. `undo` puts back the version the last wrap replaced and moves the wrap marker back, so the log entries that wrap folded in wait for the next wrap again; it prints what it did and which entries those are. The version it replaced goes into `history/` too, marked undone, and no undo ever puts that one back: a second undo steps one wrap further back. `rolling.prev.md` is left as it is. Undo and a wrap's commit take the same lock (an flock on the data directory), and a wrap that began before the undo is refused at commit, because the revision its `base` binds has moved (a retried commit of a wrap the undo took out is refused the same way). Each `history/` name carries the revisions it sits between, so undo puts back only the step that made the current memory: if `history/` is missing that step (the copy failed, or files were edited), undo refuses and changes nothing, even when the missing wrap left the marker where it was; `rolling.prev.md` still holds the previous version, but putting it back by hand leaves the log entries that wrap folded in marked as folded, so the next wrap won't see them: log again what you still need. If an undo stops part-way (it writes the marker, then `rolling.md`, then takes the restored entry out of `history/`), the next undo refuses and prints these steps, and `check` exits 2 while `rolling.md` differs from that entry. Never delete that entry: an undo stopped before it wrote `rolling.md` leaves the only copy of the version it was putting back there. Keep it and compare it with `rolling.md`; if `rolling.md` does not hold its text, keep a copy of `rolling.md` and put the entry's text in `rolling.md` (the marker already matches it). To let a later undo step further back, move the entry out of `history/`, and keep it.

## The approval gate

MCP 2026-07-28 has no server-to-client requests. When `outward_send` needs your answer, it replies with an interim result (`input_required`, the form, and a `requestState` string). The client shows the form, then retries the same call with your answer.

The server keeps nothing between the two round trips, so `requestState` carries what the second one needs, and the spec says to treat that string as attacker-controlled. Here that means:

- it's HMAC-signed, and holds the connector name, the tool, a short expiry (`STATE_TTL_S` in `gate.py`), a random nonce and the exact text and destination the form showed;
- the send runs from the text and destination in the verified state, never from the retry's arguments;
- the nonce is spent and fsynced before anything runs, on any answer (a missing or unrecognised one too) from a client that can show the form, so one form gets one answer and a replayed approve sends nothing;
- only `action: accept` with `approve` equal to the JSON boolean `true` runs it (`"true"` and `1` don't);
- a client that didn't declare form elicitation (`elicitation` empty or with `form`; a url-only declaration doesn't count), and the older protocol era (this server has no form flow for it), never send: the tool refuses, on the first call and on a retry alike;
- the text and the destination are checked against an allowlist before anything is asked. Allowed: letters, numbers, punctuation, symbols and the plain space (U+0020); in the text only, newlines (LF); a tab is refused (the form cannot show it); and combining marks (accents and the like) only directly after a letter, number or symbol, a few in a row at most (`MAX_MARKS` in `gate.py`). Never allowed, though their Unicode categories would pass: variation selectors (U+FE00 to U+FE0F, U+E0100 to U+E01EF), the combining grapheme joiner (U+034F), the Hangul fillers (U+115F, U+1160, U+3164, U+FFA0), the Khmer inherent vowels (U+17B4, U+17B5), the Mongolian free variation selectors (U+180B to U+180D, U+180F) and the braille blank (U+2800). No variation selector is let through, so a text containing U+FE0F (the colour form of a heart or a check mark) is refused whole; the chat has to send the plain symbol without it. Everything else is refused, including every space other than U+0020 (the no-break space U+00A0, U+2000 to U+200A, U+3000 and the rest), because they look like a plain space and the form cannot show which one it is; control, format, private-use and unassigned characters are refused too. A run of invisible characters (text followed by hundreds of variation selectors carrying a hidden instruction) shows as just the text, which is why the check is an allowlist;
- the form shows the destination JSON-quoted on one labelled line (`(no destination given)` when there is none), every line of the text behind a `| ` quote bar, and then the text's length, how many of its characters are not ASCII, and the first characters of its sha256, so nothing the chat passes can pose as part of the form.

What the gate assumes: it proves the client sent an accept for a form this server issued. It can't prove a human was the one who clicked. It relies on the client showing the form to the user and keeping the interim result (`requestState`) out of the model's reach. The model's tool call only controls `arguments` (the tool's input schema has no `requestState` or `inputResponses`, and `additionalProperties` is false), which is why the model can't craft a retry itself. Look-alike characters (homoglyphs) and how a client renders the message aren't things a server can fully control; the form shows the text as quoted lines plus a length and a hash.

"Send" means one of two things. With `--webhook-url https://...` the approved text is POSTed to that URL as `{"text", "to"}`, and the chat is told which of three things happened: `SENT` (the webhook answered 2xx), `NOT SENT` (it answered 4xx other than 408, rejecting the message, or the request never left: the name didn't resolve or the connection was refused), or `UNCONFIRMED` (anything else: a 408, 3xx or 5xx answer, a timeout, a dropped connection, a broken response; the message may have arrived, and the chat is told not to resend without asking you). Without a webhook, the reply starts `APPROVED`: the text is only recorded in `outbox.jsonl` and nothing leaves the server. Either way an `approved` line goes into `outbox.jsonl` before any delivery (if that write fails, nothing is sent), and with a webhook a second line with the same id records the result. Delivery runs outside the session lock, so a slow webhook doesn't hold up the other tools.

Sends are at most once. A crash after the nonce is spent and before delivery means nothing is sent, and the chat has to ask again.

## Install

You need Python 3.10 or newer, a machine with a public hostname, and something in front that does TLS (Caddy, nginx). Linux or macOS.

```
pip install git+https://github.com/phillipclapham/harness-connector   # brings in anneal-memory, whose HTTP front this uses
harness-connector init --data ~/harness-data
```

Edit `~/harness-data/profile.md`, which `init` seeded with an example of the shape: who you are and how you want to be answered. Keep it to things you're happy for every chat to read. Until you edit it, the chat is told the profile isn't set up instead of being served the example.

Make a token (the connector's sign-in uses it) and start the server:

```
python -m anneal_memory.remote token-add --token-file ~/harness-data/tokens claude-ai
harness-connector serve --data ~/harness-data --token-file ~/harness-data/tokens \
    --port 8770 --oauth-issuer https://harness.example.com
```

The token prints once. Keep it; only a hash is stored. `deploy/harness-connector.service` is a systemd user unit and `deploy/Caddyfile.example` is the proxy block.

Before claude.ai can sign in, open the sign-in window on the box:

```
python -m anneal_memory.remote oauth-window --token-file ~/harness-data/tokens --minutes 10
```

Then in claude.ai: Settings, Connectors, Add custom connector, your `https://harness.example.com/mcp`, Connect, paste the token at the sign-in page. The window allows one sign-in and closes. Remove the connector from the same settings page when you're done with it.

Run one server per data directory; a second one refuses to start.

## What's in the data directory

```
profile.md        you, written by you
rolling.md        the rolling memory (rolling.prev.md is what the last wrap replaced; see the wrap section)
history/          the last 14 versions of rolling.md that a wrap or an undo replaced, one file each, named by date (UTC)
worklog.jsonl     what chats logged
state.json        where the last wrap ended (it decides which log entries count as folded into rolling.md), when it ran, and a revision that goes up at every commit and undo
receipts.jsonl    every call to one of the five tools with its arguments, plus its outcome
outbox.jsonl      every approved send and its delivery result
consumed.jsonl    spent form nonces (it only grows)
.state_key        the signing key; forms and wraps each sign with their own key derived from it
.lock             held by the running server, so a second one refuses to start
```

Receipts hold whatever text the chats passed in. They're yours and 0600; protect the directory like you would your shell history.

## Limits

- The HTTP front is anneal-memory's `remote` module: this subclasses the package's HTTP handler to record each request's `MCP-Protocol-Version`, `Mcp-Method` and `Mcp-Name` headers and to send a header-mismatch reply as HTTP 400 (it overrides the handler's private `_send`) (the session refuses a modern request whose header is missing or differs from its `_meta` version, as the 2026-07-28 spec requires) and patches one list at runtime, its supported protocol versions. That module isn't in its frozen public surface, so the dependency is pinned to `>=4.0.2,<4.1`. A new minor of anneal-memory needs a re-check before you move the pin.
- A missing or mismatched `MCP-Protocol-Version` header on a modern request is answered as a JSON-RPC error (-32022) inside HTTP 200, because the package's handler sends the reply. The 2026-07-28 spec says HTTP 400; claude.ai accepted 200 for JSON-RPC errors in our measurements.
- One user, one box. Bearer tokens and one-user OAuth; no accounts, no multi-tenant anything. Hosting other people's data is a separate question this doesn't answer.
- The consent form is only as strong as the token. Whoever holds the bearer token can drive their own client to approve the `outward_send` form themselves. We accept that under the one-user threat model: the form guards against a chat sending text you didn't see, not against you.
- The older protocol era is served (initialize handshake, tools, resources) so existing clients connect, but this server has no form flow for it, so `outward_send` refuses there.
- The wrap isn't a fresh-context rewrite. See above.
- `consumed.jsonl` and `worklog.jsonl` are re-read in full (every answer to a form reads the first; every `log_work`, `orient` and wrap call reads the second), so they slow down as they grow. That's fine for one person. Prune `consumed.jsonl` by hand after the forms in it have expired (`STATE_TTL_S` in `gate.py`).
- Only the first `MAX_PROFILE_BYTES` of `profile.md` are read, and `rolling.md` is read up to `ROLLING_READ_FACTOR` bytes per character of the cap (both in `store.py`). Past its bound the profile is cut without a note, and `orient` shows the start of the rolling memory with a note that it was cut. A wrap refuses a `rolling.md` past its bound (and one it can't read) with the reason and changes nothing: it shows and signs the file from one read, so it takes the whole file or none of it. Shorten the file by hand and wrap again.
- The 2026-07-28 spec's routing headers are required: a modern request without `Mcp-Method`, or a `tools/call`, `resources/read` or `prompts/get` without `Mcp-Name`, or with either differing from the body (`Mcp-Name` may be `=?base64?...?=` encoded), is answered HTTP 400 with JSON-RPC error -32020 and nothing runs. A request in the older era is held to the same rule only for a header it sends. This is the spec's text, read on 2026-11-30; claude.ai's own requests have not been measured against it, so the first claude.ai run after this change is the check.
- A wrap reads `rolling.md` again and is refused, with nothing written, if it changed since the wrap's first read; it then writes `rolling.prev.md`, reads `rolling.md` once more (refused if it changed, `rolling.prev.md` already written), then writes and renames the new file. An editor can't be locked out, so an edit landing during that last write and rename (milliseconds) is still lost; `rolling.prev.md` then holds the version before the edit. `undo` has the same edge between its last read of `rolling.md` and its replace. `--rolling-cap` takes 200 or more.
- Tests: `pip install -e '.[test]' && pytest`. They cover the gate, the wrap, the receipts and the HTTP front, not claude.ai itself.

MIT licensed.
