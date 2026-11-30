---
name: wrap
description: Wrap up a work session. Use it when the user says wrap, consolidate, or close out; it rewrites the rolling memory file from a packet the server hands over.
---

# wrap

The rolling memory is one short file the next chat reads first. A wrap rewrites it. The server never calls a model, so you do the rewrite, and this procedure keeps you to the packet.

1. Call `wrap_begin`. It returns a packet: the current rolling memory, the work log since the last wrap, a character cap, and two values, `base` and `through`.
2. Before you write, check whether this conversation holds anything that belongs in memory and is not in the log. If it does, call `log_work` for each, then call `wrap_begin` again.
3. Write the new rolling memory from the packet only. Do not add anything from this conversation that the packet does not contain. Keep what is still true and still useful. Fold the log entries in. Drop what is finished or superseded. Keep the user's own words where they carry meaning. Plain markdown, under the cap. Do not copy the profile in: it is served separately.
4. Call `wrap_commit` with `text` (the new rolling memory), `base` and `through` exactly as `wrap_begin` returned them. If it refuses, read the reason: a stale `base` means start over from `wrap_begin`; over the cap means shorten and commit again.
5. Tell the user in two lines what changed and what the next chat will see first.

The previous rolling memory is kept as `rolling.prev.md`, and every call is written to the receipts log, so a bad rewrite is recoverable.
