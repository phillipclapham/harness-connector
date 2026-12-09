---
name: wrap
description: Wrap up a work session. Use it when the user says wrap, consolidate or close out.
---

# wrap

1. Call `wrap_begin` at the start of the wrap, even if you called it earlier, then write the new rolling memory from the packet it returned and from nothing else in this conversation. Keep what is still true and still useful. Fold the log entries in. Drop what is finished or superseded. Keep the user's own words where they carry meaning. Plain markdown, under the cap. Do not copy the profile in: it is served separately.
2. Once `wrap_commit` succeeds, tell the user in two lines what changed and what the next chat will see first.
