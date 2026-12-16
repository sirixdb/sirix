---
kind: note
---
# Name the side in a two-endpoint parameter, and test the premise a rule leans on

A parameter called only `kind` in a comparison that holds two readers does not say
which endpoint it describes, and callers will disagree: one passes the old kind, which
makes a mismatch guard meaningful, another the new kind, which makes it trivially
false and lets the wrong accessor decode a stored value. Name it `oldKind`, and read
each endpoint with its own kind even where an invariant says the two agree. When a
requirement rests on such an invariant, assert the invariant itself: here, that a
JSON type change receives a fresh node key even across a revert. Verify a claimed
trigger by executing it before recording a reachable bug.
See the [old-side kind postmortem](postmortems/2026-12-diff-read-old-side-kind.md).
