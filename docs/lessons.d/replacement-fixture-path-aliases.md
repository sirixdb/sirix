---
kind: note
---
## Canonicalize filesystem fixtures and verify injected faults

A temporary path can name the same directory through different symlink spellings. Canonicalize
the existing fixture root before deriving exact fault matchers or cache keys, and verify that each
injected fault actually ran. Exercise the original behavior assertions with a symlinked temporary
root. For recovery diagnostics, retain the small relevant disk facts before recovery can remove
the evidence, emit them only on failure, and preserve the original exception.
See [the replacement fixture postmortem](postmortems/replacement-fixture-path-aliases.md).
