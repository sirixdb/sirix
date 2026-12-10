---
kind: note
---
## Preserve replacement publication ownership

Replacement trusted writer success and directory names without preserving publication ownership.
Propagate writer failures at the shared boundary; validate relocatability, preserve exact recovery
identities, and test live failure/interleaving paths plus cold reopen. Publish recovery decisions
atomically, fail closed on failed scans, quiesce callbacks before metadata locks, and evict readers
by engine-normalized identity before session closure. Evaluate HTTP preconditions before
database/upload acquisition. Compare full key ownership paths and retain unprefixed builtin refusal.
Select parsers by the function input contract, and include explicit boolean casts/constructors in
migration checks. See [Replacement review](postmortems/atomic-replacement-review.md),
`ResourceReplacementTest`, JSON `ReplaceResourceTest` and `RetiredStoreFlagTest`.

- Internal filesystem names must remain bounded when public names are at the filesystem limit.
  Preserve exact user identity in a durable record and test creation, publication, recovery and
  companion/encryption ownership at that limit. Compiled-query diagnostics must assert the intended
  message through argument checking, including every metadata arity.

- Replacement staging must choose a single-commit import independently of creation's checkpoint
  policy. Use a tiny synchronous threshold as a control and assert complete revision-1 content
  and history cardinality through both query and HTTP entry points. Ignore generated uploads.

- A migration guard must precede conversion of trailing arguments too. Exercise complete legacy
  argument lists through compilation and execution, while keeping standard conversion behavior
  for valid new calls and asserting failed metadata validation writes nothing.

- Location and absence are not ownership. Record a companion's identity before moving either
  member, retain that snapshot through replay, and test old/new presence independently at each
  forward and restoration cut. A rebuild must not hide deletion of durable derived history.
