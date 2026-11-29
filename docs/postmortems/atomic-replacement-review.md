# Bug: replacement could publish failed or unusable staging

- Fix / issue: review findings R1–R10 on the store/load API change; TXN-405.
- Symptom: replacement could delete a valid old history after a swallowed writer failure,
  publish path-bound RAM or encrypted content that could not be reopened, or temporarily hide the
  target from live callers. Recovery could redirect a trailing-space name to an unrelated resource.
  Empty JSON targets failed before replacement/drop, published ID lookups were missing, and lexical
  prefix matching both missed retired calls and rejected unrelated application functions.
- Trigger: malformed JSON sources or storage failures; IN_MEMORY staging; encrypted replacements;
  interrupted publication of `orders ` beside `orders`; concurrent listing between renames; rename
  failures; empty documents; statically boolean fourth arguments and rebound function prefixes.
- Root cause: publication trusted normal return from a writer that swallowed errors, validated only
  the predecessor's storage, and treated directory relocation as sufficient for path-owned state.
  Listing, failure restoration and ID registration did not share the publication contract.
  Recovery normalized a name that is an exact persisted identity. Query lifecycle used document
  presence as session ownership, and migration refusal guessed names before namespace resolution.
- Fix: propagate shared writer failures; validate persistent staging for live and recovered publish;
  rebind replacement-family encryption paths during settings decoding while preserving ordinary external keys; preserve and cross-check
  decision names; synchronize listing; restore failed moves and refuse access if restoration fails;
  release sessions directly; resolve declared namespaces and recognize language boolean forms;
  restore name/ID mappings as resources move.
- Why tests missed it: existing cases covered successful content, absent sources and constructed
  crash states, but omitted malformed acquired sources, storage failure, encrypted recovery, RAM
  staging, live relocation failure/listing interleavings, empty targets and namespace rebinding.
  Follow-up compatibility tests retain explicit external encryption keys and use Brackit's real
  default function-namespace resolution rather than an alias.
- Regression tests: `ResourceReplacementTest`, JSON `ReplaceResourceTest`, and `RetiredStoreFlagTest`
  execute public engine/query interfaces. TXN-405 supplies the old-history/new-history oracle;
  the approved migration contract supplies the compile-time oracle. No pre-fix run was made because
  this review round requires all fixes before one focused verification. Added cases reject silent
  publication, missing names, broken ID lookups, unreadable content and execution-only refusal.
- Verification command: `./gradlew :sirix-core:test --tests io.sirix.access.ResourceReplacementTest
  :sirix-query:test --tests io.sirix.query.function.RetiredStoreFlagTest
  --tests io.sirix.query.function.jn.io.ReplaceResourceTest`.
- Verification result: 88 focused engine/query cases passed, with no failures or skips.\n- Vision check: preserves the engine's bytes, result and historical-read contracts during the
  captain-approved explicit history replacement; introduces no new product default.
- Lesson: see [Lessons](../LESSONS.md). Mutation execution remains owned by the outer validation
  phase; associations include the new regression coverage.
