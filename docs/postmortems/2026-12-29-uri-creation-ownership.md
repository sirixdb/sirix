# Bug: URI acquisition precedes database ownership

- Fix / issue: R1, JAPI-311 and TXN-617.
- Symptom: An occupied incomplete database path could report an input error, or open a remote
  input, instead of refusing the occupied path and naming its contents.
- Trigger: Create from an unreadable URI with `bt/other.txt` already present.
- Root cause: A separate existence check recognized only complete databases; URI acquisition
  happened before the atomic creation boundary. The preflight also left a race with other creators.
- Why tests missed it: Existing coverage of incomplete paths used string creation; URI coverage
  exercised complete databases rather than observing remote acquisition on an incomplete path.
- Regression test: `UriCreationOwnershipTest` observes HTTP requests, input closure after a second
  acquisition fails, zero resources at acquisition, name reuse after rollback, and successful loads.
  Focused execution is recorded by the review phase; no fail-before run was performed because this
  phase permits only one final verification round.
- Lesson: Defer store-owned input acquisition into the same ownership boundary as creation;
  a separate existence check cannot reserve a name. See
  [lesson fragment](../lessons.d/uri-creation-ownership.md) and [lessons](../LESSONS.md).
