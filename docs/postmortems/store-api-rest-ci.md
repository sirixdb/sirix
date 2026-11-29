# Bug: store/replace CI checked the wrong response and missed resource ownership

- Fix / issue: [PR #1527](https://github.com/sirixdb/sirix/pull/1527), CI run 46268133358.
- Symptom: REST integration cases failed on creation status; Sonar rejected a volatile mutable
  exception field; mutation analysis exposed missing failure and lifetime observations.
- Trigger: exercise authenticated XML PUTs, authorization-fixture seeding, staged replacement,
  historical collection reads and suspended uploads against the flag-free API.
- Root cause: four authorization fixtures still expected 200 for a creating PUT. XML assertions
  inspected the preceding token response instead of the operation response, masking both creation
  status and DELETE's 204. REST-217 requires creation 201 and replacement 200. XML creation already
  captures that outcome and sets the status after serialization; its 201 expectations remain intact.
  The recovery-failure field held a mutable exception behind volatile publication. It now uses a
  final atomic reference, with one captured value used when admission reports failure.
- Response boundary: OpenAPI promises an echoed body when max node key is at most 5000, but both
  handlers used a strict comparison. Real XML/JSON PUT tests failed at exactly 5000 before the fix
  and passed after the inclusive comparison, also checking 4999/5001, creation and replacement.
- Ownership boundary: a temporary upload crossed a cancellable dispatcher handoff before entering
  its owning finally block. Allocation and deletion now remain in the running writer scope around
  the request-context transfer. Tests cover refusal before acquisition, cancellation after real
  allocation, asynchronously failed open/transfer, parse failure and successful transfer. They
  observe actual files and persisted XML, rather than inspecting the handler source.
- Replacement boundary: database-owned source and companion sessions are excluded from the user
  session pool. A paused derived maintainer still owns a writer; closing its storage first makes
  retirement roll back an already closed transaction. One resource-family boundary now retires
  maintenance and closes both sessions before recording publication or discarding staging.
  Relocation/recovery consume retired families without repeating session cleanup. Source and
  destination path caches are both invalidated: even an absent directory can retain process-wide
  revision offsets from an earlier database instance. Removing destination invalidation caused
  checksum failures in five recovery cases; the invalidation and those tests are retained.
- Query boundary: timestamp selection delegates to the engine's VER-202 floor contract rather
  than correcting it toward a nearer future revision. Returned documents own their reader; empty
  and failed lookups release unreturned readers. XML revision/timestamp cache eviction stays with
  session release, including refused mutations and canonical resource spellings. Latest XML reads
  bypass the historical caches. Tests retain unrelated cached documents and verify real reader
  ownership after backend and parser failures.
- Why tests missed it: token and resource responses formerly both answered 200. Existing lifetime
  cases did not retain a companion reader or bound cache/recovery-owner retention. A yield alone
  did not explicitly establish the intended suspension schedule. Writer tests now queue resumption
  on the scope's event loop, checking both results and failed writes on create/replace. Source
  acquisition tests build their valid query/path before asserting the execution failure.
- Regression evidence: `replacementRetiresDerivedOwnersBeforeTheirDirectoriesMove` passed on
  the fix and failed for both terminal paths with the old retirement order restored. The helper
  verified byte-identical source restoration; patch, commands, exit statuses 0/1, failure excerpt
  and hashes are in `build/ci-resume/retirement-regression-control.log`. Resource-retirement budgets
  warm real caches and register a failed-commit owner as positive controls, then require zero
  additional ownership after terminal operations while preserving an unrelated cached resource.
- Verification so far: the focused runs passed 95 core, 82 query and 43 REST cases without failures
  or skips (`build/ci-resume/current-focused.log` and `current-focused-corrected.log`). The complete
  REST mutation run measured 99 mutants, detected 72 and dispositioned 27 individually reviewed
  equivalents; the semantic disposition checker passed with no stale entries or schema errors
  (`build/ci-resume/acceptance-rest-dispositions.log`). Compiler initial-Unit checks are distinct
  from resumed checks; the terminal failure-forwarding entries state the exact Result protocol and
  single-boundary constant reboxing exception instead of asserting that failure checks are generally
  redundant. Current core/query mutation analysis and final integration/budget checks follow below.
- Final ownership controls: the complete core run detected 164/166 changed-line mutants. The two
  remaining sites now have requirement-derived regression cases selected by the existing
  ResourceReplacementTest association. `build/ci-resume/companion-retirement-control.log` records
  baseline 0 / injected 1 for omission of companion closure on publish and discard.
  `build/ci-resume/companion-offset-control.log` records baseline 0 / injected 1 for omission of
  destination-companion invalidation on both FILE_CHANNEL and MEMORY_MAPPED. The latter warms an
  earlier owner's destination offsets, builds another process's legal interrupted disk state, then
  reads the new independent history; the mutation causes checksum corruption. Both controls
  verify the same restored source SHA-256, recorded with the actual corruption failures in
  `build/ci-resume/companion-offset-failures.json`. These are behavior tests that run under PIT,
  so no killed-out-of-lane or equivalence waiver was added for either site. A subsequent complete
  CI lane must execute the new cases. The final query subset detected all 108 mutants; the earlier
  completed query lane supplies evidence for the query sources unchanged since that run.
- Vision check: preserves explicit atomic history replacement, fail-closed recovery, correct
  historical reads and bounded ownership. Restores existing response contracts; introduces no
  storage format or default change.
- Lesson: [fragment](../lessons.d/store-api-rest-ci.md), collected into [LESSONS.md](../LESSONS.md).

## CI follow-up: Missing lesson metadata

- Symptom / trigger: PR #1527's Changelog fragments check rejected
  `docs/lessons.d/store-api-rest-ci.md` before validating the remaining fragments.
- Root cause: the prose lesson omitted the required `---` / `kind: note` / `---` front matter.
  Both validation and release collection require this metadata to distinguish prose from table rows.
- Why tests missed it: the existing parser regression rejects missing metadata, but exercises
  fixtures rather than every repository fragment. CI first exposed this malformed documentation.
- Regression evidence: `python3 -B .github/scripts/changelog_fragments.py check --base-sha
  f75fb4215dded7056288d1abc3a22afeffbf361a` reproduced exit 2 before the fix. The same command
  returned 0 after adding the note header. All 63 tests passed with `python3 -B -m unittest discover
  -s .github/scripts/tests -p 'test_changelog_fragments.py'`, including
  `ParseFragment.test_missing_front_matter_is_rejected`. The oracle is `changelog.d/README.md`;
  accepting an untyped prose fragment would violate it.
- Lesson: [Collected lessons](../LESSONS.md): validate fragment metadata after documentation edits.
- Vision check: restores the documented release format without changing engine behavior or defaults.
