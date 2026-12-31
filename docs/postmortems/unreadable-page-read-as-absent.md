# Bug: an unreadable page was answered as absent data

- Fix / issue: [FMT-248](../../spec/FMT-disk-format.md#fmt-248--a-page-that-cannot-be-read); found by the audit of the storage format (item S1); pull request 1726.
- Symptom: a value on a damaged overflow page disappeared. `moveTo` returned `false`, so a traversal
  ended early or skipped the value, and no error was raised. Opening a path summary with such a page
  never ended and filled the heap.
- Trigger: one flipped bit in the length word of an overflow page. Path nodes lie on overflow pages when
  the resource keeps path statistics.
- Root cause: the reads caught the exception of the storage and returned null or `false`, which is the
  answer for a record that does not exist. The path summary's level-order axis then ignored the
  `false`: the reader still stood on the parent, so the parent became its own first child and the
  traversal began again.
- What the 1.0 storage base had solved before this repair: `getValue`, the slot lookups,
  `PathSummaryReader.moveTo`, the cursor's `moveToLegacy` and the loader of HOT pages no longer turn the
  error into an absent record, and every reference to a page has a checksum
  ([FMT-249](../../spec/FMT-disk-format.md#fmt-249--which-references-carry-a-checksum)), so that a
  flipped bit that still decodes is found as well.
- What was still open there: the error named neither the resource nor, for most checks, the page. The
  index builders logged the error and left out the entry. `sdb:valid-from` and `sdb:valid-to` answered
  the empty sequence, the JSON comparison left out the path, a scan took an unreadable path summary for
  one that scopes nothing. An `IllegalArgumentException` of a decoder still became an absent record. A
  REST query answered 400, as if the request were at fault, and the MCP tools gave no code.
- Why tests missed it: the corruption tests asked the storage reader, which failed correctly. None asked
  a query, a comparison or an index build for the damaged value, and none compared the message with the
  page that was damaged.
- Fix: one mechanism. Each page read of the storage reader goes through one helper that names the page,
  the resource and the database (`UnreadablePage`); it runs only after a read failed. A check that knows
  only the page, such as the one of a checksum list, gets the rest of the name there. The catches that
  made an answer from the failure are gone. The axis refuses a link that leads nowhere.
- Regression test: `NamedUnreadablePageTest`, `EveryDamagedPageTest`, `UnreadablePagePropertyTest`,
  `UnreadablePathSummaryTest`, `UnreadablePageQueryTest`, `UnreadablePageToolTest` and the unreadable
  page case of `RequestFailureHandlingTest`.
  On the storage base without the repair all 16 other cases of the first three classes fail: 15
  because the failure names no page or no failure comes, one because an index is built over the
  unreadable value. The case that opens a path summary without one of its nodes never ends there.
  The new classes for queries, MCP and REST fail there as well: 6 of 11 query cases, two of which got an
  answer without any error, the MCP case, and the REST case, which got the generic message.
- Lesson: "absent" and "unreadable" are two answers. See [LESSONS.md](../LESSONS.md).

## Work of the ordinary read and commit

Counted on one thread without a top compilation tier, for a JSON resource of 20,000 records, before and
after the repair. Reads and octets are those of the process. They are the same for every operation; the
allocation differs by less than 0.1 percent in both directions, as it does between two runs of one build.

| Operation | Allocated bytes | Reads | Octets read | Octets written |
|---|---|---|---|---|
| Move to a cached record (`ReadableRecordAllocationBudgetTest`) | 0.24 | 0 | 0 | 0 |
| Value of 60,000 characters, pages cached (the same test) | 120,296 | 0 | 0 | 0 |
| Point lookup in a value index, cached | 5,512 | 0 | 0 | 0 |
| Open a transaction and read one record, caches empty | 79,400 | 8.7 | 20,412 | 0 |
| Value of 60,000 characters, caches empty | 313,500 | 13 | 93,160 | 0 |
| Open the path summary, caches empty | 591,300 | 12 | 34,665 | 0 |
| Insert a member and commit | 528,500 | 34.4 | 32,085 | 18,995 |
| Rename a member and commit | 612,300 | 34.4 | 32,843 | 19,227 |

## Choices a maintainer could make differently

| Choice | Taken | The other one and its price |
|---|---|---|
| Requirement | FMT-248 is extended; the separate requirement that the pull request had added is left out | Two requirements for one rule, and two places to keep the same |
| Type of the error for an index page | `SirixIOException` with the named `SirixCorruptionException` as its cause, as the storage base has it | `IllegalStateException`, as in the pull request: more projection routes would decline and answer from the document, but a caller would meet two types for one fault |
| Message for a REST client | names the page offset, the resource and the database, never a path | the generic 500 message: tells the client less, and an operator has to find the log |
| A damaged page during an index build | the build fails | complete it and list the entries left out: needs a stored mark, because an index without it answers wrongly |
