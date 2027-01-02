# Specification changes

## 1.0.0 (unreleased)

- Add [FMT-290](FMT-disk-format.md#fmt-290--long-posting-lists) and
  [FMT-291](FMT-disk-format.md#fmt-291--keys-of-the-live-names): a posting list of more
  than 64 node keys and the keys of the live names of a dictionary are stored as packed gaps, no longer in the
  internal form of a library. FMT-235 and FMT-246 name them. The design is in [PACKED_GAPS.md](../docs/PACKED_GAPS.md).
- Amend CONF-102: `hashFunction` is the exact text `XX3`, and every other one is refused by name.
- Amend [FMT-253](FMT-disk-format.md#fmt-253--slot-directory-templates-and-heap): a template number that the page does not
  have, offsets of a template out of order and the bit of a left out hash on a kind without one are refused.
- Clarify [FMT-246](FMT-disk-format.md#fmt-246--a-length-is-compared-with-the-bytes-that-remain): what the checksum of a page proves about a
  length, and when only the comparison finds a wrong one.
- Add [FMT-298](FMT-disk-format.md#fmt-298--byte-handlers-order-deflate-and-lz4) to FMT-300: the order of the byte
  handlers, the parameters of deflate, LZ4 and the encrypted stream with their public specifications, and one
  table of every assigned page kind, record kind, index type and revision-root slot. They describe the bytes a 1.0
  writer already stores.
- Correct the notes of FMT-201 and FMT-601, the row `hashFunction` of CONF-102 and the date in the head of the
  chapters, which named a freeze in the past.
- Amend [FMT-246](FMT-disk-format.md#fmt-246--a-length-is-compared-with-the-bytes-that-remain) and FMT-245. The rule that a
  length is compared with the bytes that remain holds for every length and number of entries inside a record, with the
  end of the record as the bound, at the decode of its page or chunk, and for the largest path number and the level of a path. A record page whose
  header names two heap sizes, or another one than its records have, is refused.
- Add [FMT-250](FMT-disk-format.md#fmt-250--numbers-and-lanes-of-a-record-page) to FMT-259 and FMT-292 to FMT-297. The inside of a record
  page is specified: its parts and frames, slot directory, templates and heap, each form of the columns of node keys
  and path numbers, each region, the records on overflow pages, and the fields of every record kind. They describe
  the bytes a 1.0 writer already stores.
- Amend [FMT-203](FMT-disk-format.md#fmt-203--optional-page-extensions), FMT-216, FMT-220,
  FMT-245, FMT-307, FMT-403 and FMT-501, where a decoder written from the text alone read them differently: the form of the length of an
  extension block, the empty token at the end of a Sirix LZ77 frame, the codec of a region that is stepped over, the
  name of a header flag, the order of dictionary ids of a sorted load, the hash forms a reader knows, and the count in the root of a path
  summary, which is 0.
- Add [QRY-817](QRY-query-execution.md#qry-817--a-function-of-sirix-goes-before-one-of-brackit-with-the-same-name). A query calls Sirix's
  function of a name that Brackit has too, whatever the process did before.
- Amend [TXN-703](TXN-transactions-durability.md#txn-703--depth-one-async-commit-pipeline). An operation that reads the state
  of a commit that is still being hardened waits for it, and does not fail.
- Amend [TXN-914](TXN-transactions-durability.md#txn-914--json-array-projection-membership-and-maintenance). The value of a
  field of an XML projection, that a change directly inside its element reaches its row, and that the index follows the new
  paths after a rename. The stored form is unchanged.
- Amend [TXN-707](TXN-transactions-durability.md#txn-707--a-commit-in-the-background-ends-in-bounded-time), clause 3.
  Only the step whose time has run out is given up. A part that goes on at that moment is not.
- Amend [TXN-703](TXN-transactions-durability.md#txn-703--depth-one-async-commit-pipeline). A page is written before its
  commit only if the revision before it is published; a hardening that has failed does not let it pass.
- Amend [FMT-263](FMT-disk-format.md#fmt-263--value-classes): what a read of a stored time may cost, and that a comparison
  with one makes no array. No image changes.
- Amend [FMT-269](FMT-disk-format.md#fmt-269--room-left-in-the-row-form): header flags `0x10` and `0x20`, listed value `7` and the record kinds 1, 2, 3, 7, 8, 9 and 13 in a shape are
  reserved by name for labels, hashes and XML. They were refused before; the refusal says now what they are for. No image changes.
- Add [FMT-280](FMT-disk-format.md#fmt-280--what-a-change-costs): what a change of a stored document may cost in bytes, pages and
  fragments. No image changes.
- Amend [QRY-208](QRY-query-execution.md), rule 10: a column that its index marks because a record holds an array in it
  is refused for every selection, without reading the path summary.
- Add [FMT-278](FMT-disk-format.md#fmt-278--packed-text-columns): a text column of a row page can have the numbers or the
  letters of its texts in bits. Bits 1 and 6 of a text descriptor, which FMT-262 and FMT-269 kept free, say so. Amend FMT-272, rule 3: every thread can read and
  release a page that another one opened, whatever its size.
- Add [FMT-279](FMT-disk-format.md#fmt-279--scans-read-rows) and amend rules 11 and 12 of
  [FMT-272](FMT-disk-format.md#fmt-272--row-pages-are-read-in-place): a scan reads the values of a path from the
  rows of a page, in lanes, and no longer from the slotted form of the page. The requirement bounds its work.
- Add [FMT-260](FMT-disk-format.md#fmt-260--row-page) to
  [FMT-273](FMT-disk-format.md#fmt-273--no-record-is-lost-by-the-row-form): the row form of document pages. A
  page says what its rows have in common once, by the number of a shape in a table of the resource, and packs the
  rest; times are numbers. Page kind 22 is such a page, page kind 23 and slot 14 of the revision root hold the
  shape table. The writer gives a page the row form when that is no larger.
- Amend FMT-220, FMT-260, FMT-262, FMT-263 and
  [FMT-269](FMT-disk-format.md#fmt-269--room-left-in-the-row-form) before a writer emits page kind 22. Flag `0x04` of
  its envelope is reserved for a compressed body, with the codec, the length and the dictionary number in front of it.
  The place of the dictionary number inside the body is free again. Value class 16 and bit 1 of a text
  descriptor are reserved. No image changes.
- Amend [FMT-265](FMT-disk-format.md#fmt-265--choice-of-the-form-and-limits): a row page may take what the slotted form counts for and need not
  save a tenth, and a page whose first rows share no shape gets the slotted form at once: after 64 records if it knows none of their shapes, after 256 if it knows fewer than one in eight.
  The bytes of both forms are the same as before.
- Amend [FMT-265](FMT-disk-format.md#fmt-265--choice-of-the-form-and-limits), FMT-267 and FMT-271: when a page is asked for
  its form, for every way that writes pages; what is compared; what becomes of a row page that changes; and that a page
  in the spill file of a transaction adds no shape before it is stored. A
  text that was compressed with FSST no longer keeps a page in the slotted form by itself.
- Amend [TXN-911](TXN-transactions-durability.md#txn-911--path-summary-consistency-after-every-write): it says that the
  path summary stays consistent also after a transaction has written pages before its commit.
- Add [QRY-817](QRY-query-execution.md#qry-817--a-function-of-sirix-goes-before-one-of-brackit-with-the-same-name). A query calls Sirix's
  function of a name that Brackit has too, whatever the process did before.
- Amend [TXN-912](TXN-transactions-durability.md#txn-912--a-write-takes-effect-or-is-refused), clause 3. An index whose creation
  fails leaves no definition in the catalogue, and an index that can never be built is refused.
- Amend [QRY-940](QRY-query-execution.md#qry-940--an-index-gives-what-the-scan-gives). A query and an update give the same in a
  resource without a path summary.
- Add [TXN-924](TXN-transactions-durability.md#txn-924--what-the-cursor-of-a-writer-reads). The cursor of a writer never reads
  memory that its page has given back or that the flush writes over. The stored form is unchanged.
- Amend [TXN-703](TXN-transactions-durability.md#txn-703--depth-one-async-commit-pipeline). An operation that reads the state
  of a commit that is still being hardened waits for it, and does not fail.
- Amend [TXN-914](TXN-transactions-durability.md#txn-914--json-array-projection-membership-and-maintenance). The value of a
  field of an XML projection, that a change directly inside its element reaches its row, and that the index follows the new
  paths after a rename. The stored form is unchanged.
- Amend [TXN-707](TXN-transactions-durability.md#txn-707--a-commit-in-the-background-ends-in-bounded-time), clause 3.
  Only the step whose time has run out is given up. A part that goes on at that moment is not.
- Amend [TXN-703](TXN-transactions-durability.md#txn-703--depth-one-async-commit-pipeline). A page is written before its
  commit only if the revision before it is published; a hardening that has failed does not let it pass.
- Amend [TXN-314](TXN-transactions-durability.md#txn-314--what-a-flush-writes-before-the-commit). Samples for the symbol
  table leave a page and its references as they are. The stored form is unchanged.
- Amend [TXN-707](TXN-transactions-durability.md#txn-707--a-commit-in-the-background-ends-in-bounded-time), clause 3.
  The background part of a commit that has just finished is not given up.
- Amend [TXN-314](TXN-transactions-durability.md#txn-314--what-a-flush-writes-before-the-commit). A page that a flush
  cannot write is read from the log until the commit, and no earlier copy of its records answers for it.
- Amend [FMT-502](FMT-disk-format.md#fmt-502--reference-counts-of-paths-and-names). The counts of names and paths are
  the same whichever way the nodes were written, also after a bulk import with any number of names.
- Amend [TXN-914](TXN-transactions-durability.md#txn-914--json-array-projection-membership-and-maintenance). One
  transaction may build a projection and edit the document; the size of a value does not decide whether it can commit.
  An edit may replace a side page that the batch of the build still owns; what that leaves unused is stated.
  Index maintenance in the middle of an operation does not wait for the background flush.
- Amend [TXN-915](TXN-transactions-durability.md#txn-915--who-sets-the-flag-of-a-repeated-name). Clause 5 names the only
  case in which a write sets a flag without a repetition.
- Amend [TXN-909](TXN-transactions-durability.md#txn-909--what-a-nodes-hash-covers) with clauses 7 to 9, and TXN-910. The
  hash of a named record covers the text of its name and no longer the key of the name, which another name can get
  later. Comparisons of two revisions compare names and not keys. Stored hashes of named records change.
- Amend [FMT-218](FMT-disk-format.md#fmt-218--update-diff-sidecar-identity). A change file holds every change of its
  commit, also what a bulk import has built, or the commit writes none.
- Amend [TXN-404](TXN-transactions-durability.md#txn-404--explicit-truncate): path summaries are among what is
  kept in memory under a revision number.
- Amend [TXN-404](TXN-transactions-durability.md#txn-404--explicit-truncate). Until its rollback or its close, a transaction
  that has truncated refuses every change and every commit, and its timed commit passes.
- Amend [TXN-506](TXN-transactions-durability.md#txn-506--a-close-waits-for-the-change-in-progress) with clause 7. A close,
  a commit and a truncation take their locks in one order, and the background part of a commit needs none of them.
  Clause 8: a move of the cursor beside a close may fail, the close may not.
- Amend [TXN-105](TXN-transactions-durability.md#txn-105--waiting-for-the-writer-permit) with clause 6. The timer of a
  writer that commits after a time starts when the writer is open and registered.
- Amend [FMT-249](FMT-disk-format.md#fmt-249--which-references-carry-a-checksum), FMT-241 and FMT-404. A reference to an
  overflow page has a CRC32C in four bytes, hash form 4, and no longer an XXH3-64 in eight, form 1. Its key is a frame
  number, the offset divided by eight, in the smallest width from 1 to 8 bytes that holds every one of the page.
- Amend [FMT-503](FMT-disk-format.md#fmt-503--the-entry-of-a-removed-name), FMT-701, FMT-703, FMT-704 and
  [TXN-406](TXN-transactions-durability.md#txn-406--a-history-copy-carries-the-last-revert-revision). A copy of a
  history has the kept entries of removed names with their keys, and an export states them.
- Amend [TXN-404](TXN-transactions-durability.md#txn-404--explicit-truncate) and TXN-705 clause 1. A truncation has
  three outcomes: not happened, in doubt from the first beacon write to the last, or happened, whatever fails after
  it. In each the process answers for every revision as a new process does.
- Add [TXN-707](TXN-transactions-durability.md#txn-707--a-commit-in-the-background-ends-in-bounded-time). Whatever
  ends the background part of a pipelined commit, a call that waits for it returns in bounded time with a known
  outcome, the writer refuses further writes, and its close works.
- Add [TXN-708](TXN-transactions-durability.md#txn-708--a-background-flush-depends-on-no-serializer-thread). A
  background flush ends with every page written whatever becomes of the threads that encode pages for it. A
  writer that finds no place for its flush, because lost flushes of idle writers hold them or the pool stands
  still, writes it itself.
- Add [QRY-208](QRY-query-execution.md#qry-208--the-vectorized-route-decides-where-as-the-interpreter-does). The
  vectorized route decides every condition of a `where` clause as the interpreter does, for null, numbers, texts,
  arrays and objects, or hands the query over before it has given a result. A text is not comparable with a number
  or a boolean by `ne` either.
- Add [QRY-209](QRY-query-execution.md#qry-209--the-pages-a-scan-leaves-out-belong-to-one-revision). The pages that
  a scan remembers for the next one are used for the same revision only.
- Add [TXN-710](TXN-transactions-durability.md#txn-710--a-removal-needs-bounded-memory). Removing a subtree needs a
  memory pool that does not grow with the subtree, also when the document has indexes, and a crash in the middle
  leaves the revision before whole. TXN-709 no longer names the removal as open.
- Add [QRY-941](QRY-query-execution.md#qry-941--an-index-does-not-change-an-update). An update of a JSON document has
  the same effect, or is refused with the same error, whether the document has an index or not.
- Add [QRY-940](QRY-query-execution.md#qry-940--an-index-gives-what-the-scan-gives). A CAS, PATH or NAME index
  gives the items that the same path or filter gives without it. The served forms, null, errors, the order of the
  answer and the permitted work are stated.
- Amend [FMT-237](FMT-disk-format.md#fmt-237--change-log-slab-columns). A slab of any permitted size is stored in
  full, a string with half a surrogate pair is refused, and so are string bytes that are not UTF-8. The form of a
  slab does not change.
- Add [QRY-930](QRY-query-execution.md#qry-930--an-answer-about-an-item-does-not-depend-on-what-was-asked-before) and
  [QRY-931](QRY-query-execution.md#qry-931--the-path-of-an-item-names-its-place). A function answers for its own
  item in any order of evaluation, a sequence gives its items on every pass, and every array element has a path.
- Add [CONF-116](CONF-configuration.md#conf-116--an-empty-member-name-in-a-json-path). A member with the empty name
  has a form in a JSON path, `.""` in front of another step and nothing at the end, so an index can be made for it.
- Add [TXN-711](TXN-transactions-durability.md#txn-711--creating-an-index-needs-bounded-memory). Creating an index
  needs a memory pool that does not grow with the document, and stores what it stored before.
- Add [TXN-709](TXN-transactions-durability.md#txn-709--an-import-needs-bounded-memory). An import needs a memory
  pool that does not grow with the document, also while it stores counts and hashes behind the shredder.
- Add [QRY-206](QRY-query-execution.md#qry-206--a-grouping-answers-for-any-number-of-groups) and
  [QRY-207](QRY-query-execution.md#qry-207--a-membership-test-decides-alike-in-front-of-every-result). A grouping
  answers for any number of groups, by the text of the field, and a membership test in an array selects the same
  records in front of an aggregate, a grouping and a count.
- **REST-229** (new): the insert positions of an update, for every kind of XML and JSON node. A combination that is not possible is answered 400 with the reason.
- **QRY-811** (new): a JSON document node in a query result is written as the value the document holds, by every serializer and also inside constructed values.
- Add [QRY-810](QRY-query-execution.md#qry-810--following-and-preceding-from-an-attribute): what follows an
  attribute begins with the content of its element, and what precedes it is what precedes its element.
- Add [JAPI-321](JAPI-java-api.md#japi-321--the-statistics-of-an-xml-path-are-about-the-values-it-has): the
  path statistics of an XML resource follow moves and renames and leave comments and processing instructions
  out.
- Amend [JAPI-316](JAPI-java-api.md#japi-316--a-text-that-joins-its-neighbour-leaves-the-indexes): a moved
  text is in the value indexes at its new place only, also when it joins a text there.
- Add [TXN-315](TXN-transactions-durability.md#txn-315--a-load-that-fails-commits-no-part): a load, a content
  handler or a subtree copy that fails after it changed the document leaves the transaction rollback-only; one
  that changed nothing leaves it usable.
  [JAPI-315](JAPI-java-api.md#japi-315--the-content-of-an-xml-import-stands-at-the-asked-place) now says so
  with and without a following text, and
  [JAPI-304](JAPI-java-api.md#japi-304--an-xml-document-has-at-most-one-root-element) that a query applies its
  inserts before its deletes.
- Amend [REST-223](REST-api.md#rest-223--commit-metadata-of-an-update): an XML update without `nodeId` acts on
  the root element whatever stands before it, and on the first node of a document without one.
- Amend [TXN-404](TXN-transactions-durability.md#txn-404--explicit-truncate): path summaries are among what is
  kept in memory under a revision number.
- Amend [JAPI-310](JAPI-java-api.md#japi-310--an-import-ends-and-holds-exactly-the-imported-document):
  `xmlns=""` agrees with an element without a prefix and without a namespace, in a rename and at the end of
  an import.
- Add [QRY-809](QRY-query-execution.md#qry-809--a-step-that-leads-nowhere-selects-nothing): a step from a
  node that has nothing on the axis selects nothing, from a document node above all. `sdb:select-parent` and
  `sdb:path` of a document node are empty.
- Add [QRY-808](QRY-query-execution.md#qry-808--every-declared-form-of-an-index-creating-function-works): an
  argument that an index-creating function does not get means every path, every name, or `xs:string`.
- Add [QRY-807](QRY-query-execution.md#qry-807--the-shell-loads-its-default-document-as-the-type-the-caller-names):
  the shell loads its default document as XML or JSON, as the caller names it, from a path or a URI.
- Amend [TXN-401](TXN-transactions-durability.md#txn-401--rollback-state): where the cursor stands after
  each call that puts a write transaction back on a retained revision. Inserting a subtree with the
  cursor on no node fails at once. No stored byte changes.
- Add [FMT-505](FMT-disk-format.md#fmt-505--the-type-name-of-an-xml-resource): the name `xs:untyped`, the type of
  every XML node, is entered once per resource, with the count 1 in each of the four name dictionaries,
  where each commit counted it once more. Stored counts change, the form of a record does not. An XML
  commit that changes no name writes no name page.
- Add [FMT-506](FMT-disk-format.md#fmt-506--the-flag-of-a-repeated-member-name) and
  [TXN-915](TXN-transactions-durability.md#txn-915--who-sets-the-flag-of-a-repeated-name). A path class says in a bit that
  was always 0 whether an object has its name twice, and every write keeps it so. Amend FMT-701 and FMT-704: an export
  carries the flag of each revision.
- Add [FMT-504](FMT-disk-format.md#fmt-504--the-names-of-a-path-class): a path class stores -1 for a namespace it
  does not have, where it stored 0, and for every other part of its name the key that the part has in the
  dictionary. A key takes four bytes either way. [TXN-921](TXN-transactions-durability.md#txn-921--a-value-is-stored-exactly-or-the-call-fails)
  names JAPI-318 for what an XML import stores.
- Add [JAPI-320](JAPI-java-api.md#japi-320--one-interpretation-of-a-document-type-definition): one
  interpretation of a document type definition for every way in. The internal subset is applied as XML
  1.0 demands of a processor that does not validate; nothing outside the document is read; what is not
  supported is refused by name; expansion is bounded. The option `ignoreExternalDefinitions` loads a
  document without the definitions it names outside itself. No stored byte changes its form.
- Extend [TXN-701](TXN-transactions-durability.md#txn-701--async-flush-semantics): an import writes at most a fixed
  number of record pages more than it makes, by the rule of TXN-314. No stored byte changes its form.
- Extend [OPS-101](OPS-operations.md#ops-101--supported-platforms) and
  [NATIVE-503](NATIVE-embedded-c-api.md#native-503--pinned-toolchain-dependencies-and-cpu-target).
  The native x64 binaries and the shared library require CLMUL beside x86-64-v3, run CRC32C on the
  processor's instruction, and are checked for it on the built file. arm64 is unchanged.

- Add [TXN-916](TXN-transactions-durability.md#txn-916--rows-and-cells-of-an-xml-projection): which rows
  an XML projection has, and what a field that is missing, empty, repeated, mixed, namespaced or not
  of the declared type gives. Add
  [FMT-312](FMT-disk-format.md#fmt-312--column-flags-row-keys-and-labels-of-an-xml-projection): what the column flags,
  row keys and order labels mean on an XML projection. No stored byte changes its form.
- Amend [TXN-914](TXN-transactions-durability.md#txn-914--json-array-projection-membership-and-maintenance).
  The record path of a JSON projection must end in an array. Every way to define a projection refuses
  another path before anything is written. XML projections are not affected. No stored byte changes
  its form.
- Add [TXN-913](TXN-transactions-durability.md#txn-913--restricted-index-membership-follows-a-retained-path-class).
  On an exclusive XML rename, restricted PATH and CAS indexes follow changes in matching path
  expressions even when numeric path class keys remain stable. No stored byte changes its form.

- Extend [TXN-911](TXN-transactions-durability.md#txn-911--path-summary-consistency-after-every-write).
  A rename that gives descendants new path classes also moves their PATH and CAS postings.
  No stored byte changes its form.
- Add [VER-209](VER-versioning-bitemporal.md#ver-209--commit-metadata-belongs-to-its-own-revision).
  The message, author and timestamp of a revision describe the commit that published it. A commit
  without a message has none, also after a revert, a truncate, an automatic commit or a failed
  attempt. No stored byte changes its form.
- Amend [QRY-901](QRY-query-execution.md#qry-901--an-xndiff-script-applied-to-the-first-revision-yields-the-second):
  a script replaces a root element that gives way to another one, and the nodes beside the root element
  are compared also when the first top-level node is unchanged.
- Add [JAPI-316](JAPI-java-api.md#japi-316--a-text-that-joins-its-neighbour-leaves-the-indexes): a
  text that joins the text before it leaves the value indexes and the path statistics. No stored byte
  changes its meaning; an index built by an older version can still hold such entries.
- Add [JAPI-314](JAPI-java-api.md#japi-314--an-xml-replacement-is-one-change): an XML replacement is one
  change. The node is removed first and the content inserted in its place, inside one publication
  scope; nothing is inserted beside the old node, and a failed replacement is in no revision. No stored
  byte changes.
- Add [JAPI-315](JAPI-java-api.md#japi-315--the-content-of-an-xml-import-stands-at-the-asked-place):
  the content of an XML import stands at the asked place whatever its first node is. No stored byte
  changes.
- Add [JAPI-317](JAPI-java-api.md#japi-317--the-cursor-after-an-xml-removal): the node the cursor is on
  after the removal of an XML node, also when the transaction changed that node before. No stored byte
  changes.
- Add [JAPI-304](JAPI-java-api.md#japi-304--an-xml-document-has-at-most-one-root-element): an XML
  document has at most one root element. Whether an element may become a child of the document node
  depends on the document, not on the position the caller names, for single nodes, moves, copies,
  imports and replacements alike. A refused element changes nothing, a replaced root element goes
  before the new one comes, and a failed call of the node API releases its writer.
  [REST-209](REST-api.md#rest-209--error-status-and-safe-response) answers such a refusal with 400.
  [JAPI-303](JAPI-java-api.md#japi-303--xml-subtree-copies-are-exact) refers to it for the place of a
  copied element. No stored byte changes.
- Amend [FMT-249](FMT-disk-format.md#fmt-249--which-references-carry-a-checksum), FMT-241 and FMT-404. A reference to an
  overflow page has a CRC32C in four bytes, hash form 4, and no longer an XXH3-64 in eight, form 1. Its key is a frame
  number, the offset divided by eight, in the smallest width from 1 to 8 bytes that holds every one of the page.
- Amend [JAPI-303](JAPI-java-api.md#japi-303--xml-subtree-copies-are-exact). The first node of an XML import stands
  at the place the call names, whatever its kind. A comment or processing instruction before the root element, and
  the root element with it, stood below the node they should stand beside.
- Amend [FMT-249](FMT-disk-format.md#fmt-249--which-references-carry-a-checksum), FMT-275 and
  [TXN-921](TXN-transactions-durability.md#txn-921--a-value-is-stored-exactly-or-the-call-fails).
  Reset discards prior fragment checksums, refusal of an unreserved projection key leaves the value page
  unchanged, and a refused single-node call leaves the mutation count and automatic-commit state unchanged.
- Add [FMT-274](FMT-disk-format.md#fmt-274--value-page) to FMT-277 and amend FMT-227 and FMT-307: the symbol
  tables and the whole text values of projections stand below a value page of their own, revision root slot 15,
  page kind 24 and index type 15, at the same numbers in JSON and XML. The name page holds names and NAME
  indexes, and the first NAME index of a user is number 1 in JSON and 4 in XML.
- Amend [FMT-249](FMT-disk-format.md#fmt-249--which-references-carry-a-checksum) and FMT-228 to FMT-230. The
  checksums of the older fragments of a page stand once, in the page that follows them, behind envelope flag
  `0x40`, and no longer in every parent page. Hash form 3 of a reference block replaces form 1.
- Amend [VER-209](VER-versioning-bitemporal.md#ver-209--commit-metadata-belongs-to-its-own-revision). The bytes of
  the predecessor's message do not occur in what a commit without a message writes, and the number of bytes it
  writes differs by fewer than 64 whatever that message is; it no longer has to be the same number. With the compact
  parent pages a page stores a place in the file in as many bytes as the number needs, and a message of 32 KiB in
  the predecessor moves the places of the next commit: its revision root page had 191 bytes instead of 186, every
  other page was equal, and the message was not in it.
- Amend [FMT-604](FMT-disk-format.md#fmt-604--aggregate-part-chunks-limits-and-refusals). A leaf of the aggregate
  tree splits at 10,320 bytes of slots, five full chunks, and no longer at 4,128. With two chunks the trees of a
  small store had 19,000 and 20,000 leaves of one or two slots after 10,000 publications, under roots of height 10
  and 13; a publication of one record read more leaves and more nodes than without the compact form and took 5.0 %
  and 3.6 % more instructions after 2,000 and 10,000 publications. With five chunks it takes 12.8 %, 1.6 %, 10.9 %
  and 15.0 % fewer after 200, 800, 2,000 and 10,000, makes 4.5 % to 17.7 % fewer read calls, and the store grows by
  89,194 bytes for one commit and its publication where it grew by 116,457 without the compact form; four chunks
  made 4.1 % more read calls after 200 publications, six 1.6 %, and 16 chunks or no limit take 14 % to 37 % more
  instructions at every mark. The requirement holds the whole table. The limit stays a rule of the writer: a reader
  accepts a leaf of any size up to the size of a page, and no stored byte changes its meaning.
- Add [FMT-311](FMT-disk-format.md#fmt-311--what-a-hot-insert-checks-before-its-pages-enter-the-transaction-log).
  An insert into a HOT index which makes a node judges what it made and proves that it kept every child it did not
  change: there once, under the same reference, in the same order, with a partial key that says the same. It reads
  a stored page for that only at the edge of a child it changed. The checks read every child of every node on the
  route; a commit of one record read the more pages the more leaves the index had. The exhaustive form stays behind
  a switch which the property, stress and power-loss tests turn on.
- Add [MEM-205](MEM-memory-pool.md#mem-205--a-page-that-no-cache-admitted-is-not-searched-for). A page cache
  that is asked for a page instance that no cache ever admitted answers without a walk over its entries. A
  commit walked the whole HOT leaf cache for every leaf that a split had made.
- Amend [CONV-207](CONV-conventions.md#conv-207--a-mutation-analysis-divided-over-jobs). A part of the core lane
  has 150 minutes for PIT and no longer 80. A mutant that hangs ends PIT's test process, and the next process runs
  every test class that covers its mutants before it judges one; where nearly every test class covers the lines
  that is 12 to 13 minutes for each such mutant, and one part of 98 held five of them.
- Amend [CONV-207](CONV-conventions.md#conv-207--a-mutation-analysis-divided-over-jobs). A line of a source
  whose mutants cost many times the usual counts as several lines when the parts of a mutation analysis are sized,
  and a lane has at most 128 parts and no longer 64. Six of 43 parts of a large pull request held up to 400 lines
  of such sources and ran out of 80 minutes.
- Amend [CONV-207](CONV-conventions.md#conv-207--a-mutation-analysis-divided-over-jobs). A part of the core lane
  has 80 minutes for PIT and not the 40 of an undivided run: it collects the coverage of the whole test selection
  again, which took a third of the 40 minutes and more.
- Amend [FMT-311](FMT-disk-format.md#fmt-311--what-a-hot-insert-checks-before-its-pages-enter-the-transaction-log).
  Clause 1.4 says in words what it required already: the first key of the first child of a node and the last key
  of the last one are judged like every other key of a child that is read. The writer read the edges between
  children only, so a last child whose last key the node led elsewhere was taken. Clause 4 now says what the
  refusal of such a child names. Six more sentences say what the writer did already and no test asked: a child
  without a key says nothing and an edge is judged once (clause 1.2), the published reference is one of the route
  and holds a page (clause 1.3), the part is judged by the rules of a stored trie after the log (clause 2), no
  check follows a part deeper than a route goes (clause 4), and the scratch space holds no page after the put
  (clause 6).
- Amend [CONV-207](CONV-conventions.md#conv-207--a-mutation-analysis-divided-over-jobs). The note records the part
  which ran out of 9,000 seconds on lines no test judged directly, and that a line of `AbstractHOTIndexWriter`
  counts 8 from now on. The requirement itself is unchanged.
- Amend [VER-209](VER-versioning-bitemporal.md#ver-209--commit-metadata-belongs-to-its-own-revision). The bytes of
  the predecessor's message do not occur in what a commit without a message writes, and the number of bytes it
  writes differs by fewer than 64 whatever that message is; it no longer has to be the same number. With the compact
  parent pages a page stores a place in the file in as many bytes as the number needs, and a message of 32 KiB in
  the predecessor moves the places of the next commit: its revision root page had 191 bytes instead of 186, every
  other page was equal, and the message was not in it.
- Amend [FMT-604](FMT-disk-format.md#fmt-604--aggregate-part-chunks-limits-and-refusals). A leaf of the aggregate
  tree splits at 10,320 bytes of slots, five full chunks, and no longer at 4,128. With two chunks the trees of a
  small store had 19,000 and 20,000 leaves of one or two slots after 10,000 publications, under roots of height 10
  and 13; a publication of one record read more leaves and more nodes than without the compact form and took 5.0 %
  and 3.6 % more instructions after 2,000 and 10,000 publications. With five chunks it takes 12.8 %, 1.6 %, 10.9 %
  and 15.0 % fewer after 200, 800, 2,000 and 10,000, makes 4.5 % to 17.7 % fewer read calls, and the store grows by
  89,194 bytes for one commit and its publication where it grew by 116,457 without the compact form; four chunks
  made 4.1 % more read calls after 200 publications, six 1.6 %, and 16 chunks or no limit take 14 % to 37 % more
  instructions at every mark. The requirement holds the whole table. The limit stays a rule of the writer: a reader
  accepts a leaf of any size up to the size of a page, and no stored byte changes its meaning.
- Add [FMT-311](FMT-disk-format.md#fmt-311--what-a-hot-insert-checks-before-its-pages-enter-the-transaction-log).
  An insert into a HOT index which makes a node judges what it made and proves that it kept every child it did not
  change: there once, under the same reference, in the same order, with a partial key that says the same. It reads
  a stored page for that only at the edge of a child it changed. The checks read every child of every node on the
  route; a commit of one record read the more pages the more leaves the index had. The exhaustive form stays behind
  a switch which the property, stress and power-loss tests turn on.
- Add [MEM-205](MEM-memory-pool.md#mem-205--a-page-that-no-cache-admitted-is-not-searched-for). A page cache
  that is asked for a page instance that no cache ever admitted answers without a walk over its entries. A
  commit walked the whole HOT leaf cache for every leaf that a split had made.
- Amend [CONV-207](CONV-conventions.md#conv-207--a-mutation-analysis-divided-over-jobs). A part of the core lane
  has 150 minutes for PIT and no longer 80. A mutant that hangs ends PIT's test process, and the next process runs
  every test class that covers its mutants before it judges one; where nearly every test class covers the lines
  that is 12 to 13 minutes for each such mutant, and one part of 98 held five of them.
- Amend [CONV-207](CONV-conventions.md#conv-207--a-mutation-analysis-divided-over-jobs). A line of a source
  whose mutants cost many times the usual counts as several lines when the parts of a mutation analysis are sized,
  and a lane has at most 128 parts and no longer 64. Six of 43 parts of a large pull request held up to 400 lines
  of such sources and ran out of 80 minutes.
- Amend [CONV-207](CONV-conventions.md#conv-207--a-mutation-analysis-divided-over-jobs). A part of the core lane
  has 80 minutes for PIT and not the 40 of an undivided run: it collects the coverage of the whole test selection
  again, which took a third of the 40 minutes and more.
- Amend [FMT-236](FMT-disk-format.md#fmt-236--hot-leaves-are-read-as-stored). A leaf that is read in the memory it
  was decompressed into reads a word of its sections with one load. Only a leaf that was copied did; the others
  checked the place of every byte of every word.
- Amend [TXN-404](TXN-transactions-durability.md#txn-404--explicit-truncate). What the process keeps in memory under
  a revision number does not answer for the revision that a later commit publishes under a number a truncate freed.
  The names of a revision did.
- Add [FMT-227](FMT-disk-format.md#fmt-227--where-a-later-release-puts-a-new-structure). The dictionaries of the name
  page are closed. A structure that a later release adds has a reference slot of its own in the revision root,
  an index type or page kind of its own and an `incompat` bit. An unknown slot is refused and never dropped.
- Amend [TXN-604](TXN-transactions-durability.md#txn-604--recover-from-durable-disk-frontier). A recovery reads
  the revision root that it keeps before it cuts the uncommitted tail, and refuses the store unchanged when it
  cannot read it.
- Amend [FMT-241](FMT-disk-format.md#fmt-241--node-history-page): a reader refuses a history in an overflow page that ends
  behind its kind, has an unknown flag, or a number that is not positive or that its bytes do not hold.
- Amend [FMT-243](FMT-disk-format.md#fmt-243--node-history-is-read-in-place): a page under modification takes a larger
  frame only for an entry that does not fit, and an entry an overflow page only without room in the largest one.
- Add [FMT-249](FMT-disk-format.md#fmt-249--which-references-carry-a-checksum) and amend FMT-228 to FMT-230: the
  children of HOT nodes, older fragments and overflow pages have a checksum in the reference that names them.
- Add [FMT-248](FMT-disk-format.md#fmt-248--a-page-that-cannot-be-read): a read that needs an unreadable page fails.
  It does not answer that the record does not exist, and it ends.
- Amend [FMT-305](FMT-disk-format.md#fmt-305--hot-routable-key-bound). An extraction position of a HOT node counts
  from the key byte of the leading bit and not from the start of the key, so a long common prefix adds no level.
  A reader refuses distances that do not start at 0 and increase.
- Amend [FMT-224](FMT-disk-format.md#fmt-224--retired-identifiers). Index type 2 and reference slot 1 of the
  revision root are retired with the tree of changed nodes, which never held a record. A revision root and a
  name page no longer carry its two counters and the number of arrays.
- Add [FMT-503](FMT-disk-format.md#fmt-503--the-entry-of-a-removed-name). The dictionary entry of a removed name
  stays with a count of 0 while the next key is in use, so that a name behind it keeps its only key.
- Add [FMT-247](FMT-disk-format.md#fmt-247--the-last-revision-number). No write transaction opens behind
  revision 2^31 - 2, and a later release may read the revision fields as unsigned numbers.
- Amend [FMT-102](FMT-disk-format.md#fmt-102--superblock-bytes). A reader compares the two offsets of the
  superblock with those of the file role; they were written and hashed but not read.
- Add [FMT-246](FMT-disk-format.md#fmt-246--a-length-is-compared-with-the-bytes-that-remain). A length or a
  number of entries in a metadata page, a string or an integer is compared with the bytes that remain before
  anything is allocated for it.
- Add [FMT-245](FMT-disk-format.md#fmt-245--the-head-of-a-record-page). A reader refuses a record page with an
  unknown header flag or structural flag, with a region kind that is there twice, or whose two copies of key,
  revision and index type differ, and a record page that is not the one its reference stands for.
- Add [CONF-115](CONF-configuration.md#conf-115--the-names-of-an-index-catalogue) and amend CONF-103. An index
  catalogue has a version and holds only the names of the table; dbsetting.obj holds five members in
  their order. Anything else is refused with its name.
- Add [CONF-114](CONF-configuration.md#conf-114--checksums-of-settings-files-and-index-catalogues). The two
  settings files and the index catalogues end with an XXH3-64 of all bytes before it, which is always
  verified. They are UTF-8 on every machine.
- Add [CONF-113](CONF-configuration.md#conf-113--settings-name-formats-not-code-or-places) and amend CONF-101
  to CONF-104. Settings name the byte handlers (`byteHandlers`: `deflate`, `lz4`, `encryptor`) and the record form
  (`default`) by format names instead of Java classes, an encrypted resource finds its key in its own
  directory, and dbsetting.obj holds no path. An external key directory stays an explicit option.
- Add [FMT-502](FMT-disk-format.md#fmt-502--reference-counts-of-paths-and-names). The number of nodes of a path
  and the number of occurrences of a name are unsigned variable-length numbers up to 2^63 - 1 in their
  smallest form, with an exact increment. They were i32 and wrapped.
- Amend [VER-305](VER-versioning-bitemporal.md#ver-305--fragment-chain-rules): a restore window of 1 is tested
  for all versioning types and has no exception any more.
- Amend [FMT-207](FMT-disk-format.md#fmt-207--strict-reference-decoding). A reader refuses a slot bitmap
  with a zero byte at its end or a negative length, a slot that a full body does not have, and more
  than four references in a four-slot body.
- Amend [FMT-239](FMT-disk-format.md#fmt-239--change-log-leaves-as-integer-lanes). The leaf sections of
  FMT-233 to FMT-235 meet it. Suffixes count in bit positions, not in differences, and only a leaf
  that one stored image describes stays encoded in a cache (FMT-236).
- Add [JAPI-121](JAPI-java-api.md#japi-121--a-cursor-holds-the-page-of-its-record): a read-only cursor
  holds the page of its record exactly once and from the moment it is opened, a page that disappears before it is held is looked up
  again and never read as an absent node, a move that fails or throws leaves the cursor as it was,
  a move to a record in memory allocates nothing, and a move to the record the cursor stands on
  reads nothing again. No stored byte changes its form.
- Add [TXN-921](TXN-transactions-durability.md#txn-921--a-value-is-stored-exactly-or-the-call-fails). What a
  commit stored reads back exactly as it was given, or the call that gave it was refused and changed nothing.
  JSON refuses half a surrogate pair, which was stored as `?`, and NaN and the infinities, which it has no text for.
- [FMT-305](FMT-disk-format.md#fmt-305--hot-routable-key-bound): every member name has a key in a NAME index,
  the empty one (`0xFE`) and names with U+0000 (`0xFD`) among them. No other key changes its form.
- Add [FMT-503](FMT-disk-format.md#fmt-503--the-entry-of-a-removed-name). The dictionary entry of a removed name
  stays with a count of 0 while the next key is in use, so that a name behind it keeps its only key.
- Add [TXN-506](TXN-transactions-durability.md#txn-506--a-close-waits-for-the-change-in-progress), and
  amend [JAPI-103](JAPI-java-api.md#japi-103--handle-ownership) and
  [JAPI-104](JAPI-java-api.md#japi-104--transaction-threading-boundary) for it. A close waits for the
  change that another thread is making, at most for the close timeout, and never for an idle writer. It
  goes between two records of a shredder or of the streaming import, and ahead of a load of JSON from a URI
  whose connection stalls.
  Afterwards the writer's next change fails and writes nothing. A thread cannot close a transaction from
  inside its own `runLocked` or atomic operation; until now only self-committing writers refused that. A
  self-committing writer refuses it for every session of its resource, as before; inside a change of
  another writer the thread can close every other session and database handle. No stored byte changes.

- Amend [JAPI-103](JAPI-java-api.md#japi-103--handle-ownership) and
  [JAPI-104](JAPI-java-api.md#japi-104--transaction-threading-boundary). A read that runs while another
  thread closes its session may succeed or fail and its answer is not to be used; the close gives back
  all it held and changes nothing for other sessions. No stored byte changes.

- Amend [MEM-104](MEM-memory-pool.md#mem-104--release-protocol-and-reader-safety). It now says when a
  retired page may be freed: its guard count is zero after the retirement mark. No stored byte changes.
- Add [JAPI-318](JAPI-java-api.md#japi-318--a-load-keeps-the-content-of-an-xml-document) and
  [JAPI-319](JAPI-java-api.md#japi-319--writing-out-an-xml-document-keeps-its-content), and amend
  [JAPI-303](JAPI-java-api.md#japi-303--xml-subtree-copies-are-exact). A load stores every text with
  every character and the comments and processing instructions outside the root element; until now it
  cut the ends of texts, dropped texts of white space only and stopped at the end of the root. The
  option `dropWhitespaceOnlyText` leaves out texts of white space only. A copy of a document node
  holds all of its children. The maintainer decided on 2026-12-31 that indentation is kept by default.
  An indented document stores more records than before; the form of a record does not change.
- Add [REST-227](REST-api.md#rest-227--the-content-of-an-xml-document-over-rest). The REST routes store
  and answer the content of an XML document as JAPI-318 and JAPI-319 say, and take
  `dropWhitespaceOnlyText`. An XML answer is no longer indented unless the request has `prettyPrint`.
  The maintainer decided this default on 2026-12-31. The API description names `prettyPrint` on every
  route that answers in XML.

- Extend [TXN-407](TXN-transactions-durability.md#txn-407--a-store-adds-its-resources-complete-or-not-at-all):
  the memory of an import does not grow with its input (clause 10), and a table names every state that a
  process that ends can leave, with what the next open does (clause 11). No stored byte changes its form.

- Add [QRY-815](QRY-query-execution.md#qry-815--the-updates-of-one-query-take-their-writers-in-one-order).
  A query that changes several resources takes their writers before the first update, in the order of the ids
  of database and resource; the last attempt of a request keeps the same order. No stored byte changes its
  form.

- Add [QRY-816](QRY-query-execution.md#qry-816--a-failed-automatic-commit-leaves-no-writer-and-says-what-it-saved).
  When the automatic commit of a query over several resources fails, the writers that are left are rolled back
  and closed, and the error names the resources that are saved. No stored byte changes its form.

- Add [TXN-407](TXN-transactions-durability.md#txn-407--a-store-adds-its-resources-complete-or-not-at-all).
  A store or load into an existing database adds all its resources, each complete, or none, also when the
  process ends in the middle. While it runs its resources have internal names `$create-…`, and a store of
  several has a record `.sirix-create-publish` in the first of them while it publishes. Both are gone when
  it ends, or after the next open; a record that a crash left in a published resource has no effect. No stored byte of a resource changes its form.

- Add [QRY-814](QRY-query-execution.md#qry-814--an-update-never-drops-a-revision-it-has-not-seen),
  [QRY-812](QRY-query-execution.md#qry-812--the-automatic-commit-saves-every-resource-a-query-changed) and
  [REST-231](REST-api.md#rest-231--a-successful-change-is-in-the-newest-revision). A change that names no
  revision is applied only to the newest one and refused with `sdb:SIRIXDBF0008` when another writer has
  committed since; the server then evaluates the request again. A change that names a revision starts
  from it. No stored byte changes its form.

- Add [QRY-813](QRY-query-execution.md#qry-813--an-updating-query-is-evaluated-once) and
  [REST-232](REST-api.md#rest-232--a-failed-request-that-has-saved-something-says-so). An updating query is
  evaluated once. A failed query request that has committed something carries `commitOutcome`
  `"committed"`. No stored byte changes its form.

- Add [REST-230](REST-api.md#rest-230--a-query-request-that-fails-saves-nothing). A query request that
  ends with an error saves nothing it has not committed itself, whoever opened the writer. Successful
  requests, embedded callers and the command line are not affected. No stored byte changes its form.

- Add [REST-226](REST-api.md#rest-226--a-querys-rights-are-decided-where-the-engine-writes). The rights
  of a REST query are decided where the engine admits a writer or creates, replaces or removes a
  resource or a database, per database and without naming a function. A query opens no file, directory
  or URL of the server, and no database outside the data directory. No stored byte changes its form.

- Add [MEM-204](MEM-memory-pool.md#mem-204--stored-overflow-records-have-a-heap-budget).
  Stored document overflow payloads share a FIFO budget of one eighth of the Java heap. FSST preparation
  leaves already-stored overflow records alone. A history of 1,100 large XML values and automatic
  commits every three changes fits a 1 GiB Java heap. No stored byte changes its form.
- Extend [CONV-205](CONV-conventions.md#conv-205--pr-mutation-lane-mutant-scope). The mutation lane of
  pull requests raises the limit at which PIT gives up on a large class. A class PIT still cannot
  instrument is reported as not measured, by name, instead of as not covered.
- Amend [CONV-207](CONV-conventions.md#conv-207--a-mutation-analysis-divided-over-jobs). Larger
  changes keep the full test baseline, with more parts and a larger PIT controller heap. An analysis of
  `sirix-rest-api` judges at most 200 changed lines, because its mutants cost more.

- Add [JAPI-118](JAPI-java-api.md#japi-118--a-new-version-in-one-call) and
  [JAPI-308](JAPI-java-api.md#japi-308--a-new-version-keeps-the-identity-of-its-fields). One call stores
  a complete new JSON document as the next revision and returns the difference. In an import, a field
  that keeps its name and its JSON type keeps its node key, so its history goes on when the value
  changes. This changes the difference and the node keys after `jn:import`, not its document, and no
  stored byte changes its form.
- Add [JAPI-114](JAPI-java-api.md#japi-114--one-jvm-option) to
  [JAPI-117](JAPI-java-api.md#japi-117--one-dependency-is-enough-to-compile). A program needs one JVM
  option, `--add-modules=jdk.incubator.vector`; the first call names it when it is missing; the
  library leaves standard output to the program; `sirix-query` alone is enough to compile. No stored
  byte changes.
- Add [TXN-314](TXN-transactions-durability.md#txn-314--what-a-flush-writes-before-the-commit).
  A flush holds the record pages that go on changing and writes a page again only when it rested in
  between; a record goes to an overflow page because of its size or a full page, never because of
  the garbage its page holds. No stored byte changes its form.
- Add [TXN-912](TXN-transactions-durability.md#txn-912--a-write-takes-effect-or-is-refused). A call that
  returns normally has taken effect, however large the value and however full the page, and a commit
  stores what the transaction read. A change that cannot be stored is refused with an exception that
  names the limit. Where a record is stored is not observable. No stored byte changes its form.
- Add [FMT-309](FMT-disk-format.md#fmt-309--a-hot-index-takes-every-value-a-leaf-page-can-hold).
  A HOT index takes every value of at most 65,532 bytes, under a new key and in place of a smaller
  or larger one, whatever else it holds, and stays valid. The requirement states four rules which
  leaves with many keys need and the published trie does not: where the split of a leaf may go, which
  children a new branch may stand beside, that a one-bit of a partial key names a branch, and that a
  half of several pages counts in the heights above. No stored byte changes its form.
- Add [TXN-313](TXN-transactions-durability.md#txn-313--a-commit-stores-no-hot-page-that-did-not-change).
  A commit stores no leaf page and no indirect page of a HOT index that the transaction did not
  change; the new revision keeps the reference, with its key and its fragment chain. The
  requirement defines what a change is, and holds the table of what each versioning type stores for
  a changed leaf. No stored byte changes its form.
- Add [FMT-237](FMT-disk-format.md#fmt-237--change-log-slab-columns),
  [FMT-238](FMT-disk-format.md#fmt-238--change-log-flag-blocks) and
  [FMT-239](FMT-disk-format.md#fmt-239--change-log-leaves-as-integer-lanes). A change-log slab stores
  its entries as columns and an unchanged cell once, and a leaf that a new slot only passes on its way
  is no longer stored again in full. The flags of exceptional records are kept in blocks of
  1,024 record keys with a dictionary of flag rows; rows that do not fit its first slot share slots of up to
  256 bytes. An insert splits a change-log leaf before its slots exceed 16,512 bytes, or 33,024 if all belong to
  one slab, and a read of one slot takes it from the newest fragment that holds it. Both replace the forms of change-log format 4,
  which is no longer read (FMT-404). The third is met by the leaf sections of FMT-233 to FMT-235.
- Add [FMT-244](FMT-disk-format.md#fmt-244--joined-lists-of-a-node-history-page). Long lists of nodes that
  change together can share one common list on a node-history page (FMT-241); each keeps only its first
  revision and what differs. Flag `0x08` of the page announces them. A page without such lists has the bytes
  it had. A loaded page decodes a common list once and keeps it, within a limit that its cache size contains.
  Added for the maintainer's decision before the freeze.
- Add [VER-501](VER-versioning-bitemporal.md#ver-501--a-vector-index-finds-every-vector-that-is-not-deleted)
  to [VER-504](VER-versioning-bitemporal.md#ver-504--work-of-the-vector-index-does-not-grow-with-the-vectors-deleted-before),
  the first requirements for vector indexes: every vector that is not deleted can be found whatever was
  deleted before, a revision without the index finds nothing, the recall with the default parameters,
  and bounds for the work of a search, an insertion and a deletion. A vector index with `M` 1 is refused.
- Add [JAPI-306](JAPI-java-api.md#japi-306--a-flat-json-diff-applied-to-the-first-revision-yields-the-second):
  the flat JSON diff of any two revisions, applied to the first, yields the second, node keys
  included, and holds no operation without effect. A diff served from the file a commit wrote serves
  the net effect of that log.
  [REST-208](REST-api.md#rest-208--json-only-diff) and
  [FMT-218](FMT-disk-format.md#fmt-218--update-diff-sidecar-identity) refer to it. The file is unchanged.
- Add [JAPI-307](JAPI-java-api.md#japi-307--equal-json-numbers): two JSON numbers are equal when
  their texts denote the same decimal number, whatever Java class, scale or notation they are stored
  in. [JAPI-301](JAPI-java-api.md#japi-301--json-type-changing-value-replacement) and
  [REST-302](REST-api.md#rest-302--change-entries-are-a-function-of-the-two-revisions) use the rule.
- Add [JAPI-310](JAPI-java-api.md#japi-310--an-import-ends-and-holds-exactly-the-imported-document):
  an import (`xn:import`, `jn:import` and the importers of the Java API) ends, its revision holds
  exactly the new document, every older revision stays as it was, and a failed import says so and
  leaves no write transaction open. `XmlNodeTrx.setName` stores a changed prefix.
- Amend [TXN-307](TXN-transactions-durability.md#txn-307--known-durable-commit-survives-cleanup-failure),
  [JAPI-118](JAPI-java-api.md#japi-118--a-new-version-in-one-call) and
  [JAPI-310](JAPI-java-api.md#japi-310--an-import-ends-and-holds-exactly-the-imported-document): a call
  that commits and closes for its caller answers with the stored revision when only the close fails.
- Add [JAPI-309](JAPI-java-api.md#japi-309--an-import-keeps-the-identity-of-what-did-not-change): an
  import gives a subtree that occurs once in both documents the keys it had, matches by content
  before position, and holds one operation for one change. In JSON the members of a kept object are
  known by their names first. States what is not promised.
- Amend [REST-308](REST-api.md#rest-308--change-sources-and-identical-results) and
  [REST-309](REST-api.md#rest-309--work-response-size-and-allocation-budgets-of-the-diff-read): a pair
  of revisions across which the document's page trie changed its height keeps the bounds that depend
  on the change and not on the document.

- Add [VER-307](VER-versioning-bitemporal.md#ver-307--what-a-restore-window-promises). A restore window
  of n bounds how many stored pages one page is restored from, for every n from 1 on. With a window of
  1 every changed page is stored in full. A window above 256 stores pages as a window of 256 does. The
  window never changes what a revision holds, and a record page that names more fragments than its
  window admits is refused.
- Amend [VER-301](VER-versioning-bitemporal.md#ver-301--versioning-strategy-equivalence). A record that
  no longer fits its page once the fragments are combined is stored outside it, and every page written
  from the combined one names it there. Writing a page fails if a record it has to keep is missing.
  Compressing the strings of a page while it is written changes neither a value nor a DeweyID, and a
  record that moves to another page takes along no bytes that only its former page can read. A resource
  that already lacks records stays readable and writable, and its update log leaves open the array
  positions it cannot count.
- Amend [TXN-202](TXN-transactions-durability.md#txn-202--private-uncommitted-changes). A write
  transaction reads every node of its revision as it is, in whichever form the page stores the record.
- Add [CONV-501](CONV-conventions.md#conv-501--the-jobs-a-pull-request-runs) to
  [CONV-504](CONV-conventions.md#conv-504--what-each-platform-runs): one rule decides which CI jobs a
  pull request runs, a job that was left out is told apart from one that passed or was not judged, a
  new push ends the older runs of its pull request and of nothing else, and each platform's tests are
  named. Linux x86 divides the core tests over four lanes. The build checks that each compiled
  class belongs to exactly one lane in each platform partition.
- Add [CONV-207](CONV-conventions.md#conv-207--a-mutation-analysis-divided-over-jobs): a mutation
  analysis of more than 400 changed lines is divided over jobs and judged once.
  [CONV-204](CONV-conventions.md#conv-204--lane-test-associations) and
  [CONV-205](CONV-conventions.md#conv-205--pr-mutation-lane-mutant-scope) count coverage once per part.
- Amend [CONV-301](CONV-conventions.md#conv-301--official-work-budgets): the
  *Work budgets* block names the work-bound classes outside the budget packages, two more than the
  chapter listed, and a test keeps it complete.
- Amend [CONV-403](CONV-conventions.md#conv-403--lane-classification-of-a-mapped-test): a matrix list
  computed at run time adds no lane.
- Add [FMT-405](FMT-disk-format.md#fmt-405--inventory-of-the-frozen-corpus) to
  [FMT-408](FMT-disk-format.md#fmt-408--the-freeze-and-the-frozen-files) and amend
  [FMT-208](FMT-disk-format.md#fmt-208--composite-formats-and-codecs): the
  [inventory](FMT-corpus-inventory.md) of what the frozen corpus has to contain, a generator whose
  output is the same on every platform apart from a closed list of differences, the answers a reader
  has to give, and the command that freezes the corpus and the job that keeps it unchanged. No stored
  byte changes its form.
- Add [FMT-701](FMT-disk-format.md#fmt-701--exported-form-of-a-history) to
  [FMT-705](FMT-disk-format.md#fmt-705--export-and-import-on-the-command-line) and amend
  [FMT-402](FMT-disk-format.md#fmt-402--history-preserving-export-and-import): the exported form of a
  history (JSON lines, a full first revision and the changed nodes of every later one, running
  SHA-256 checks), what an export covers and refuses, what an import guarantees, what it carries,
  rebuilds and leaves out, and the commands `export` and `import`. JSON resources are covered; XML
  resources and the adjustment of tied timestamps stay open in FMT-402.

- Amend [REST-310](REST-api.md#rest-310--diff-concurrency-and-cancellation): the XML diff entry points
  must not wait for each other either, a request whose client left before its worker started must not
  start its computation, and a record read counts as 16 page loads after a close.

- Amend [REST-310](REST-api.md#rest-310--diff-concurrency-and-cancellation): the XML diff entry points
  must not wait for each other either, a request whose client left before its worker started must not
  start its computation, and a record read counts as 16 page loads after a close.

- Add [CONV-310](CONV-conventions.md#conv-310--kernels-with-a-pinned-vector-width). A kernel written
  for a fixed vector width runs it only where the processor has that width. Elsewhere it takes a form
  that allocates nothing and returns the same result.
- Add [CONV-106](CONV-conventions.md#conv-106--documents-cite-code-by-symbol),
  [CONV-107](CONV-conventions.md#conv-107--links-between-documents-lead-somewhere) and
  [CONV-108](CONV-conventions.md#conv-108--the-documented-optimizer-pipeline-is-the-one-that-is-built):
  a document cites code by a symbol that exists and never by line, its links lead somewhere, and the
  optimizer document lists exactly the stages that are built. All three are checked on every pull
  request and block.
- Correct the status of [FMT-307](FMT-disk-format.md#fmt-307--contents-of-the-global-value-dictionary)
  and [FMT-308](FMT-disk-format.md#fmt-308--write-cost-of-the-global-value-dictionary) from
  `implemented`, which is no status, to `partial`. The requirements are unchanged.

- Add [REST-224](REST-api.md#rest-224--value-and-extent-of-a-json-resource-read). A read of a JSON
  resource answers one valid JSON value under every combination of its parameters, an empty or
  cut-off object is `{}` and an array `[]` in the plain and the metadata form, and `maxLevel`,
  `maxChildren` and `numberOfNodes` say exactly which nodes the answer holds. A limit applies at its
  whole 64-bit value, and the layout of `prettyPrint` follows the depth of the document.
  Drop the serializer notes from the gap of
  [REST-101](REST-api.md#rest-101--one-rest-schema-baseline).
- Amend [REST-101](REST-api.md#rest-101--one-rest-schema-baseline): the schema promises no more than the
  server gives. The served routes equal the documented operations, every declared status has a live
  request that is answered with it, and a request body schema names the members the operation reads.
  Where no requirement decides a disagreement, the schema follows the server.
- Amend [REST-209](REST-api.md#rest-209--error-status-and-safe-response): every request that reaches a route
  ends with a complete response, and `GET /user/authorize` outside the authorization-code flow is
  refused with 400.
- Amend [NATIVE-508](NATIVE-embedded-c-api.md#native-508--shipped-executables-contain-no-build-host-path):
  the server writes nothing to standard output. `sirix-rest-api` is built and checked like `sirix-cli`.

- Add [QRY-806](QRY-query-execution.md#qry-806--the-release-of-a-failed-query-waits-a-bounded-time) and
  amend [QRY-802](QRY-query-execution.md#qry-802--a-failed-query-releases-the-read-transactions-it-opened): the release of a failed query, and a look-ahead axis that
  closes before it, wait for the query's running reads no longer than a bound, two seconds in
  `sirix-shell`. A read that outlasts it is named, keeps every transaction of the query open, and the
  last one to end closes them. A shell that ends while one still runs does not close its stores.
- Add [JAPI-305](JAPI-java-api.md#japi-305--stored-deweyids-follow-the-document): on a resource that
  stores DeweyIDs they are distinct, rise in document order and lie below their parent's, in every
  revision and after every edit. A move renumbers the moved subtree and nothing else, wherever it
  falls between commits, rollbacks and reverts. An edit whose DeweyID is longer than a page holds
  fails in that call, not at the commit.
- Add [JAPI-313](JAPI-java-api.md#japi-313--a-move-keeps-the-indexes-in-step): after a move in a JSON
  resource the NAME, PATH and CAS index hold what the document holds, also for a value directly below
  the document root. No stored byte changes its form.
- Add [JAPI-312](JAPI-java-api.md#japi-312--a-refused-move-changes-nothing): a move that is refused,
  such as one below the moved node or beside the document root, leaves the document, the cursor and
  the transaction as they were.
- Amend [TXN-309](TXN-transactions-durability.md#txn-309--compound-mutation-boundary): an automatic
  commit does not split a removal that merges two texts either.
- Amend [TXN-701](TXN-transactions-durability.md#txn-701--async-flush-semantics): the transaction reads
  what it wrote last, whatever form a record has on its page.
- Add [QRY-805](QRY-query-execution.md#qry-805--a-document-a-collection-keeps-is-the-one-its-selection-names-now).
  An XML collection answers a selection by revision or instant with the document that exists when
  the selection is evaluated. A document kept from before a truncation, or whose reader is closed,
  is not answered again, and an instant is resolved for every selection.
- Amend [TXN-911](TXN-transactions-durability.md#txn-911--path-summary-consistency-after-every-write)
  with clause 5. A rename or a removal gives up a record's names only after the path summary has let go
  of them, because a freed dictionary key goes to the next name with the same hash code.
- Amend [FMT-503](FMT-disk-format.md#fmt-503--the-entry-of-a-removed-name). A history copy stores a kept
  entry for each free key in front of a copied name, so that a name behind another one with the same
  hash is found by name in the copy and keeps its one key. No byte of an ordinary commit changes.
- Amend [FMT-248](FMT-disk-format.md#fmt-248--a-page-that-cannot-be-read). The error of a page that
  cannot be read names the page, its resource and its database. The cursor keeps its position, no guard
  of the failed read remains, and an index build over such a page fails.
- Amend [JAPI-105](JAPI-java-api.md#japi-105--cursor-movement-failure): `moveTo` returns false for an
  absent node only; a node on an unreadable page fails the movement.
- Amend [REST-209](REST-api.md#rest-209--error-status-and-safe-response): an unreadable page answers
  500 with the message that names it, also when the failure arrives inside a query error.
- Implement [TXN-614](TXN-transactions-durability.md#txn-614--backup-start-snapshot-and-fail-fast-resource-drop),
  moving its status from `designed` to `partial`. The requirement paragraph is unchanged. New clauses
  say when the start instant is, who holds the pins and for how long, what counts as a drop (removing
  or replacing the resource, removing its database), how the pinned bytes stay available while writers
  go on, and what is not covered. A pin is an open reader, so TXN-404 refuses to truncate below it.
  The target of an unfinished backup or restore never passes for a database: its settings enter last.
  The copy ends with the pinned revision root, so it holds the value page (FMT-274) and the fragment
  checksums (FMT-249) of every revision up to it.
  TXN-613 now refers to the common start instant.
- Add [TXN-105](TXN-transactions-durability.md#txn-105--waiting-for-the-writer-permit), referenced
  from TXN-102: a call that waits for the writer permit holds no lock another call needs, waiting
  writers get their turn in the order they began to wait, a wait that times out or is interrupted
  leaves nothing behind, a writer waiting on a session that closes is told so, and asking whether a
  writer runs does not take the permit. The bounds of 5 s and 20 s stay.
- Add [REST-228](REST-api.md#rest-228--a-request-that-waits-for-a-writer-blocks-nobody-else): a
  request that waits for a writer occupies neither an event loop, nor the ordered queue, nor a
  thread reads or the holder of the resource need. Updates and deletes of one resource take turns.
- Add [TXN-620](TXN-transactions-durability.md#txn-620--derived-maintenance-yields-to-commits-in-progress):
  before each durable step of a publication, a fold or a rewind, the derived-index maintainer waits
  for the commits of its database that are in progress at that moment, and for no later one. It does
  not wait when a full batch of revisions is pending, when it is paused or closed, or when a caller
  waits for the derived resource. A commit announces itself in constant work and never waits.
- Settle [TXN-404](TXN-transactions-durability.md#txn-404--explicit-truncate). The entry names what
  can hold a removed revision, the error that names the holders (`SirixRevisionInUseException`), how
  opening a reader and the check of a truncate are coordinated without a lock on the read path, how
  the engine's own truncations behave, and that another process is not covered. The decided rule is
  unchanged. It also says that state a process derived from a revision is never used for another
  revision with the same number, that the refusal names the remedy, and that a query compile chain
  holds the readers it keeps.
- Add [JAPI-119](JAPI-java-api.md#japi-119--the-inventory-is-generated-from-the-compiled-classes): the
  declarations in the API manifest are generated from the compiled classes, the tiers live in
  [JAPI-api-tiers.txt](JAPI-api-tiers.txt), and default CI names each member in which the manifest
  and the code differ.
- Add [JAPI-120](JAPI-java-api.md#japi-120--freezing-a-release-and-comparing-later-ones-with-it): one
  command freezes the API of a release, which it refuses while a declaration is undecided, and
  default CI compares every build with each frozen release. There is none yet.
- Amend [JAPI-101](JAPI-java-api.md#japi-101--small-stable-java-core),
  [JAPI-109](JAPI-java-api.md#japi-109--stable-expert-and-internal-tiers) and
  [JAPI-110](JAPI-java-api.md#japi-110--signature-compatibility-gate-from-10): they are partly
  implemented, and a declaration that nobody has classified is shown as `undecided`.

- Amend [TXN-911](TXN-transactions-durability.md#txn-911--path-summary-consistency-after-every-write)
  with clause 7: opening a path summary reads every class of the revision or fails with a
  `SirixIOException`. A record that a stored link names and that cannot be read never yields a
  shorter summary, and none is cached. No new default.
  Clause 6 says the same for the root of an open summary: a move to it that the storage cannot answer
  fails, so a path lookup never returns the classes of a subtree as if they were all.
- Clarify [QRY-403](QRY-query-execution.md#qry-403--result-and-plan-caches): an unchanged page count
  does not make a page-skip bitmap valid for another revision, and a revision is identified by the
  incarnation of the resource and its number. The rule itself was there; the scans broke it.
- Amend [REST-501](REST-api.md#rest-501--path-summary-request-and-revision-selection) and
  [REST-503](REST-api.md#rest-503--empty-summaries-and-refusal): the path summary is JSON whatever
  `Accept` names, and a failure while reading it is a 500 whatever type the engine reports it with.
- Amend [REST-502](REST-api.md#rest-502--typed-entries-and-display-fields): `references` has the 64 bits of
  the stored count. The schema still allowed 32.
- Amend [REST-209](REST-api.md#rest-209--error-status-and-safe-response): a request whose path or
  query string is not valid percent-encoding is refused with 400 in the JSON error envelope on every
  route.
- Amend [CONV-205](CONV-conventions.md#conv-205--pr-mutation-lane-mutant-scope).
  A changed source of a bundle that `settings.gradle` does not build is listed as not built and not
  mutated and no longer fails the lane. The built bundles are read from `settings.gradle`, in every
  spelling Gradle accepts for a project directory. A built bundle the lane's module table does not
  name, and a `settings.gradle` that cannot be read, still fail selection.
  [CONV-406](CONV-conventions.md#conv-406--requirement-derived-test-selection) says the same for
  requirement-derived tests: a changed main source that CONV-205 keeps out of mutation, whether its
  bundle is outside the build or its changes are only comments and white space, selects no test.

- Add [FMT-240](FMT-disk-format.md#fmt-240--integer-lane-of-a-projection-column-body): the integer
  lane of a projection column body has three forms. Beside the plain form there are a common
  divisor and a dictionary of at most 256 values, each taken only from 64 rows on and only where
  the segment shrinks by a tenth. Limits follow from the reads, which may not cost more per value
  than the plain form. Lanes of 64 bits keep the plain form. A body in a new form lies where its
  plain form would, in the HOT leaf or in a page of its own. Its *Work* paragraph bounds what a sum,
  a decoding, a pruned row group and the writer's two searches may do.
- Add [FMT-601](FMT-disk-format.md#fmt-601--aggregate-parts-in-narrow-columns) to
  [FMT-605](FMT-disk-format.md#fmt-605--answers-and-read-work-of-the-aggregate-structure) for the
  slots of temporal aggregates. Parts, group heads and slot keys store every number as a base and a
  difference of 0 to 64 bits, sums of up to 128 bits. This replaces the eight-byte form (format 5) and
  the integer and string items of group keys, which the change log shares;
  [FMT-404](FMT-disk-format.md#fmt-404--one-form-of-every-persisted-structure) lists both as removed.
  A part states its widths and counts as octets and the lengths of its numbers as half bytes, all at
  places that its kind and the declared lanes fix, so a reader checks them eight bytes at a time and
  finds a number by adding lengths. A point read names the lanes it asks for and reads no base, sum,
  vector or candidate of another, and it takes the totals of a part of one chunk where the leaf holds
  the chunk, without a copy. A leaf of the aggregate tree splits at 10,320 bytes of slots, five full chunks.
- Add [FMT-241](FMT-disk-format.md#fmt-241--node-history-page),
  [FMT-242](FMT-disk-format.md#fmt-242--refusal-of-a-damaged-node-history-page) and
  [FMT-243](FMT-disk-format.md#fmt-243--node-history-is-read-in-place).
  A leaf page of the record-to-revisions index has a page kind of its own, `21`, and stores runs of
  neighbouring nodes with the same history instead of one record per node. It is read in place.
  Record pages (page kind 1) with index type 3 are refused; [FMT-404](FMT-disk-format.md#fmt-404--one-form-of-every-persisted-structure)
  lists the removed form. The maintainer accepted the layout and its 13 choices on 2026-12-25, until
  the freeze and on the condition that neither reads nor commits become measurably slower than on
  main; the three requirements stay partial until a paired timing has shown it. One choice was changed
  the same day because of that condition: a list of more than 10 revisions is a packed history, in
  the page and in a record of kind 35, instead of the integer encoding used before, which made a
  commit of many such lists up to 2.8 times as large as on main. A block of a packed history can say
  that its gaps repeat, because lists of a node that changes at regular intervals took up to 6.9
  times the bytes of main without it. FMT-243 also says
  how a page read for modification and a merged page take the entries of their fragments: a run is
  decoded once, and a merged page has the frame of a page read from storage.
- Add [VER-207](VER-versioning-bitemporal.md#ver-207--node-history-across-reverts),
  [VER-208](VER-versioning-bitemporal.md#ver-208--temporal-axes-across-reverts) and
  [TXN-406](TXN-transactions-durability.md#txn-406--a-history-copy-carries-the-last-revert-revision).
  The history of a node lists every revision in which the node changed, also the revisions between
  a revert's target and the revert, and the revert itself; a reader completes the stored
  record-to-revisions entry from the last-revert revisions and does the work of one lookup when
  there was no revert, or when the node was created after the last one. A prepared reader on a
  store whose revision before a revert was pruned reads exactly only the nodes that need that
  revision. A temporal axis yields every revision of its range that holds the node; a
  gap that a revert opened or closed does not end it. The maintainer decided VER-208 on
  2026-12-24; it replaces the rule of 2026-11-16 in `docs/TEMPORAL_FUNCTIONS_SPEC.md` that
  `jn:past`, `jn:future` and `jn:all-times` stop at the first revision without the node. A history copy publishes the last-revert revision of every
  copied revert, and a copy that starts after source revision 1 names the revision in which a
  copied revert brings back a state from before its start. `sdb:item-history` on a resource without
  a stored history reports the revisions a revert changed; the first revision of a node costs one
  lookup, also after a revert. No stored byte changes.
- Amend [VER-104](VER-versioning-bitemporal.md#ver-104--node-keys-are-allocated-once).
  Its note no longer lists the two history defects as open; VER-207 and VER-208 own them.
- Add [VER-104](VER-versioning-bitemporal.md#ver-104--node-keys-are-allocated-once).
  Within one resource incarnation a node key is allocated at most once among committed revisions.
  The node-key frontier never decreases from one revision to the next, and a revert allocates from
  the frontier of the last committed revision, not from the one of its target. Path node keys, name
  keys and index-internal identifiers stay scoped to one revision.
- Amend [TXN-311](TXN-transactions-durability.md#txn-311--conditional-write-preconditions) and
  [TXN-403](TXN-transactions-durability.md#txn-403--revert-appends-without-rewriting-history).
  Both said that a revert restores the node-key frontier of its target, so that later keys may
  denote other nodes. The engine never did that, and VER-104 now forbids it. The last-revert gate
  stays, for the remaining reason: a revert republishes records with their older stamps.
- Add [FMT-233](FMT-disk-format.md#fmt-233--hot-leaf-sections): a HOT leaf holds a key section and a
  value section, each with a named form. It states what every section keeps (its length in constant
  time, every value byte for byte, one entry without its predecessors, reads in place) and defines
  the packed column and the span column. Value form 2 is set aside for the change log.
- Add [FMT-234](FMT-disk-format.md#fmt-234--hot-leaf-key-section) (keys as bit columns, or as suffix
  bytes where that is smaller), [FMT-235](FMT-disk-format.md#fmt-235--hot-leaf-value-sections)
  (opaque values, postings as one ordinal column per leaf) and
  [FMT-236](FMT-disk-format.md#fmt-236--hot-leaves-are-read-as-stored) (no expansion on load).
- Change FMT-210, FMT-211 and FMT-217: a HOT leaf has one layout, without a slot directory, length
  prefixes or body modes. Flags `0x04` and `0x08` are unassigned. Retire FMT-212 and FMT-214. Stores
  written before are refused. The choices a maintainer can decide differently are in
  [HOT leaf sections](../docs/HOT_LEAF_SECTIONS.md#choices).
- Add [FMT-228](FMT-disk-format.md#fmt-228--compact-reference-block),
  [FMT-229](FMT-disk-format.md#fmt-229--strict-decoding-of-the-reference-block) and
  [FMT-230](FMT-disk-format.md#fmt-230--size-of-a-stored-reference-block): one compact block for
  the child references of every page that stores them, the refusals of its reader, and a bound on
  its bytes. Add [VER-305](VER-versioning-bitemporal.md#ver-305--fragment-chain-rules) and
  [TXN-619](TXN-transactions-durability.md#txn-619--stored-references-point-backward), which state
  what the four versioning types and the commit already do and what the block relies on. All five
  are proposed for issue 1395 and not decided: a paired timing against the fixed-width form
  decides which form is frozen. Add four open requirements that choose no behavior:
  [FMT-231](FMT-disk-format.md#fmt-231--owner-link-form-of-an-indirect-page),
  [FMT-232](FMT-disk-format.md#fmt-232--read-cost-of-owner-links) and
  [VER-306](VER-versioning-bitemporal.md#ver-306--owner-liveness) for a later owner-link form, and
  [MEM-303](MEM-memory-pool.md#mem-303--heap-bound-of-cached-parent-pages) for the Java heap of
  cached parent pages.
- Change [QRY-801](QRY-query-execution.md#qry-801--one-resolver-answers-every-implicit-revision) and
  [QRY-804](QRY-query-execution.md#qry-804--every-reader-a-query-opens-has-one-owner), decided by the
  maintainer on 2026-12-24: a lookup that fails to open its reader closes only what it opened. It
  no longer releases the shared session or any document the collection has cached, the one of the
  revision it failed on included. The error is the same. A failed write may still close the session
  of its resource.
- Add [TXN-205](TXN-transactions-durability.md#txn-205--a-failed-reader-open-leaves-the-session-usable):
  a failed open of a read transaction, a path summary or a storage reader releases everything it
  acquired and leaves the session usable, also after an interrupted read closed a shared file
  channel or a grown file could not be mapped.
- Add [TXN-206](TXN-transactions-durability.md#txn-206--a-closed-resource-opens-and-creates-nothing).
  Once a resource is closed, no reader can be opened on it, and an attempt creates no file. The name
  of a removed database or resource is free when the removal returns.
- Add [TXN-617](TXN-transactions-durability.md#txn-617--creating-a-database-says-why-it-failed).
  Creating a database answers `false` only if the target is taken. A filesystem failure is raised
  with its path and cause, and a store no longer removes a database because of one.
- Add [TXN-618](TXN-transactions-durability.md#txn-618--a-close-gives-up-only-on-a-worker-that-has-not-ended).
  Closing a database fails for the sake of its derived-index worker only if that worker has not
  ended within 30 seconds or the closing thread is interrupted, and can then be repeated.
- Add [QRY-804](QRY-query-execution.md#qry-804--every-reader-a-query-opens-has-one-owner): in
  sirix-query the database handle owns a resource session, and the code that opens a reader closes
  it on success, refusal and exception unless the value it returns reads through it. Closing one
  leaves the session and the readers of other threads open. QRY-803 stays the `jn:diff` case.
- Amend [JAPI-303](JAPI-java-api.md#japi-303--xml-subtree-copies-are-exact): `copySubtreeAs`
  refuses a source on an attribute or a namespace, and every copy, refused or not, closes the read
  transaction it opened on the source's session.
- Add [QRY-803](QRY-query-execution.md#qry-803--jndiff-releases-the-read-transactions-it-opens):
  `jn:diff` closes every read transaction it opens, on both routes and when it fails, and closes
  nothing it did not open. The other functions found keeping a document's reader are named in its
  note and not claimed.
- Add [TXN-911](TXN-transactions-durability.md#txn-911--path-summary-consistency-after-every-write).
  After every write and every commit, every link a path node stores resolves in both directions,
  every record with a path names a live path node of its kind and name below its parent's, every
  reference count is the number of records naming the class, and the summary equals the one a fresh
  import of the same document builds. A rename that splits or merges path classes re-attributes the
  whole renamed subtree.
- Add [TXN-706](TXN-transactions-durability.md#txn-706--a-failing-disk-costs-no-committed-revision):
  what is true after each write, short write, file extension and force of a commit fails, in the
  order of the writes; what the next commit does in the same and in a new process; that an open goes
  back to the newest complete revision, says so in the log and refuses a store whose intact beacons
  name an unreadable revision; that a commit without its diff file returns and a later diff is
  computed; that closing a finished writer releases it; and that a failure in a derived resource does
  not keep the database from closing.
- Specify [TXN-705](TXN-transactions-durability.md#txn-705--unknown-durability-outcome-and-no-fsync-retry)
  in seven clauses and implement it: when the outcome of a commit is unknown (a failed durability
  barrier in any phase, or any failure between the start of hardening and the commit point), the
  fields of `CommitOutcomeUnknownException`, the fence that refuses every write and issues no
  further force until the open database closes, which revision a session opened during the fence
  shows, what close does, how a reopen ends the fence, the
  resolution by `ResourceSession.resolveCommitOutcome`, and what REST, MCP, the command line and the
  query store report. The first recovery after a reopen writes both beacons of the accepted frontier
  again, so that the resolved outcome survives a power failure; a truncation whose barrier failed
  leaves the history in doubt and refuses every write until the reopen; a timed commit is reported by the next
  operation or the close; and an operation refused because of another transaction's commit is told
  apart from that commit. [TXN-704](TXN-transactions-durability.md#txn-704--unknown-async-outcome-fences-the-resource)
  moves from designed to partial; a failure inside hardening leaves
  [TXN-305](TXN-transactions-durability.md#txn-305--known-pre-commit-point-failure).
  [JAPI-106](JAPI-java-api.md#japi-106--errors-preserve-outcome-distinctions) gains the three
  declarations in the stable manifest, and
  [REST-209](REST-api.md#rest-209--error-status-and-safe-response) the response of an unknown
  outcome.
- Amend [CONV-202](CONV-conventions.md#conv-202--pr-mutation-verdict-with-dispositions) with one
  exception to "an uncovered mutant is never dispositioned": a mutant that removes a call which ends
  the JVM (`System.exit`, `Runtime.exit`, `Runtime.halt`) may have a `killed-out-of-lane` entry,
  whose named test runs the program in its own process. The reporter decides it from the reported
  mutator and description. [CONV-103](CONV-conventions.md#conv-103--specification-before-implementation)
  and [CONV-201](CONV-conventions.md#conv-201--mutation-disposition-record) name that test; every
  other uncovered mutant stays refused.
- Add [FMT-307](FMT-disk-format.md#fmt-307--contents-of-the-global-value-dictionary) and
  [FMT-308](FMT-disk-format.md#fmt-308--write-cost-of-the-global-value-dictionary). The first writes
  down what a column's string dictionary promises in every revision. The second bounds what a
  transaction writes for it: the values added count, the number of flushes does not. No stored byte
  changes its form.
- Add [FMT-310](FMT-disk-format.md#fmt-310--order-labels-of-projection-rows): the rows of a projection
  are in document order in every revision, and its maintenance does not fail however many commits
  insert or move records, however many each of them holds and wherever they are placed. States the
  label length, amortized relabelling budget and scratch space reuse. The stored form is unchanged.

- Amend [CONV-205](CONV-conventions.md#conv-205--pr-mutation-lane-mutant-scope).
  In the pull-request lane, a Java source whose changes are only comments and white space selects
  no target class and no test. It is defined by equal token sequences, stays listed in the lane's
  summary, and any doubt counts as changed code. Its dispositions entries are judged as before and
  are never told to remap or delete a mutant the lane did not measure. The scheduled full-scope
  report (CONV-206) is unchanged and still mutates every source its window changed.
- Add the [VTP](VTP-valid-time-split.md) chapter: update and delete of a JSON or XML record for a part of
  its valid time. An update keeps the record's node key on the changed piece; a delete ends the record
  and every remaining piece is a new one. The response maps originals to pieces; nothing about the
  origin is stored, and no stored byte changes. The interface is stable from 1.0. The interval planner,
  the range type, the strict reading and canonical writing of bounds and the error codes are
  implemented; no surface performs a split yet.
- Add [QRY-901](QRY-query-execution.md#qry-901--an-xndiff-script-applied-to-the-first-revision-yields-the-second)
  and [QRY-902](QRY-query-execution.md#qry-902--a-diff-borrows-the-session-of-the-resource): the update
  script of `xn:diff`, run on the first revision, yields the second, and a diff leaves the session of
  the resource open and holds no transaction afterwards.
- Add [JAPI-303](JAPI-java-api.md#japi-303--xml-subtree-copies-are-exact): a copy of an XML subtree
  equals its source node by node, white space, empty comments and attribute order included. What an
  import keeps is the subject of JAPI-318.
- Add [JAPI-311](JAPI-java-api.md#japi-311--a-store-creates-only-a-database-that-is-not-there).
  Every `create` of the library stores refuses the name of an existing database, before it reads its
  input. It used to remove that database first. A creation that fails leaves its name free.
- Add XML valid time: [VER-402](VER-versioning-bitemporal.md#ver-402--xml-valid-time-records) and
  [VER-403](VER-versioning-bitemporal.md#ver-403--xml-valid-time-index) (records and index),
  [CONF-112](CONF-configuration.md#conf-112--valid-time-paths-of-an-xml-resource) (paths of an XML
  resource), [QRY-910](QRY-query-execution.md#qry-910--xml-temporal-functions) (`xn:` functions) and
  [REST-225](REST-api.md#rest-225--valid-time-parameters-when-creating-an-xml-resource) (creation
  parameters). The records, the paths and the read functions are implemented on the exact scan; the
  index, its functions and the REST parameters are not. The disk format does not change.
- Change the XML bound paths of the
  [native library](NATIVE-embedded-c-api.md) from paths of several steps to the one step defined by
  [CONF-112](CONF-configuration.md#conf-112--valid-time-paths-of-an-xml-resource).
- Change [CONF-111](CONF-configuration.md#conf-111--supported-hash-kinds) and
  [JAPI-113](JAPI-java-api.md#japi-113--hash-kind-api-domain): every creation surface names the
  hash choice `hashType`. `ResourceConfiguration.Builder.hashKind` becomes `hashType` without an
  alias, and the CLI create commands take `--hash-type`. `ResourceConfiguration` and its builder
  also render the choice as `hashType`. The persisted member stays `hashKind` and the default stays
  NONE.

- Clarify [REST-210](REST-api.md#rest-210--resource-creation-and-query-import-boundaries).
  A store or load adds to a database that a concurrent request creates in the meantime; it never
  replaces that database, whatever roles the caller holds.

- Add [FMT-224](FMT-disk-format.md#fmt-224--retired-identifiers),
  [FMT-225](FMT-disk-format.md#fmt-225--identifiers-feature-bits-and-extension-tags-reserved-for-erasure-retention-and-ledger-hashes)
  and [FMT-226](FMT-disk-format.md#fmt-226--reserved-header-fields). Every reservation of the format
  is a named constant that a golden test pins: the retired page-kind and record-kind IDs; page kind
  20, record kinds 46 and 47, index type 14, revision-root reference slot 13, hash form 2, four
  `incompat` bits, one `readOnlyCompat` bit, two `compat` bits and the page-extension tags `0x84`
  and `0x04`, reserved for erasure, retention and ledger hashes; and the superblock spare bytes, the
  tail-log reserved word and the feature bits that belong to extensions. A 1.0 writer emits none of
  them, and a refusal names the reservation. No stored byte changes.
  [FMT-203](FMT-disk-format.md#fmt-203--optional-page-extensions),
  [FMT-204](FMT-disk-format.md#fmt-204--store-feature-access-matrix),
  [FMT-222](FMT-disk-format.md#fmt-222--reserved-store-feature-bit-for-access-group-encryption) and
  [FMT-223](FMT-disk-format.md#fmt-223--reserved-page-extension-tags-for-key-generation-access-group-and-per-record-key-ids)
  point at the new reservations.
- Add [FMT-403](FMT-disk-format.md#fmt-403--compatibility-after-10): what a later release promises,
  what a 1.0 reader and writer accept and refuse, and which change needs which feature-word class,
  with one fixture for each rule on a store checked in as bytes.
- Add [FMT-404](FMT-disk-format.md#fmt-404--one-form-of-every-persisted-structure): a reader decodes
  exactly the forms a 1.0 writer emits. Three forms that no writer emits stop being read: the
  value-dictionary header trailer without its rank-table key, a path-statistics record that ends
  before its page-key bitmap length, and number-region encodings 0 and 1.
- Add [QRY-802](QRY-query-execution.md#qry-802--a-failed-query-releases-the-read-transactions-it-opened).
  A failed query in a session that outlives it releases the read transactions it opened, waits for
  its own running revision reads first, and leaves cross-query holders and earlier queries'
  transactions alone. The lifetime after a successful query is unchanged.
- Add [NATIVE-502 to NATIVE-507](NATIVE-embedded-c-api.md#25-shared-library-build-artifact), the
  build artifact of the native library on Linux x64: an independent target, the pinned toolchain,
  dependencies and CPU target, the exported-symbol inventory with the ABI 0 preview identity, a
  binary that carries no host path in any form it could take — UTF-8 or UTF-16 text, raw or inside
  an embedded gzip member — and no unreviewed dependency, the package manifest, and loadability with
  the engine probe. The runtime requirements NATIVE-101 to NATIVE-501 are unchanged.
- Implement the conditional-write token: [TXN-311](TXN-transactions-durability.md#txn-311--conditional-write-preconditions),
  [JAPI-111](JAPI-java-api.md#japi-111--conditional-write-precondition),
  [CONF-109](CONF-configuration.md#conf-109--required-preconditions-setting),
  [REST-204](REST-api.md#rest-204--conditional-write-token-preconditions),
  [REST-205](REST-api.md#rest-205--conditional-write-token-output),
  [REST-211](REST-api.md#rest-211--conditional-write-failure-response) and
  [REST-217](REST-api.md#rest-217--resource-create-or-replace-preconditions) move to partial with mapped tests.
  [REST-217](REST-api.md#rest-217--resource-create-or-replace-preconditions) now evaluates the token on
  `PUT /{database}/{resource}` against the resource the replacement would destroy, requires that state again
  when the replacement is published so a commit that lands while the body is read is answered 412 and kept
  ([TXN-405](TXN-transactions-durability.md#txn-405--atomic-resource-replacement)), answers 428 when that
  resource persists `requirePreconditions` and the request carries none, carries the setting over to the
  published replacement, and refuses a multipart upload naming such a resource before any file is
  imported; the contradicting statement that a token-valued `If-Match` is answered 400 is gone.
  [REST-212](REST-api.md#rest-212--precondition-scope-for-root-and-query-mutations) is implemented for
  updates without a node target and, for queries, at the engine's write boundary; it stays partial for
  one recorded residual: what a function committed earlier in the same query stays when a later step
  is refused. REST-212, and with it
  [REST-210](REST-api.md#rest-210--resource-creation-and-query-import-boundaries), are amended to
  require the refusal on every mutating route that names no single resource — the creation of a
  database and the multipart bulk creation beside the two deletes and the database-wide query route —
  and to name `If-None-Match` beside `If-Match` and the legacy request `ETag` there.
  Retire REST-218, the interim node-hash precondition, and remove the hash wording from REST-203.

- Correct the promotion condition of the [MEM](MEM-memory-pool.md) chapter preamble and of the
  Gap/note of [VER-201](VER-versioning-bitemporal.md#ver-201--timestamp-precision-and-persistence):
  both now stay below `enforced` until a passing default-lane result is attributed to them
  (CONV-102), not until the trace tooling of CONV-104 records one. That tool reads sources and
  configuration, never test results, so the condition it was given could never be met. No
  requirement text and no status changes.

- Add [CONV-401](CONV-conventions.md#conv-401--requirement-references) to
  [CONV-406](CONV-conventions.md#conv-406--requirement-derived-test-selection): the forms in which
  tests and code cite a requirement, the traceability report of `spec_trace.py`, the class of the
  CI lanes a mapped test runs in, `waivers.yml`, the report-only rollout with its switch, and the
  requirement-derived tests of the PR mutation lane.
  [CONV-101](CONV-conventions.md#conv-101--normative-statements-and-stable-identity) and
  [CONV-104](CONV-conventions.md#conv-104--traceability-rollout) move from `proposed` to `partial`,
  their evidence now the tool and its tests, without changing requirement text. Record QRY-205 as
  retired, correct REST-405's status from `implemented` to `partial` and give it the Gap/note its
  fields lacked.

- Add [NATIVE-508](NATIVE-embedded-c-api.md#native-508--shipped-executables-contain-no-build-host-path).
  A shipped native executable contains no path of the host that built it, and creating its logging
  context at run time changes neither its log output nor its standard output.

- Clarify [CONV-205](CONV-conventions.md#conv-205--pr-mutation-lane-mutant-scope): the L1 exclusion's
  stated reason. Requirements such as TXN-904 and NATIVE-508 do specify log output; each is verified
  by its own check rather than by the mutation lane. The shape, the filter and the census are unchanged.

- Add the [OPS](OPS-operations.md) chapter with its distribution scope, OPS-101 to OPS-106: supported platforms per
  artifact, native archives, one profile per release, a smoke test of every staged artifact with exact expected output,
  promotion of exactly what was tested, and a rehearsal that proves a broken artifact blocks the release.

- Clarify [FMT-202](FMT-disk-format.md#fmt-202--page-framing-and-checksum-scope).
  A reader may verify nonempty, direct, non-mapped FileChannel buffers with the system's
  unseeded XXH3 function on 64-bit Linux, from a trusted absolute library path the operator
  supplies and only after that library matches Java in every length class. Java stays the
  default and the fallback; framing, stored checksums and the writer path are unchanged.

- Clarify [JAPI-108](JAPI-java-api.md#japi-108--resource-local-transaction-scope).
  Internal sequential commit throws with its failed participant, compensation outcome and cause;
  manager shutdown attempts each pending transaction once and aggregates failures.
  Internal rollback attempts every participant, reports each failure with its index, and always
  deregisters, so shutdown cannot commit an aborted transaction. A closed participant is no
  callback refusal on either exit; on commit it is reported where its pre-commit head is read.

- Add [REST-223](REST-api.md#rest-223--commit-metadata-of-an-update): an update publishes one revision that
  records `commitMessage` and `commitTimestamp` in every insertion mode of both formats, and refuses
  with 400 a timestamp it cannot record and an XML target that is an attribute or a namespace node.
  Refusal timing for `PUT` and queries, including the resource-configuration exception, follows
  [REST-223](REST-api.md#rest-223--commit-metadata-of-an-update).
- Amend [REST-203](REST-api.md#rest-203--serialization-revision-selection) and
  [REST-205](REST-api.md#rest-205--conditional-write-token-output): HEAD selects revisions exactly as the
  matching GET does, including the range selectors, and carries no `ETag` where that GET carries none.
  A revision outside the history, a descending range and a timestamp that cannot be parsed are a 400 on both.
  HEAD also answers that GET's status and `Content-Type`: format, 404, 410, body and window parameters.
- Amend [REST-209](REST-api.md#rest-209--error-status-and-safe-response): a read of a revision retention
  pruned is a 410 with or without a `snapshot`, on the history, diff and path-summary routes too.
- Clarify [REST-203](REST-api.md#rest-203--serialization-revision-selection): a read of a resource is answered in
  the format it stores unless `Accept` names only the other one, so `Accept: */*` reads an XML resource as XML. Every
  request this changes failed with 500 before. XML `maxLevel` cuts every branch at the same depth.
- Clarify REST-218. A stale node hash must identify `If-Match` in the 400 response for updates and deletes.
- Clarify REST-218: `If-Match` takes the decimal node hash of the
  `ETag` response header and never the hexadecimal `metadata.hash`; every 400 states the accepted form.
- Correct REST-218 on document-root targets. The sentence that such a
  target keeps accepting the request without the header held only for deletes: an update re-targets a document root that has a
  child to that child and is checked against its hash, so only an update of an empty document root skips the check. A delete
  addressed at the document root reads no precondition and then fails with 500, recorded as an open server defect.
- Clarify [REST-101](REST-api.md#rest-101--one-rest-schema-baseline): the served `info.version` is the build's, and the REST
  suites hold every response of a documented operation against the bundled schema.
- Clarify [REST-208](REST-api.md#rest-208--json-only-diff): the schema documents the 400 for an XML diff that the server
  already answered, instead of a literal `null`.
- Require the existing TXN-302 and TXN-303 crash harnesses on each release candidate, weekly and on demand. Missing or skipped evidence blocks publication.
- Clarify [VER-401](VER-versioning-bitemporal.md#ver-401--transaction-time-and-valid-time-are-distinct).
  Reserve chunk-sized scratch only for operations that need it.

- Clarify [FMT-104](FMT-disk-format.md#fmt-104--revision-directory-geometry).
  Bound outstanding cache requests during revision-directory preload and retry after read failures.

- Clarify [FMT-102](FMT-disk-format.md#fmt-102--superblock-bytes).
  Repeated channel opens can reuse a validated path while preserving resource invalidation.

- Clarify [VER-401](VER-versioning-bitemporal.md#ver-401--transaction-time-and-valid-time-are-distinct).
  An opt-in prepared lookup requires proof of an unchanged interval index and array membership.

- Clarify [VER-301](VER-versioning-bitemporal.md#ver-301--versioning-strategy-equivalence).
  A prepared integer reader answers an exact read at the pinned revision from the caller's pin.

- Clarify [VER-401](VER-versioning-bitemporal.md#ver-401--transaction-time-and-valid-time-are-distinct).
  A JSON revision range is one collection operation that decorators delegate: one borrowed session
  and revision ceiling, and a revision holding no JSON document contributes no item instead of
  failing the range.

- Clarify [VER-401](VER-versioning-bitemporal.md#ver-401--transaction-time-and-valid-time-are-distinct).
  Only a gap proven within the selected revision permits skipping valid-time fork probes.

- Clarify [VER-301](VER-versioning-bitemporal.md#ver-301--versioning-strategy-equivalence).
  A differential record page keeps one full base and accumulates the changes made since that base.

- Clarify [VER-301](VER-versioning-bitemporal.md#ver-301--versioning-strategy-equivalence).
  A revision-root read with the window off fetches nothing but the length header and the root body,
  and the look-behind stays at the default without published offsets.

- Clarify [VER-401](VER-versioning-bitemporal.md#ver-401--transaction-time-and-valid-time-are-distinct).
  A reversed JSON revision range is rejected before a session is borrowed, and a declined prepared
  valid-time candidate leaves the next one the root array.

VER-206 and REST-222: exclude synthetic document key 0 from node history, preserve base compact and slotted bytes, and make XML withMetaData=false match omission.

REST-222: XML full metadata uses the existing REST namespace, resolves prefix bindings and refuses expanded-name conflicts before emitting the affected start tag.

- Clarify [VER-206](VER-versioning-bitemporal.md#ver-206--last-modified-revision-stamping) for direct child edits, repeated mutations, document roots and replay.
  Add [REST-222](REST-api.md#rest-222--node-revision-metadata) for the corresponding JSON and XML metadata.
- Clarify TXN-604 and FMT-106 for repeated power loss. A recovered prefix survives an interrupted
  append and a discarded attempt cannot shadow a reused revision number. Document internal
  compensation through the last participant under JAPI-108. The writer meets these rules on the
  default preallocated FILE_CHANNEL profile, verified by `TwoCrashRecoveryTest` and
  `TransactionImplTest`. No new public API or default.

- Scope [REST-402](REST-api.md#rest-402--snapshot-token-of-a-query-request) /
  [REST-403](REST-api.md#rest-403--revision-pinning-by-a-snapshot) to query requests: `snapshot` is
  a parameter of a query, so a read without `query` ignores it, is served at the revision it selects
  normally and answers no `Sirix-Snapshot` header, and the window-pair refusal is a query request's.
  This is what the server does and what the served OpenAPI documents; only the prose was unscoped.
  `revision` and `revision-timestamp` remain the way to pin a read without a query. No new default.
- Amend [QRY-801](QRY-query-execution.md#qry-801--one-resolver-answers-every-implicit-revision):
  the implicit-revision resolver is asked with the resource's session alone. The session names the
  resource the engine opened and the database directory it lies in, which is the identity a REST
  pin records, so the database and resource names it used to be passed told it nothing its one
  argument does not. Resolution is a per-row path, and it now reads that identity once per open
  resource. No new default.
- Add [REST-501 to REST-504](REST-api.md#rest-501--path-summary-request-and-revision-selection).
  The existing experimental path-summary route always returns the served revision and typed JSON
  or XML path segments alongside its display fields. It validates revision selection even for
  disabled indexes and gives explicit refusals for invalid requests, absent resources and pruned
  revisions. The contract bounds indexed read work independently of document multiplicity.
  Pre-1.0 change to the default response and error statuses, approved by the maintainer.

- Amend [CONV-205](CONV-conventions.md#conv-205--pr-mutation-lane-mutant-scope): the interceptor, the
  PR mutation lane and the weekly curated core run pin PIT 1.30.2, whose feature parser reads
  comma-separated parameters. The census still follows from the changed-line map rather than from a
  second feature parameter, so reporter and interceptor share one path. No new default.
- Amend [REST-402](REST-api.md#rest-402--snapshot-token-of-a-query-request): a token records each
  database and resource as the engine opened it - the resource by its own name, its database by the
  directory the resource lies in - whatever spelling the request used, because a query literal is no
  path parameter. One physical target has one pin however a snapshot's requests spell it, and the
  name rule the previous entry gave decoding now describes what the server writes. Only a lookup
  that finds no database resolves the name it was given, and a name with no canonical form names no
  pin. No new default.
- Correct [QRY-801](QRY-query-execution.md#qry-801--one-resolver-answers-every-implicit-revision):
  a lookup that answers no document - an empty revision 0, or a resolver that refuses - releases
  nothing. The database hands out one session per resource and owns its lifetime, and a borrower
  holds that session before it begins its first transaction, so the transaction-count release rule
  of the entry below is withdrawn; the session stays cached and usable until the database closes.
  Opening no reader for revision 0 and the unchanged refusal stay, and the vectorized pipeline
  resolves outside the scope that closes a session when a reader fails to open. No new default.
- Amend [REST-402](REST-api.md#rest-402--snapshot-token-of-a-query-request) /
  [REST-403](REST-api.md#rest-403--revision-pinning-by-a-snapshot): decoding a token checks every
  recorded database and resource name against
  [CONF-105](CONF-configuration.md#conf-105--input-bounds)'s canonical naming rule and answers the
  existing malformed-token 400 for any other name, and the recorded-existence check belongs to the
  request - each recorded resource is checked once per request, a resource recorded while the
  request evaluates by the next lookup that covers it, and every continued request checks afresh.
  No new default.
- Extend [QRY-801](QRY-query-execution.md#qry-801--one-resolver-answers-every-implicit-revision) to
  every collection route that resolves a revision the selection does not name: a refused resolution
  reaches the caller unchanged and releases only a session no reader holds a transaction on, and a
  collection reaches its "no document" answer for the empty revision without opening a reader for
  that revision, in the JSON collection as in the XML one. No new default.
- Correct [QRY-801](QRY-query-execution.md#qry-801--one-resolver-answers-every-implicit-revision): an
  unresolved explicit revision or instant is probed at the resource's physical head rather than
  declining the metadata probe, so it keeps the index route it takes without a snapshot while still
  invoking no resolver and recording no pin; a collection answering no document at an implicitly
  resolved empty revision releases the session it opened unless another reader holds it. Clarify
  [REST-403](REST-api.md#rest-403--revision-pinning-by-a-snapshot): a pruned revision answers 410
  whether the snapshot pinned it or the request named it, and the message must not attribute an
  explicitly named one to the snapshot.

- Clarify [REST-402](REST-api.md#rest-402--snapshot-token-of-a-query-request) /
  [REST-403](REST-api.md#rest-403--revision-pinning-by-a-snapshot): a resource-scoped query records
  a pin for the resource it addresses only when it names no `revision` and no `revision-timestamp`,
  and deciding whether an analytical executor may serve the request records none either, so
  replacing that resource between windows leaves an explicit read served, not refused with 410.

- Clarify QRY-801 / REST-403: explicit timestamp sources retain projection-serving providers without
  bootstrap pins; an implicit empty revision contributes no temporal head/history item, including
  node key 0, and is absent for deletion checks.

- Clarify QRY-801 / REST-403: metadata probes distinguish unresolved explicit revision/time operands
  from implicit head defaults, and must not add snapshot pins for solely explicit selections.

- Clarify QRY-801's retained-item identity across displaced shared readers and REST-403's absence
  of a resource context at an implicitly resolved empty revision, including `nodeId=0`; explicit
  revision/timestamp selection and node-key validation retain their existing behavior.

- Clarify [QRY-801](QRY-query-execution.md#qry-801--one-resolver-answers-every-implicit-revision) reader ownership
  and the prohibition on opening or prefetching beyond a temporal ceiling; clarify
  [REST-403](REST-api.md#rest-403--revision-pinning-by-a-snapshot) that deleted recorded targets return
  410 before resource-context opening, for JSON and XML routes alike. Restores the snapshot contract.

- Add [FMT-222](FMT-disk-format.md#fmt-222--reserved-store-feature-bit-for-access-group-encryption)
  and [FMT-223](FMT-disk-format.md#fmt-223--reserved-page-extension-tags-for-key-generation-access-group-and-per-record-key-ids),
  reservations for a later access-group encryption feature (keys for single subtrees, a key
  generation per revision, group keys wrapped for each member). `incompat` store feature bit 0 is
  reserved to mark a store that holds group-encrypted content, and the shared required
  page-extension tags `0x81`, `0x82` and `0x83` are reserved for a page's key generation, its
  access group and a marker that it carries key IDs per record. A 1.0 writer emits none of them and
  the extension-block writer refuses the tags; a 1.0 reader refuses each, naming the reservation.
  All four were refused as unknown before, so no stored byte and no accepted image changes, and
  1.0 gains no key hierarchy, file or setting. Amend FMT-203 and FMT-204 with one sentence each
  that points to the reservation. Requested by the maintainer on 2026-12-11.

- Add [FMT-220](FMT-disk-format.md#fmt-220--reserved-zstandard-codec-id) and
  [FMT-221](FMT-disk-format.md#fmt-221--reserved-indirect-page-reference-form-flag), the two
  reservations made before the format freeze. Codec ID 5 is reserved for Zstandard in every
  page-local codec ID field (the monolith, inline and chunked record-page bodies, region payloads
  and overflow payloads), and flag `0x01` of an indirect page (kind 4) is reserved to announce a
  reference form other than the 1.0 form. A 1.0 writer emits neither; a 1.0 reader refuses each,
  naming the reservation. Both values were refused as unknown before, so no stored byte and no
  accepted image changes, and 1.0 gains no codec, setting or feature bit. Decided by the maintainer
  on 2026-11-15 (footprint plan items S5 and S6): a later 1.x release can then add Zstandard as an
  opt-in setting for cold data and a denser indirect-page reference form without a second format
  generation.

- Add [TXN-909](TXN-transactions-durability.md#txn-909--what-a-nodes-hash-covers) and
  [TXN-910](TXN-transactions-durability.md#txn-910--hash-maintenance-of-moves-and-renames), and
  correct the rationale of TXN-311 and every echo of it that said a reorder or a same-depth move
  leaves the rolling hash unchanged: the conditional-write-token paragraph and REST-204's gap note
  in REST-api.md, REST-204's retirement reason in RETIRED.md and JAPI-111's planned-test prose. The
  hash stays retired as a precondition in every hash mode, now on the reason that holds: a hash
  exists only where `hashKind` is ROLLING and is a 64-bit non-cryptographic value, evidence of
  equal content and not proof. TXN-909 states what a node's hash covers on a ROLLING resource:
  every own hash covers the left sibling key and none the right one, so a
  move of a JSON array scalar or of an XML text, comment or processing instruction among its
  siblings now changes the hashes, and an append no longer changes the hash of the record before
  it. Clause 6 requires XML and JSON inserts, removals, moves and imports to update the hashes
  of relinked records and their ancestors through the document root (2026-12-14). The result
  must equal a full recomputation in both models. Update the TXN-903 implementation note and
  the CONV-306 inventory for the XML import fold and its allocation check. TXN-910 states how
  a move and a rename maintain stored hashes. Own hashes are replaced, the
  children's part stays, and an XML move that removes no record computes own hashes only up to the
  lowest common ancestor of the former and the new parent, reads the records it rewrites through
  the write path alone and writes each path record in one walk; an XML rename writes each ancestor
  once and stores the name keys that a creation with that name stores, so a record renamed back has
  the hash it had. Stored hash values of ROLLING resources
  change, without a compatibility path; hashing stays off by default. Decided by the maintainer on
  2026-12-11 (left sibling key only, before the 1.0 format freeze). Remove the unused JSON record
  base classes `AbstractStringNode`, `AbstractBooleanNode` and `AbstractNullNode`.

- Amend the Dashboard paragraph of
  [CONV-304](CONV-conventions.md#conv-304--nightly-trend-tier): a link within the page lands on an
  element of it, and a listed change of a metric its group does not draw links to the card of its
  workload. A bug fix of the page, no new default.

- Amend [CONV-305](CONV-conventions.md#conv-305--nightly-benchmark-set-and-the-document-read-benchmark)
  with query legs (stage 1d of the nightly redesign) and
  [CONV-304](CONV-conventions.md#conv-304--nightly-trend-tier) so that a query leg's allocation is a
  judged machine-independent figure. The set gains whole JSONBench and ClickBench queries, one series
  per query: in every process a timed leg records the CPU and wall-clock time of the fastest later try
  (informational) and an allocation leg, measured under CONV-302's JVM conditions, records the bytes
  all threads allocated in the last try (judged). Every answer is compared with a committed reference
  by the kit's differential, and a wrong answer records the query's rows as rejected. The stores are
  loaded before the night, the JSONBench corpus only when its pinned checksum matches. Requested by the
  maintainer on 2026-12-06 (query results of ClickBench and JSONBench on the dashboard).

- Amend [CONV-305](CONV-conventions.md#conv-305--nightly-benchmark-set-and-the-document-read-benchmark)
  and [CONV-304](CONV-conventions.md#conv-304--nightly-trend-tier) for the workload benchmark set of
  the nightly redesign (stage 1c). Every entry of the set names its dashboard group (point reads,
  range reads, index reads, writes, time travel, diff, storage components); the recorder refuses an
  entry without one. The document-read benchmark gains a child axis scan over the top-level array and
  a following axis scan from the middle record, and needs at least two records; the new HOT
  index-read benchmark measures a CAS range scan of 1,000 keys, a PATH index scan and a NAME index
  point lookup on `movies.json`. A night needs 10 accepted processes instead of 20, and one process
  of the set fits a tenth of the recorder's budget instead of a twentieth; nights recorded with 20
  stay recorded. Needs the maintainer's confirmation before merge.
- Amend [CONV-304](CONV-conventions.md#conv-304--nightly-trend-tier) with a Dashboard paragraph: the
  page is organised by the workloads of the manifest `dashboard.json` (group, title, unit, judged
  metrics); a workload without a recorded night is shown as pending, never as an empty chart; a series
  no workload claims is still shown; a hosted runner's CPU time of one benchmark is one chart with a
  colour per CPU class and no line across classes; a chart's value range spans at least 10 % of its
  midpoint; and the page may load the stylesheet and images of the site that serves it. Requested by
  the maintainer on 2026-12-06 and 2026-12-09 (a Hardwood-like page of reads, writes, indexes and
  queries that looks like sirix.io).
- Add [REST-219](REST-api.md#rest-219--no-result-window-on-a-mutating-query): a query request
  with `startResultSeqIndex` fails with 400 before any effect whenever it would mutate — whether
  the query is updating or mutates through a function call such as `jn:store`, `jn:replace-resource`
  or `sdb:commit` — because every window re-evaluates the query and used to apply its updates once
  per page. A caller without the required role still receives 403 first. `endResultSeqIndex` without
  `startResultSeqIndex` describes no window and is refused with 400 naming both parameters, for any
  query: it used to be ignored, so the whole result sequence was serialized and an updating query
  committed once per request. Both query routes now read the window from
  the query string first and, on the `POST` routes that read a request body, from the JSON body as a
  fallback: the resource-scoped route used to ignore a body window, so such a request got the whole
  result sequence and, when it mutated, committed once per request. The experimental
  `plan`/`planStage` parameters are ignored on a windowed request, which answers with the plain
  result envelope.
- Amend [REST-203](REST-api.md#rest-203--serialization-revision-selection): `startResultSeqIndex`
  and `endResultSeqIndex` must be decimal 64-bit integers in the query string and, where a request
  body is read, in the JSON body alike; a value of another type fails with 400 naming the parameter,
  before the query is evaluated. In the body such a value used to become an internal error, or a
  silently truncated window for a fraction; in the query string it already failed with 400, but the
  message did not name the parameter. A body value is refused by its JSON type, not by quoting it.
- Add [REST-220](REST-api.md#rest-220--cross-origin-header-access): an admitted cross-origin
  request gets both halves of the schema's header contract — every response header `openapi.yaml`
  declares is exposed, so a browser client can read `ETag` and `Sirix-Diff-Source`, and every
  request header it declares is allowed by the preflight, so that client can send the `If-Match`
  and `If-None-Match` preconditions back.
- Record the count-source integration of the diff-annotated read
  ([REST-304](REST-api.md#rest-304--diff-metadata-change-type-counts-and-sizes),
  [REST-309](REST-api.md#rest-309--work-response-size-and-allocation-budgets-of-the-diff-read)):
  the read decides count availability by the resource's `descendantCounts` setting (CONF-110), so
  a hashless resource that stores counts reports exact sizes; the independent-count and
  count-reuse cases of the conformance plan run, the large-subtree allocation case stays gated.
  No requirement text changes.
- Add [REST-221](REST-api.md#rest-221--name-indexes-built-by-the-creating-commit):
  `PUT /{database}/{resource}` accepts the repeatable `nameIndex` parameter and builds one name
  index per named field in the transaction that shreds the body, before its commit, so the
  revision that stores the document also stores its indexes and no index-only revision is made.
  An empty or repeated value, the parameter on an XML body, and the parameter on
  `POST /{database}`, which builds no such index, are each a 400 before anything is
  touched. The JSON store, load and replace functions take the same as the `nameIndexes` option
  ([store and load functions](../docs/STORE_LOAD_FUNCTIONS_SPEC.md#json-name-index-option)).
- Add [REST-401](REST-api.md#rest-401--query-result-window-and-continuation-signal) to
  [REST-404](REST-api.md#rest-404--no-snapshot-on-a-mutating-query): revision-pinned paging of
  query results. A paged query answers `Sirix-Result-More` and a `Sirix-Snapshot` token; sent back
  as `snapshot`, the token pins every implicit revision selection to the revision an earlier page
  read, or for a resource no earlier page read to the revision valid at the snapshot instant, with
  no server-held state. A replaced, removed or pruned pin answers 410, and a resource that held no
  document at the snapshot instant contributes none, in JSON and in XML alike. The token pins the
  window it continues and is accepted only together with `startResultSeqIndex`; on its own it is
  refused with 400. REST-404 therefore follows from REST-219's refusal of mutating paged queries,
  and both headers join REST-220's exposed list. No window cap is set; that is a new default and
  waits for the maintainer.
- Add [QRY-801](QRY-query-execution.md#qry-801--one-resolver-answers-every-implicit-revision)
  (maintainer decision of 2026-12-09): a query's store carries an implicit-revision resolver, by
  default the most recent revision, and every read path that selects a revision the query does not
  name consults it, the vectorized pipeline, index routes, executors and the functions that start
  from the most recent revision included. REST-403 passes its snapshot as that resolver, so under a
  token `sdb:most-recent-revision` answers the pinned revision, `jn:last-existing` and
  `sdb:item-history` stop at it, and `jn:next`, `jn:last`, `jn:future` and `jn:all-times` reach no
  revision past it, answering the pinned revision in the item's own view. A resolver answers the
  bound without first reading the most recent revision, so no commit in between escapes it, and a
  resolved revision 0, the empty revision, means the resource held no document then: its collection
  answers no document and a function that reads its document fails as for a resource that is not
  there. The XQuery temporal axes
  on XML nodes read the most recent revision, the head, and not the pinned revision: brackit steps
  them through the node with no query context to carry the resolver. QRY-801's note records that
  gap and its deferred follow-up.

- Require in [MEM-202](MEM-memory-pool.md#mem-202--proportional-eviction-up-to-the-shortfall) that a
  detached page be marked orphaned before the lock serializing the cache's detachments is released,
  and that marking take no monitor. Deferring the physical close past that lock, as the entry below
  requires, left the page unmapped and not yet dead for the length of the close, where a thread
  taking a cached page private cannot tell a transfer of ownership from a page the cache is about to
  close — the HOT copy-on-write kept a retired leaf and handed it to the transaction-intent log
  ([write-up](../docs/postmortems/detached-page-orphan-handoff.md)). The orphan mark is part of the
  detachment, not of the close. No new default.

- Require in [MEM-202](MEM-memory-pool.md#mem-202--proportional-eviction-up-to-the-shortfall) that
  a cache, under its eviction lock and inside its map-compute functions, do no more than detach an
  entry and leave the physical close of the detached page — which takes that page's monitor — to
  after both are released, a relief call retiring each detached page before it returns; and that a thread asking
  the allocator while holding a page's monitor hold a guard on that page, so the page is no eviction
  candidate for that window. Close the page-monitor and last-owner region-table-monitor cycle,
  including guarded admission: guards are acquired outside compute, with publication retried when
  the mapping changes. Cover real refusals for every derived column and HOT slot growth, last-owner
  teardown, slot relief, replacement and colliding guarded admissions.

- Require in [MEM-202](MEM-memory-pool.md#mem-202--proportional-eviction-up-to-the-shortfall) that
  relief never waits for a lock a thread requesting a frame can hold, and that relief and admission
  complete while another owner of a cached page's region table holds that table's monitor. State in
  the same requirement that the bytes a relief call reports as freed are the frame bytes charged for
  the entries it evicted — the figure recorded at admission, which is the amount by which the
  cache's frame bytes drop.

- Record in [MEM-202](MEM-memory-pool.md#mem-202--proportional-eviction-up-to-the-shortfall) that a
  cache charges an entry's frames when it admits it, so the frames a cached record page takes
  afterwards — a region a query builds on first use — are missing from that cache's share until the
  entry is replaced or evicted. Relief then asks it for too little, the allocator refuses again and
  relief runs again, which makes the effect a further relief call and never a wrong result. Charging
  such a region to the owning cache is an open point.

- Record in [MEM-202](MEM-memory-pool.md#mem-202--proportional-eviction-up-to-the-shortfall) that a
  region table two cached pages retain counts its allocator frames in both caches, so relief can
  report up to that many bytes more than it freed while the table is shared; the allocator asks
  again while the pool has no room, which makes the effect a later relief and never a wrong result.
  Single ownership of a shared table's frames is an open point.

- Define in [MEM-202](MEM-memory-pool.md#mem-202--proportional-eviction-up-to-the-shortfall) the
  frame bytes of a cache as the allocator frames its entries hold, and state the two parts that do
  not count: the Java heap an entry retains (a HOT leaf's estimate; a record page's unexpanded
  chunks and deferred region payloads) and native memory that is no allocator frame (a region
  table's own-arena payloads). A region table's and a sidecar's allocator frames do count. The
  earlier text said "the native memory its entries retain" and named only HOT-leaf heap as excluded,
  which counted a record page's heap as frames.

- Note in [MEM-202](MEM-memory-pool.md#mem-202--proportional-eviction-up-to-the-shortfall) that the
  per-round truncation of a cache's credit to whole bytes drifts past the stated two entries over a
  sequence long enough to evict the whole frame budget, and that carrying the fraction would change
  the rule. Requirement text and behaviour unchanged.

- Record in [MEM-201](MEM-memory-pool.md#mem-201--one-frame-budget-no-per-cache-caps) and
  [MEM-202](MEM-memory-pool.md#mem-202--proportional-eviction-up-to-the-shortfall) what bounds the
  heap a cached complete HOT leaf retains beside its frame: only the frame budget, through the
  leaves it admits, and relief neither counts nor frees it except by evicting the leaf. No behaviour
  changes; the Gap/note carries it as an open point of 2026-12-09.

- Amend [MEM-202](MEM-memory-pool.md#mem-202--proportional-eviction-up-to-the-shortfall): a cache's
  evicted frame bytes stay within **two** entries of its proportional share, not one, and within one
  entry only where two caches hold frames. The proportional rule itself is unchanged; the one-entry
  bound did not hold for one dominant cache beside several small comparable ones, because the cache
  furthest behind gives and a small cache's whole entry credits the dominant one almost all of it on
  top of a positive balance.

- Change [MEM-201](MEM-memory-pool.md#mem-201--one-frame-budget-no-per-cache-caps) and
  [MEM-401](MEM-memory-pool.md#mem-401--configuration-surface): the frame caches have no cap at all.
  `sirix.cache.recordPage` and `sirix.cache.recordPageFragment`, optional caps in the first step-2
  text, are removed and refused when set; only proportional relief (MEM-202) decides which cache
  gives frames back. The limits that remain are named in MEM-201: heap-only caches, the verification
  buffer manager and test seams. A cache without a cap also gets no background clock sweeper, which
  has nothing to defend there; `sirix.clockSweeper.highWaterPercent` reaches only the caches that
  keep a cap, and of those only the ones of the manager whose sweepers `Databases` starts. The
  verification manager and the explicit-weight constructor run without a sweeper and hold their caps
  where the cache enforces them, on every put and load. The requirement's title changes with the
  rule.
- Amend [MEM-203](MEM-memory-pool.md#mem-203--step-2-acceptance-or-fallback) (maintainer decision
  of 2026-12-09): step 2 may also land with every `regression` verdict explained by a recorded cause
  and accepted by the maintainer in the requirement's note, which records an accepted verdict with
  its cause, its evidence and the change that removes the cause. The second comparison has one such
  verdict, the JVM load's median commit time, accepted that day as explained by a sync collision
  with the derived-index maintainer and removed by a change of its own. Status moves from proposed
  to partial. CONV-302's outcome rule is unchanged.
- Correct the test mapping of [MEM-202](MEM-memory-pool.md#mem-202--proportional-eviction-up-to-the-shortfall)
  and the [CONV-306](CONV-conventions.md#conv-306--exact-zero-allocation-budgets) inventory row of
  `PressureReliefAllocationBudgetTest`: what it measures is that relief allocates nothing per evicted
  entry inside a clock revolution that has already started, every measured window's revolution being
  started by the relief that ends its preparation. The start of a revolution allocates one key
  iterator over the cache. No requirement text changes.
- Change [MEM-202](MEM-memory-pool.md#mem-202--proportional-eviction-up-to-the-shortfall): byte
  relief no longer has a priority between the frame caches (combined record pages, then HOT leaves,
  then fragments). Every frame cache gives in proportion to the frame bytes it holds, with a carried
  remainder per cache and its own clock inside; what a guarded cache cannot give, the others give.
  Caches equally far behind their share give in a stated order, fragments first.
  The MEM-203 comparison found the strict order emptying a small cache in use before a large cold
  one gave an entry. Slot relief keeps its order. The requirement's title changes with the rule.
- Amend [CONV-303](CONV-conventions.md#conv-303--results-ledger-and-conditions-record) and
  [CONV-304](CONV-conventions.md#conv-304--nightly-trend-tier) (maintainer decision of 2026-12-06):
  on a hosted runner the machine-independent metrics, allocation per operation and the engine's work
  counters, are judged and pooled over every CPU class of the runner pool, computed when the ledger is
  read and without rewriting a row; CPU time is informational per CPU class and hosted wall-clock time
  is no longer drawn. A scheduled night is named by the cron firing it belongs to. The Window paragraph
  no longer asks the schedule to keep a run out of the window, which 5-20 hour start delays make
  impossible: a deferred night must not be lost, is merged by every later run and tried at least every
  six hours, a deferral is a warning on the run, and a publish asks the site that serves the dashboard
  to deploy it. The 14-night trend rule is unchanged.

- Correct the test mapping of [MEM-106](MEM-memory-pool.md#mem-106--platform-release-primitives)
  item (5): the macOS re-charge test also witnesses per page through `mach_vm_page_range_query`
  that the release reached every page of the run and that `MADV_FREE_REUSE` left none reusable, it
  bounds the footprint drop by the run size with up to 1/8 of the run allowed short for memory
  other threads of the process gain meanwhile, and it holds only the release between its two
  footprint samples. Item (1) keeps its exact "drops by at least the run size" bound; whether to
  give it item (5)'s allowance is recorded in MEM-106's Gap/note as the chapter's one open
  question. No requirement text changes.

- Add [FMT-219](FMT-disk-format.md#fmt-219--number-type-tags): one number type tag table (Double 0,
  Float 1, Integer 2, Long 3, BigInteger 4, BigDecimal 5, and 0x7F as the fused overflow descriptor)
  for the record codec and every slotted-heap image, frozen at 1.0. The `NUMBER_VALUE` heap image's
  own numbering is retired before the freeze (maintainer decision of 2026-12-06), and every decoder
  refuses a tag outside the table. FMT-219 also defines the body after each tag, one byte sequence
  in every encoding; the `NUMBER_VALUE` heap image's `BigInteger` and `BigDecimal` bodies now match
  the record codec's.
- [CONF-110](CONF-configuration.md#conf-110--descendant-count-setting),
  [FMT-501](FMT-disk-format.md#fmt-501--descendant-count-field-of-container-records),
  [JAPI-112](JAPI-java-api.md#japi-112--descendant-count-option-and-honest-refusal),
  [TXN-901](TXN-transactions-durability.md#txn-901--descendant-count-definition-and-exactness),
  [TXN-902](TXN-transactions-durability.md#txn-902--per-operation-maintenance-in-ordinary-transactions),
  [REST-214](REST-api.md#rest-214--descendant-count-creation-parameter),
  [REST-215](REST-api.md#rest-215--descendant-counts-in-serialized-metadata),
  [QRY-701](QRY-query-execution.md#qry-701--sdbdescendant-count-answers-or-refuses) and
  [QRY-702](QRY-query-execution.md#qry-702--planner-estimates-never-depend-on-the-refusing-getter)
  are implemented: the `descendantCounts` setting and its creation surfaces, the count field of
  container and path-summary records, per-operation maintenance, the refusing
  `getDescendantCount()`, the counts-gated metadata field, `sdb:SIRIXDBF0007` and the planner
  fallbacks.
  [TXN-906](TXN-transactions-durability.md#txn-906--rollback-crash-and-revert-carry-counts-with-their-records)
  and [TXN-907](TXN-transactions-durability.md#txn-907--count-maintenance-work-and-allocation-budgets)
  are implemented for ordinary transactions; their cases after an exhausted import reservation,
  clause 4 and the import half of clause 5 wait for step 3. Their tests are enabled
  (descendant-count step 2) and their statuses move from proposed to partial. The requirement
  text changes in two places. REST-215 is limited to resource reads: query results carry no
  per-node metadata. Decided by the maintainer on 2026-12-05: REST-215 covers resource reads; a
  read with query ignores withMetaData and emits no per-node metadata, because query results have
  no metadata mode. TXN-902's negative-count sentence was clarified on 2026-12-05 from "MUST
  fail before it changes any record" to "MUST fail without storing the negative value and MUST
  mark the transaction rollback-only, so nothing the transaction changed is committed". Decided by
  the maintainer on 2026-12-05: the guarantee is that a negative count is never stored and nothing
  the transaction changed can commit; checking every ancestor before the change would break
  TXN-907 clause 1. TXN-908's note now records that its timed comparison is split by step:
  benchmarks 1 and 3 run before step 2 merges, benchmark 2 and the hashed import before step 3.
  TXN-308's test mapping names `AbstractNodeTrxImplTest.onlyARollbackLetsAWriterWorkAfterAFailedRemoval`
  and `XmlImportFailureRollbackTest.anImportThatFailsPartWayCommitsNothing` for its rollback-only
  sentence; no requirement text changes. TXN-901's note records a known gap:
  an XML import asked for a sibling position whose text starts with a comment or a processing
  instruction is placed below the cursor, a defect present before descendant counts; with
  `hashKind` NONE its counts are exact for the tree as stored, with ROLLING its counts and its
  ancestors' hashes are wrong until the placement is fixed.
- Record step 3 of [MEM](MEM-memory-pool.md) (MEM-301, MEM-302) as implemented, moving both from
  `proposed` to `partial` without changing requirement text: compact HOT-leaf images decode into
  blocks of one compact-image pool whose slabs are reserved from the allocator budget in 256 KiB
  units, never above the `HOT_IMAGES` share, and stay mapped and charged until the allocator shuts
  down; a refused lease evicts one compact image of its class, then decodes into an uncached scratch
  lease. Their *Verified by* entries name the spec-derived tests, which exist and pass, plus the
  pool's and the engine's own tests. A note records that slabs keep their size class in 1.0.
- Change [MEM-201](MEM-memory-pool.md#mem-201--one-frame-budget-no-per-cache-caps) and
  [MEM-401](MEM-memory-pool.md#mem-401--configuration-surface): the frame caches have no cap at all.
  `sirix.cache.recordPage` and `sirix.cache.recordPageFragment`, optional caps in the first step-2
  text, are removed and refused when set; only proportional relief (MEM-202) decides which cache
  gives frames back. The limits that remain are named in MEM-201: heap-only caches, the verification
  buffer manager and test seams. The requirement's title changes with the rule.
- Record [MEM-203](MEM-memory-pool.md#mem-203--step-2-acceptance-or-fallback): the second
  comparison has one `regression` verdict, the JVM load's median commit time, which the maintainer
  accepted on 2026-12-09 as explained by a sync collision with the derived-index maintainer. Status
  moves from proposed to partial. No requirement text changes.
- Change [MEM-202](MEM-memory-pool.md#mem-202--proportional-eviction-up-to-the-shortfall): byte
  relief no longer has a priority between the frame caches (combined record pages, then HOT leaves,
  then fragments). Every frame cache gives in proportion to the frame bytes it holds, with a carried
  remainder per cache and its own clock inside; what a guarded cache cannot give, the others give.
  Caches equally far behind their share give in a stated order, fragments first.
  The MEM-203 comparison found the strict order emptying a small cache in use before a large cold
  one gave an entry. Slot relief keeps its order. The requirement's title changes with the rule.
- [CONF-111](CONF-configuration.md#conf-111--supported-hash-kinds),
  [JAPI-113](JAPI-java-api.md#japi-113--hash-kind-api-domain) and
  [REST-216](REST-api.md#rest-216--supported-hash-kind-creation-parameter) are implemented:
  POSTORDER is removed from `HashType`, its parsers, the hash maintenance, the OpenAPI enum and the
  candidate manifest. Their tests are enabled (descendant-count step 1) and their statuses move
  from proposed to partial. No requirement text changes.
- Add REST-218 (retired later in this release, see [RETIRED](RETIRED.md)) for the interim node-hash
  precondition: an update or node delete on a hashed resource without `If-Match` or `ETag` is a 400,
  not a 500. Update the REST-204 and REST-211 gap notes that recorded the 500.
- Clarify [VER-301](VER-versioning-bitemporal.md#ver-301--versioning-strategy-equivalence) for JSON
  member renames after another edit in the same transaction, including identity and historical reads.

- Add [FMT-218](FMT-disk-format.md#fmt-218--update-diff-sidecar-identity) for incarnation-aware
  update-diff caches, including REST response boundaries and truncate/restore lifecycle rules.

- Specify the diff-annotated resource read, the server side of the web GUI's sunburst diff view
  (see the REST chapter for current implementation and conformance status):
  - [REST-301](REST-api.md#rest-301--diff-annotated-read-request-and-envelope): `diffAgainst` on
    the existing read with full metadata, its refusals, the `diff` member and the unchanged flat
    `/diff`.
  - [REST-302](REST-api.md#rest-302--change-entries-are-a-function-of-the-two-revisions): change
    entries defined by the two revisions alone, with a deleted and an inserted child paired as a
    replacement by position between their unchanged neighbours.
  - [REST-303 to REST-305](REST-api.md#rest-303--aggregated-tree-records-order-and-values): the
    aggregated tree with ghosts at their old position, per-record change type, counts, sizes from
    stored descendant counts or stated lower bounds, and the old side; hidden ghost children count
    towards collapse even when the new container has no children; only inserted, deleted and replaced
    entries confer inherited changes, never updates.
  - [REST-306 and REST-307](REST-api.md#rest-306--depth-cap-change-budget-and-unchanged-runs):
    `maxLevel` as depth cap, `changeBudget` with subtree and sibling-range groups, `runMin`,
    `nodeId` with `rootSide` (expanding a previously collapsed scope root recomputes the
    shape-dependent lower bounds but preserves classification and change counts), and child
    ranges through side-qualified `startNodeKey`/`startNodeSide` and
    `lastChildKey`/`lastChildSide` (moved keys remain individually drillable).
  - [REST-308](REST-api.md#rest-308--change-sources-and-identical-results): recorded, accumulated
    and computed sources with byte-identical responses, named by the `Sirix-Diff-Source` header;
    the equivalence matrix covers the three configurations allowed by CONF-110, and pruning
    requires evidence of ordered subtree equality, not merely equal ROLLING hashes.
  - [REST-309 to REST-311](REST-api.md#rest-309--work-response-size-and-allocation-budgets-of-the-diff-read):
    work, response-size and allocation budgets (computed pruning bounds require sufficient evidence;
    work bounds include emitted records, necessary direct sibling-order comparisons and recovery
    of omitted immediate-child counts (reuse complete lengths already obtained during
    classification or necessary sibling-order comparison, with each positioning attributed once);
    classification reads are allowed below capped or collapsed
    records but traversal for descendant sizes is forbidden; width bounds exclude
    expanded non-retained scopes),
    concurrency and cancellation of diff computations,
    and the timed acceptance: 200 ms for the consecutive pair of the 50,000-node fixture and a
    paired scaling ratio of at most 2 from 100,000 to 10,000,000 nodes; the accumulation crossover
    favours accumulation only on a CONV-302 improvement verdict.
- Narrow the PR mutation lane's domain and widen its REST test scope (decided for PR 1552):
  - [CONV-205](CONV-conventions.md#conv-205--pr-mutation-lane-mutant-scope) removes the mutants of
    four Kotlin compiler-generated instruction shapes (null-check intrinsics including `!!`, the
    coroutine state-machine entry, the suspension check and the Unit bridge return), and only
    those, after the changed-line restriction, into a census of their own. The close of `use` and
    the unlock of `withLock` stay in the domain.
  - [CONV-202](CONV-conventions.md#conv-202--pr-mutation-verdict-with-dispositions) and
    [CONV-203](CONV-conventions.md#conv-203--disposition-review-abuse-limits-and-refactoring): a
    filtered mutant is not reported or judged, an entry matching one is stale and is deleted, and
    the filter is not a waiver.
  - [CONV-204](CONV-conventions.md#conv-204--lane-test-associations): a module whose tests need a
    service from the repository's own fixture is analysed with it running. REST's Keycloak-backed
    tests are selected, and code reachable only through a Keycloak-protected route is not exempted.
- Settle what the diff read's surviving mutants left open (decided for PR 1552):
  - [REST-301](REST-api.md#rest-301--diff-annotated-read-request-and-envelope) and
    [REST-307](REST-api.md#rest-307--scope-subtree-root-root-side-and-child-range): `HEAD` refuses the diff-only
    parameters without `diffAgainst` as `GET` does, and a child-range bound of key 0 is malformed,
    refused before any diff is computed.
  - [REST-308](REST-api.md#rest-308--change-sources-and-identical-results): a non-integer
    `diffAccumulationMaxOperations` is refused at start-up, and FMT-218's rule for results computed
    across an incarnation change binds the diff read.
  - [REST-309](REST-api.md#rest-309--work-response-size-and-allocation-budgets-of-the-diff-read):
    clause 8 bounds child matching for an unchanged child order at `2 × (w_old + w_new)` steps;
    an evidence-free computed comparison of a parent's child lists is classification, not `P`; the
    allocation sentence admits the amortized growth of request-local tables, and integral numbers
    are classified and emitted without allocating.
  - [REST-310](REST-api.md#rest-310--diff-concurrency-and-cancellation): page loads after a close
    are bounded like record reads, and every request, completed, failed or cancelled, releases its
    readers and database handle even when one release fails.
  - [FMT-218](FMT-disk-format.md#fmt-218--update-diff-sidecar-identity): a sidecar fragment that
    carries `data` is refused and the computed diff served.
  - [CONV-205](CONV-conventions.md#conv-205--pr-mutation-lane-mutant-scope): removing a call to an
    SLF4J or `LogWrapper` logging method leaves the mutation domain as shape L1, with a census.
- Record [MEM-201](MEM-memory-pool.md#mem-201--one-frame-budget-no-per-cache-caps) and
  [MEM-202](MEM-memory-pool.md#mem-202--proportional-eviction-up-to-the-shortfall) of step 2 as
  implemented, moving them from `proposed` to `partial` without changing requirement text: the
  frame-holding caches have no default cap and share the frame budget, `sirix.cache.recordPage` and
  `sirix.cache.recordPageFragment` are maximum caps when set, and a byte shortfall evicts by priority
  up to the shortfall rounded up to one batch. Their *Verified by* entries name the spec-derived
  tests, which are enabled and pass, and the tests added with the implementation; their gap notes
  record what the implementation settled. [MEM-203](MEM-memory-pool.md#mem-203--step-2-acceptance-or-fallback)
  stays `proposed` until its timed comparison is recorded. CONV-306's inventory gains
  `PressureReliefAllocationBudgetTest`.
- Add [CONV-306](CONV-conventions.md#conv-306--exact-zero-allocation-budgets) for every exact-zero
  allocation budget in the repository. That requirement owns the shared instrument's measurement
  contract, compilation lanes, controls, exclusions and suite inventory. The MEM-102, MEM-301 and
  FMT-214 evidence entries now reference the applicable measurement contract.

- Add FMT-210 for kind-12 flags, no kind-local codec and mixed mode-zero/packed history.
- Add FMT-211 for u16-only slot directories, complete dumps and strict side-reference framing.
- Add FMT-212 for separate u8 key and value lengths and their slot bounds.
- Add FMT-214 for posting tags and byte-width frame-of-reference postings in CAS and VALIDTIME leaves.
- Add FMT-216 for kind-9 projection flags, codec assignments and bounded frame validation.
- Add FMT-217 for writer conformance: the 1.0 writer emits every kind-12 frame in mode zero, a
  packing policy is restricted to the bits it enables, and projection compression keeps its
  inclusive 20% acceptance.
- Amend [TXN-404](TXN-transactions-durability.md#txn-404--explicit-truncate) so truncate removes
  every update-diff sidecar above its frontier, and record that removal in TXN-616's crash model
  as needing no directory barrier. Found by the stale-sidecar defect of 26 November 2026: a
  revision reissued after a truncate, by a commit that publishes no sidecar of its own, was
  served the destroyed timeline's diff.
- Retire the drafted FMT-213 (grouped key prefixes) and FMT-215 (same-frame value sharing) before
  adoption; body-mode bits `0x04` and `0x08` stay unassigned and fail at the envelope.
- FMT-210 requires a cached leaf to be admitted in mode zero, so packed images are expanded once.
- Clarify [MEM-109](MEM-memory-pool.md#mem-109--class-capacity-covers-the-frame-budget) to permit
  both recycled and returned bit sets for never-minted capacity and state their heap cost;
  per-slot version and scope metadata remain lazy.

- Clarify REST-210's multipart import boundary: one complete document per file, all JSON root
  kinds with strict JSON syntax, descriptor release even when reader construction fails, and
  database-creation failure propagation before importing files.

- Correct the test mappings of [REST-202](REST-api.md#rest-202--path-confinement),
  [REST-210](REST-api.md#rest-210--resource-creation-and-query-import-boundaries) and
  [REST-216](REST-api.md#rest-216--supported-hash-kind-creation-parameter): the multipart
  `POST /{database}` route now has live-route evidence for upload-name confinement, bulk creation
  and upload release, and REST-216's supported-kind cases are enabled rather than planned. No
  requirement text changes.

- Show a nightly series by a short label
  ([CONV-304](CONV-conventions.md#conv-304--nightly-trend-tier)). The dashboard
  names a series `Class.method` plus only the parameters whose values differ between the
  parameter sets of that method, instead of every JMH parameter, most of which are fixed
  configuration. Labels are unique and deterministic; the full name stays available on the page and
  remains the series' identity in the ledger, `analysis.json`, the issue marker and
  the page's anchors, so history, trend judgement, Otava change points and issue de-duplication are
  unchanged. Requested by the maintainer on 2026-11-29, after the dashboard showed a name of
  thirteen parameters for a benchmark whose configuration is all fixed.
- Add [CONV-305](CONV-conventions.md#conv-305--nightly-benchmark-set-and-the-document-read-benchmark),
  the rules of the nightly benchmark set and the document-read benchmark. An entry pins every
  parameter with more than one declared value, and its operation means the same work in the
  recorder's average-time legs and its single-shot allocation batches, so work undone between two
  calls is an invocation-level fixture. One process of the set fits a twentieth of the recorder's
  budget and a change that adds entries states its estimate; a process's whole allocation fits the
  allocation heap. Added and changed entries start new series and are judged only after CONV-304's
  recorded nights. `JsonDocumentReadBenchmark` reads a generated document of `records` uniform
  objects (11 stored nodes each) through a read-only cursor with every page resident: one `moveTo`
  by node key, one move of a first-child / right-sibling / parent walk, or one node of a descendant
  scan per operation. Added at the maintainer's request on 2026-11-28, with the HOT lookups and
  seek, the HOT writer's append-and-commit shot, the three JSON inserts with commit and the Chicago
  import in the nightly set.
- Specify descendant counts that are stored independently of node hashes (all requirements are
  proposed, and no product behaviour changes with this entry):
  - [FMT-501](FMT-disk-format.md#fmt-501--descendant-count-field-of-container-records): an unsigned
    varint count in container and path-summary records only, present exactly when the resource
    keeps counts.
  - [CONF-110](CONF-configuration.md#conf-110--descendant-count-setting): a required
    `descendantCounts` resource setting, fixed at creation, default on, and mandatory with hashes.
  - [TXN-901 to TXN-908](TXN-transactions-durability.md#txn-901--descendant-count-definition-and-exactness):
    - exact counts in every committed revision;
    - per-operation maintenance along ancestor chains using actual record additions and removals
      after XML normalization; value updates that add or remove no record never modify counts;
    - close-time computation of counts and hashes during streaming imports, replacing the
      commit-time postorder pass;
    - the frontier is the active path: every ancestor of the current insertion position through
      the document root, pre-existing and imported alike, plus the neighbour records at the current
      insertion position, left and right, whether pre-existing or imported; these are exactly the
      records the import can still write before it ends, with the record lifetime defined by
      TXN-904 covering commit boundaries and writer reinstantiation; a separate reservation is
      sized as (pre-existing insertion-point depth + import nesting limit + 2) × record-page frame,
      outside the storage-epoch intent-log bound; the +2
      covers the left and right neighbours;
      pages holding frontier records join the intent log's pinned region only at background or
      storage-epoch flushes; containers opened and closed between flushes cause no pin unless
      their page still holds a frontier record; pin/unpin events are O(flushes × depth); a page
      is unpinned when it no longer holds any frontier record, to a new flushable identity with a
      forwarding link; the released
      slot and forwarding entry retire once a later flush writes the page and durably publishes
      its disk location, with no unresolved old handle; flushes never write pinned pages and
      fitting imports make zero re-reads;
      exhaustion uses ordinary page-cache reads whenever needed, with every re-read counted and
      reported as "reservation exhausted at depth N, M pages re-read", without a fixed reread
      schedule or bound and without failing the import; this decision of 2026-11-28 replaces the
      earlier R2 schedule;
    - frontier hash correction when sibling links change, including fused primitive members,
      replacing earlier contributions in parent sums and forest aggregates before publication;
    - stamping at commit boundaries inside an import;
    - work and allocation budgets with no bookkeeping term in record count: import pin slots and
      forwarding entries are bounded by O(depth); if safe retirement cannot be proven, the
      implementation PR must justify the explicit O(flushes × depth) alternative; lazy pinning
      and retirement were approved by the maintainer on 2026-11-28 ("Ok");
    - a CONV-302 write-path gate against today's default.
  - [JAPI-112](JAPI-java-api.md#japi-112--descendant-count-option-and-honest-refusal): the builder
    option, `hasDescendantCounts()`, and a refusing `getDescendantCount()`.
  - [REST-214](REST-api.md#rest-214--descendant-count-creation-parameter) and
    [REST-215](REST-api.md#rest-215--descendant-counts-in-serialized-metadata):
    `?descendantCounts=false`, and metadata that carries counts only where they exist.
  - [QRY-701](QRY-query-execution.md#qry-701--sdbdescendant-count-answers-or-refuses) and
    [QRY-702](QRY-query-execution.md#qry-702--planner-estimates-never-depend-on-the-refusing-getter):
    `sdb:SIRIXDBF0007`, and planner estimates that do not depend on the refusing getter.

  - [CONF-111](CONF-configuration.md#conf-111--supported-hash-kinds),
    [JAPI-113](JAPI-java-api.md#japi-113--hash-kind-api-domain) and
    [REST-216](REST-api.md#rest-216--supported-hash-kind-creation-parameter): remove POSTORDER
    before the format freeze. 1.0 accepts only NONE and ROLLING, default NONE. Persisted settings
    and every creation surface refuse POSTORDER and unknown kinds before side effects; REST
    returns 400 and its required OpenAPI enum is `[NONE, ROLLING]`. The enum, stable manifest
    and schema changes follow in a separate implementation PR. Decided by the maintainer on 2026-11-28.

  Decided by the maintainer on 2026-11-28, in a design interview. The setting is a new default: counts
  on, while hashes stay off. Its write-path cost is bounded by the CONV-302 gate of TXN-908.

- Add the [QRY](QRY-query-execution.md) chapter (QRY-101 to QRY-601, all proposed): a
  column-served route for `count`/`sum` over a conjunction of boolean flags and array-membership
  tests on nested member paths (`$r.user.tags[] = "admin"`). It covers the brackit shapes that are
  claimed and the ones that stay unclaimed, result and error equality with the interpreter,
  existential, NULL and type-mismatch semantics, exact integer folds, scope proofs from the path
  summary, record attribution with nested objects, page seams, page decline versus query refusal,
  thread-count independence, revision and cache correctness, and work, allocation and timed
  budgets. The chapter's [decisions](QRY-query-execution.md#decisions-maintainer-2026-11-28)
  record the maintainer's choices on representation and landing order, default activation,
  projection-index scope and acceptance gates. No product behavior changes with this entry.
- Record step 1 of [MEM](MEM-memory-pool.md) (MEM-101 to MEM-109, MEM-401, MEM-402) as
  implemented, moving those requirements from `proposed` to `partial` without changing requirement
  text: a refused reservation transfers budget from recycled frames of other classes in 2 MiB
  batches before pressure fires, returned slots are re-charged before minting, each class reserves
  the whole frame limit with version metadata materialized on mint, and the pressure listener
  receives the requesting class, the shortfall kind and its amount. Their *Verified by* entries name
  the spec-derived tests, which exist and pass; the status stays below `enforced` until CONV-104's
  trace tooling records a default-lane result. Steps 2 and 3 stay `proposed`.
- Schedule the nightly trend tier and give it a hosted-runner class
  ([CONV-303](CONV-conventions.md#conv-303--results-ledger-and-conditions-record),
  [CONV-304](CONV-conventions.md#conv-304--nightly-trend-tier)). A run row may name its `runner`
  (`dedicated` or `hosted`, provider, label, image); a hosted runner is fingerprinted by its class
  (label, architecture, CPU model, logical CPUs, memory) instead of its kernel, which the provider
  changes with every image, and a different CPU model is a different condition. The nightly tier
  judges CPU time and allocation per operation on a hosted runner and records wall-clock time as
  informational. A zero allocation level is compared one byte up. Apache Otava is allowed as an
  advisory second opinion; both answers are reported when they disagree, and an issue is opened once
  per confirmed upward change, never from a fork. Nothing public is committed, pushed, deployed or
  opened between 04:00 and 17:30 Europe/Berlin on a weekday, and the publishing code enforces it.
  The ledger of the nightly tier is the one ledger that is committed, on the `nightly-data` branch.
  Making Otava the judge is not decided here.
  Decided by the maintainer on 2026-11-26: a hosted runner is fingerprinted by its class, not by its
  kernel or image.
- Start a baseline automatically for each CPU class of the hosted pool
  ([CONV-303](CONV-conventions.md#conv-303--results-ledger-and-conditions-record),
  [CONV-304](CONV-conventions.md#conv-304--nightly-trend-tier)). A hosted run whose fingerprint
  no conditions entry holds, and whose provider, label, architecture, CPU model, logical CPU count
  and memory are all known, no longer refuses: it records a conditions id derived from the fingerprint
  and starts that class's series. Nights are compared only within a class, Apache Otava runs per
  series, and the dashboard draws each class separately. Dedicated runs and incomplete fingerprints
  still refuse. Decided by the maintainer on 2026-11-28, after the hosted pool assigned an Intel Xeon
  Platinum 8370C the day after the AMD EPYC 7763 entry was added and the night was refused.
- Record the derived half of
  [TXN-613](TXN-transactions-durability.md#txn-613--backups-include-derived-resources) as
  implemented: a backup copies each backed-up resource's hidden `$derived` resource, a restore
  verifies those stores before any visible resource and reports them, and a derived store whose
  maintenance does not quiesce is refused rather than copied mid-build. The clause's reference to
  the TXN-614 pinned start snapshot is unchanged and still unimplemented, so the status moves from
  `designed` to `partial` rather than to a conformance claim. Clarify the clause's copied-resource
  identity, frontier and isolated-verification requirements following backup/restore review.
- Record the synchronous and pipelined cleanup-failure implementation and regression evidence under
  [TXN-307](TXN-transactions-durability.md#txn-307--known-durable-commit-survives-cleanup-failure),
  moving its status to `partial` without changing requirement text. The
  [TXN-305](TXN-transactions-durability.md#txn-305--known-pre-commit-point-failure) and
  [TXN-705](TXN-transactions-durability.md#txn-705--unknown-durability-outcome-and-no-fsync-retry)
  notes distinguish the remaining pre-point reuse and uncertainty gaps.
- Add the [MEM](MEM-memory-pool.md) chapter (MEM-101 to MEM-402, all proposed): page frames give
  their budget back across size classes on demand, in 2 MiB batches, with a version bump around
  each OS release and re-charge before new frames are minted; the buffer-manager caches share one
  frame budget with priority eviction up to the shortfall, keeping the old shares only as optional
  caps; the compact-image pool is charged as a reservation of that budget in one account. The
  fixed reserves are unchanged for 1.0. Each class reserves virtual capacity for the whole frame
  budget, with lazy per-slot metadata and initialization rollback on reservation refusal; slot
  exhaustion requests relief only from the requesting class. Transfer regressions independently
  exhaust each consumer's admission ceiling, and release residency is measured before access.
  No product behavior changes with this entry.
- Add [TXN-616](TXN-transactions-durability.md#txn-616--directory-entry-durability),
  the authoritative directory-entry durability contract, including barrier placement, platform
  requirements, failure handling and lifecycle retries. Update the related marker-loss requirement
  in TXN-602 and the settings guarantees in CONF-101 and CONF-103.
- Remove `$create-new` from the store and load functions and give replacement its own
  operation. `jn:store`, `xn:store`, `jn:load` and `xn:load` take the
  [function contract’s signatures](../docs/STORE_LOAD_FUNCTIONS_SPEC.md#function-inventory)
  and only ever add a resource; a taken name stays the `SIRIXDBF0006` refusal
  of [REST-210](REST-api.md#rest-210--resource-creation-and-query-import-boundaries). New
  `jn:replace-resource`/`xn:replace-resource`, with `-from` variants for file and URI sources,
  replace one named resource with a fresh history, require CREATE, MODIFY and DELETE, and are
  refused while another session holds the target. New
  [TXN-405](TXN-transactions-durability.md#txn-405--atomic-resource-replacement) makes every
  replacement atomic — staged name, one publish step, no partial or missing resource after a
  failure or crash, cleanup of an interrupted publish at the next open, a new incarnation id
  published before the old data goes, and no cached state of the replaced incarnation served to
  the new one — which also replaces REST PUT's remove-then-create sequence. New
  [REST-217](REST-api.md#rest-217--resource-create-or-replace-preconditions) keeps PUT the
  standard create-or-replace route and adds `If-None-Match: *` for create-only and `If-Match` on
  the REST-204 token, both answered 412 without effect, with 201 for a creation and 200 for a
  replacement. [FMT-209](FMT-disk-format.md#fmt-209--conditional-write-resource-metadata) now
  names TXN-405 as the replacement that draws a fresh incarnation id. The function-level contract,
  the retired call shapes and their replacements are in
  [the store/load function specification](../docs/STORE_LOAD_FUNCTIONS_SPEC.md); the removed
  fourth argument is refused when the query is compiled wherever it is statically a boolean, and
  before any effect otherwise.

- Record the structural validator as evidence for
  [FMT-304](FMT-disk-format.md#fmt-304--hot-mutation-leaf-lifetime). Clause 3 forbids a mutation from
  reporting the index malformed because a leaf was evicted, and the validation that follows a published
  splice now has its own conformance case: `HOTStructuralValidatorLeafRetentionTest` retires every leaf
  nobody holds at the publication boundary and evicts again at every engine call, with released frames
  poisoned. No requirement text changes.

- Require allocation legs to run with escape analysis off, the Graal JIT disabled (HotSpot C2),
  a non-collecting collector and a fixed batch in
  [CONV-302](CONV-conventions.md#conv-302--timed-acceptance-verdict): their whole-byte figure
  must be identical in every process; the importer refuses other legs.
  The allocation acceptance rule is unchanged.

- Say which discriminative key bytes HOT routing can name, and require every index kind to stay
  inside them. New [FMT-305](FMT-disk-format.md#fmt-305--hot-routable-key-bound) forbids a
  persisted indirect node from naming a byte its layout cannot express: a `MULTI_MASK` node may
  name key bytes 0 to 255 only, a builder that would exceed that must narrow the node and leave
  the remaining bits to deeper levels, and reducing a byte position to the layout's width is
  forbidden because it routes on an unrelated key byte. The leading discriminative bit position
  FMT-302 and the range-scan walk-up read must survive the round trip without overflow or be
  recomputed on decode. Every index kind must state a key bound rather than inherit one by
  accident. The decided bound is 4096 stored bytes including chunk and delta suffixes; NAME
  keys past it are truncated with an unambiguous marker and read through an exact candidate
  re-check, without insert failure. Names inside the bound pay no re-check record reads. CAS and
  VALIDTIME retain their existing smaller bounds. The cross-kind conformance sweep remains planned.
- Add [FMT-306](FMT-disk-format.md#fmt-306--hot-stored-height-and-spine-continuity): a HOT
  indirect node's stored height MUST equal the structural height below it, live in the writing
  transaction, in every published revision and after cold decode; a structural change below a node
  MUST be carried back along the whole parent chain, so no reachable ancestor keeps describing the
  subtree it replaced, including when the ancestor's own height does not change, and a mutation that
  cannot complete that propagation MUST fail the transaction. Locating a key MUST NOT depend on a
  stored height, while maintenance MAY read it, so an inexact height is a malformed subtree rather
  than a cost matter, and the invariant validator MUST compare stored heights with the structure it
  walks. Height minimality stays out of scope: FMT-302 remains the only height guarantee, and a
  committed trie MAY exceed the smallest height admissible for its leaf partitioning.
  [#1457](https://github.com/sirixdb/sirix/issues/1457).

- Make the PR mutation lane's unit of work its blocking criterion. New
  [CONV-205](CONV-conventions.md#conv-205--pr-mutation-lane-mutant-scope) restricts mutant
  generation to the PR's own lines through a repository interceptor on PIT's tool classpath,
  applied before any sampling, forbids a per-class mutant limit, requires a census of what the
  restriction removed and a verdict that fails when a censused mutant is on a changed line, and
  bounds coverage collection to once per module. New
  [CONV-206](CONV-conventions.md#conv-206--scheduled-full-scope-mutation-report) moves the
  advisory report on unchanged lines to a scheduled full-scope run that never runs for a pull
  request and never decides an outcome.
  [CONV-202](CONV-conventions.md#conv-202--pr-mutation-verdict-with-dispositions) judges entries
  against the census as well as the report, retires its per-class sampling caveat, requires a
  module killed by its deadline to report every status it had already recorded, and makes a report
  with no mutant complete when the census explains it: the run generated mutants and none was on a
  changed line, which is nothing to judge rather than nothing to measure. Commands, the
  measured cost this replaces and the scheduled report are in
  [Verification](../docs/VERIFICATION.md#pr-mutation-testing).

- Amend [REST-210](REST-api.md#rest-210--resource-creation-and-query-import-boundaries) twice. A PUT
  that creates a resource requires CREATE, and one that replaces an existing resource additionally
  requires MODIFY and DELETE, checked before the resource is removed; a refusal returns 403 and
  preserves content and revisions. The query functions `jn:store`, `jn:load`, `xn:store` and
  `xn:load` instead never replace a resource: they add a free name without dropping the database or
  touching any other resource, and refuse a name that is already taken with `SIRIXDBF0006` before
  anything is written, whatever `$create-new` says. Replacing a resource from a query is reserved
  for a future atomic replace operation. Imports into existing databases retain configured bounded
  transactions and release discarded results, while singleton empty JSON stores preserve their
  empty-resource and configured-index contract.

- Store the commit timestamp as signed epoch microseconds instead of epoch milliseconds.
  VER-201 fixes the unit in the unchanged 64-bit timestamp field, requires truncation toward
  the past and explicit rejection of an out-of-range instant, and requires the public API to
  expose every stored microsecond; VER-202/203 compare point-in-time lookups at that
  resolution, VER-205 reports history timestamps in it through the renamed
  `getHistoryTimestampsMicros` accessor (the millisecond name is gone, so callers break
  loudly instead of silently reinterpreting the unit), FMT-104/106 define the directory and
  tail-log timestamp words in it, and TXN-310's one-microsecond increment becomes
  representable. NATIVE-203 compares transaction timestamps at microseconds, and REST
  timestamp selection and history responses resolve at microseconds. The field width and slot
  geometry are unchanged, so no numeric layout version changes; 1.0 has exactly one format, so
  no millisecond store is read and no conversion path exists. The unit is format-visible and
  must land before the freeze.
- Align [TXN-801–806](TXN-transactions-durability.md#txn-801--pre-commit-hooks) with the
  lifecycle implementation: revision-pinned asynchronous callbacks, bounded best-effort
  notification retention and retryable close ownership. The later bounded-queue decision
  defers replay to follow-up work.
  [CONF-201](CONF-configuration.md#conf-201--dispatcher-queue-and-close-defaults) owns current
  defaults and configuration, and JAPI-201 points to the hook contract.

- Replace the fixed timed acceptance bar (paired point estimate at most +1%, lower 95% bound at
  most 0) with [CONV-302](CONV-conventions.md#conv-302--timed-acceptance-verdict): a regression is
  a paired difference above the 4% floor and above the benchmark's own noise threshold, measured by
  randomizing the run's pairs; a benchmark too noisy to judge is reported as unstable; a run stops
  on the precision it reached (10 to 20 pairs, 3%) and never on its result. The allocation rule is
  unchanged. [CONV-303](CONV-conventions.md#conv-303--results-ledger-and-conditions-record) adds
  the results ledger, the per-run environment capture and the dated conditions record, and
  [CONV-304](CONV-conventions.md#conv-304--nightly-trend-tier) the nightly trend tier that reports
  cumulative drift above 2%. The development strategy states the reasons in
  [The benchmark protocol](../docs/DEVELOPMENT.md#the-benchmark-protocol).

- Make 1.0 the only on-disk format under
  [FMT-401](FMT-disk-format.md#fmt-401--10-format-baseline), with strict identity checks under
  FMT-102/CONF-102 and history-preserving export/import under
  [FMT-402](FMT-disk-format.md#fmt-402--history-preserving-export-and-import).
  FMT-401 remains partial: beaconless framed-prefix and bounded historical-root checks
  do not replace the complete envelope scan deferred to `sirix-repair-format-gate`. Explicit
  truncate checks the target and its bounded root window before publishing beacons; absent revisions headers remain
  recoverable with validated data identity and tail-log evidence.

- Align [CONV-103](CONV-conventions.md#conv-103--specification-before-implementation) with the
  [development strategy's test derivation policy](../docs/DEVELOPMENT.md#2-tests-are-derived-from-the-requirements-not-from-the-code).

- Allow one narrow exception to [CONV-201](CONV-conventions.md#conv-201--mutation-disposition-record)'s
  cost rule: a mutant that produces the same result and differs only at a single boundary input, by
  at most one extra constant-time step, may be recorded as equivalent with that reason. Every other
  cost-only mutant still needs an allocation, work-budget or latency kill, `killed-out-of-lane`
  counterfactual evidence, or removal of the code. The development strategy states the same
  exception in [Development](../docs/DEVELOPMENT.md#4-mutation-testing-as-a-complement).

- Add [TXN-615](TXN-transactions-durability.md#txn-615--in-memory-state-lives-with-the-open-database)
  for IN_MEMORY lifetime, cleanup, reserved retirement names and backup exclusions; FMT-101
  references it. Implementation status and remaining token work are recorded there.
  [JAPI-104](JAPI-java-api.md#japi-104--transaction-threading-boundary) clarifies shared handles
  and sessions with independent transactions.

- Add reviewed mutation dispositions, test associations and local refactoring helpers for the
  PR mutation lane in [CONV-201 to CONV-204](CONV-conventions.md#conv-201--mutation-disposition-record).
  [CONV-103](CONV-conventions.md#conv-103--specification-before-implementation) defines the revised
  survivor-resolution policy. Commands and review workflow are in
  [Verification](../docs/VERIFICATION.md#pr-mutation-testing).

- Replace the retired node-hash REST precondition with an opaque conditional-write token.
  The ETag is `<incarnation-hex>.<revision>` for the revision a response serves in every hash mode;
  the id is a 16-digit lowercase hexadecimal, cryptographically secure random 64-bit value,
  regenerated at creation, truncate, whole-resource replacement and backup restore. No global
  allocator is needed; reproduction of a particular old token has probability 2^-64. Conditional
  writes check the target on demand without ancestor propagation. Node hashes are not used:
  the rolling hash is order-insensitive, so reorders and same-depth moves can leave it unchanged.
  Add TXN-311 subtree, insertion-point and resource predicates under the single writer;
  child-position anchors skip the sibling-parent test, and only empty containers use a parent
  stamp. VER-206 stamps value, name, structural-link and XML attribute/namespace membership
  changes, excluding derived hash/count bookkeeping. Membership changes stamp the owning
  element; XML subtree checks include attribute and namespace records of every included element.
  FMT-209 stores the incarnation id in CONF-102 settings and the last-revert revision
  in a revision-root extension with a readOnlyCompat bit. Add CONF-109 `requirePreconditions`
  answering 428, JAPI-111 one stable conditional check, and REST-204/205/211/212 for If-Match,
  ETag, 412/428 responses and root/query scope. Conditional queries refuse cross-resource
  mutation; strict policy is enforced at the shared mutation boundary through every route.
  Successful mutation ETags require exactly one surviving resource head; resource/database
  deletion and multi-resource operations carry none. Record superseded REST-204/205 wording in RETIRED.
  Native/SDK conditional-write entry points are planned open capabilities, not required for 1.0;
  REST reuses the shared Java core check. Nothing here is implemented: every requirement
  states its gap.

- Add the [FMT-304 leaf-lifetime contract](FMT-disk-format.md#fmt-304--hot-mutation-leaf-lifetime)
  for HOT mutations. That requirement owns the normative clauses, interim retirement failure,
  evidence and remaining deferred-reclamation gap; the consolidation method contract owns its
  caller's retention duty.

- Resolve imported timestamp ordering: preserve increasing source timestamps, adjust
  ties/regressions to the preceding effective timestamp plus 1 microsecond, and keep
  each adjusted original timestamp as queryable metadata. Preserve revision order;
  time lookup uses only the effective timestamps. No migration tie-policy question remains.

- Apply the final review decisions: known durable cleanup failures return success;
  unknown durability stops writes and throws CommitOutcomeUnknownException without
  fsync retry.
  The format baseline and export/import policy follow
  [FMT-401–402](FMT-disk-format.md#fmt-401--10-format-baseline).
  Truncate fails fast for affected open readers. Backups
  pin startup resource/revision membership; dropping a pinned resource fails fast.

- Classify Java declarations into the decided small stable core, labelled expert tier
  and internal tier. Include query/diff entry points and member-level exclusions.
  Require a default CI signature-compatibility gate from 1.0; no JPMS export lockdown.

- Resolve FMT-302: logical HOT height counts indirect levels and MUST satisfy
  `h <= D <= 8 * L` for distinct discriminative positions D and longest encoded
  key length L. Require validator enforcement; typical measured heights remain
  informative. Record current fixed-depth and undefined-bit validation gaps.

- Resolve timestamp ties and backwards clocks: TXN-310 and VER-201–204 require
  `max(wall clock, previous commit timestamp + 1 microsecond)`, precision-preserving
  persistence and unique timestamp lookup. Record current millisecond-storage gaps
  and the remaining wire-encoding, legacy-store and custom-input integration details.

- Add the P0 CONV, FMT, TXN, VER core, persisted CONF, JAPI/manifest and REST draft
  chapters against baseline `13f65148b117b9c8e1858a7f1510d2f65501bad9`. Preserve TXN
  sample IDs and record implementation gaps separately from decisions. Include the
  decided asynchronous hook dispatcher, bounded close, three-way commit outcome contract,
  no IN_MEMORY marker, current-head revert append, illegal one-child HOT nodes,
  HOT discriminative-bit height bound, unchanged three opt-in/layout choices,
  official work budgets, JSON type-change replacement identity and copied derived backups.
  Trace tooling, runtime fixes, annotations and CI changes are planned follow-up work.

- Adopt the 24 NATIVE requirements for stable native ABI 1.0, with JSON and XML
  parity and C/C++/Rust/Python embedding required together. Add the complete
  declaration header, numeric/layout/symbol manifests and executable header
  consumer checks. Runtime conformance remains pending implementation.
  [I1](https://github.com/sirixdb/sirix/issues/1436),
  [epic](https://github.com/sirixdb/sirix/issues/1435),
  [XML parity](https://github.com/sirixdb/sirix/issues/1447).
