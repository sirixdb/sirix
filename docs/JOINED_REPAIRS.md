# The repairs for 1.0 joined

Eight finished branches on the [storage base](STORAGE_BASE.md) at `0e82d80411` are one line of commits now. This page says how they were joined,
which way stayed where two of them solved one problem, what was found while they met, what the result costs, and which commits belong to which
older pull request. The repairs themselves change nothing on disk, but for three decided ones; the joined page format (#1740) is in as well, and
[one list](#what-changes-a-stored-byte-against-main) names everything that changes a stored byte against `main`. Everything is counted; no time was measured.

## Branches

Each is one merge commit, in this order.

| Merge | Branch and head | Content |
|---|---|---|
| `baab23e8e` | `claude/sirixdb-reader-page-safety-6mwuwa`, `2b091d7174` | Five faults of page release and of readers beside a closing session |
| `7c5722be3` | `claude/sirixdb-storage-faults-257151`, `ee87b99980` | Wrong answers after a name took the key of another, from an unreadable page, and of vector searches (#1711, #1726, #1728) |
| `c5832920a` | `claude/sirixdb-1-0-release-f23mw8`, `414df4a317` | Backup, truncation under readers, path summary route, API manifest, export and import (#1675, #1677, #1687, #1710, #1725) |
| `d81e6c94e` | `claude/sirixdb-writer-faults-xetkco`, `579f1228a3` | Commit, locks and truncation (#1701, #1724, #1677) |
| `a363c7f4a` | `claude/sirixdb-1-0-faults-ssyveq`, `57fc607921` | Queries, indexes and the memory of an import and of a removal |

Two of the branches went on after their merge. These heads are in:

| Merge | Branch and head | What it adds |
|---|---|---|
| `8e5e40259` | `claude/sirixdb-writer-faults-xetkco`, `7f1250f090` | Two test classes |
| `199cb42a0` | the same, `d4b62079cb` | Tests, dispositions and counts of its last round |
| `d0f412256` | `claude/sirixdb-1-0-faults-ssyveq`, `ccba3360e4` | `where` in the vectorized route (QRY-208), creation of an index in bounded memory (TXN-711), page lists of one revision (QRY-209) |
| `9af2ea07e` | `claude/sirixdb-writer-faults-xetkco`, `7079cc8cf7` | A bulk load in bounded memory in every mode (TXN-309), a bulk sort and a flush that do not depend on a lost thread (TXN-707, TXN-708) |
| `211088b71` | `claude/sirixdb-1-0-faults-ssyveq`, `4da52b2b03` | Tests of QRY-208 and TXN-711, and a walk for new indexes that asks for a flush only where a builder writes |
| `246c09f3c` | `claude/sirixdb-writer-faults-xetkco`, `a2e150dbb3` | A flush that waits for its turn is left to the pool (TXN-708) |
| `ab29bcc3e` | `claude/sirixdb-1-0-faults-ssyveq`, `60f11a7799` | An equality over array elements asks for the minimum document size (QRY-940) |
| `ad8a9d050` | `claude/sirixdb-writer-faults-xetkco`, `d5add40da` | No file: that branch took over the rule of this one for a waiting flush (TXN-708) |
| `6b0995c1e` | `claude/sirixdb-1-0-faults-ssyveq`, `6e4e0d771c` | Metadata of a store that another process truncated, members repeated in one object, and a comparison of warm caches with a fresh process ([what a process remembers](TRUNCATION_CACHES.md)) |
| `8bb81037a` | `claude/sirixdb-writer-flush-threads-lu6qud`, `e3c9e5e27c`; it contains the writer branch | A writer that finds no place for its flush writes it itself (TXN-708, clause 4) |
| `da8ebbc89` | `claude/sirixdb-1-0-faults-ssyveq`, `fc570cad79` | A truncation forgets the revision list of its own resource only; a lookup sorts parents only if they do not ascend |
| `0a05230bf` | `claude/sirixdb-rest-rollback-zl4b3p`, `7597f4e7a3` | An update never drops a revision that it has not seen: it is refused, and the server tries it again (QRY-814, REST-231). An updating query is evaluated once (QRY-813). The automatic commit saves every resource that a query changed (QRY-812). A failed request saves nothing that it has not committed (REST-230), and says so when it has committed something (REST-232) |
| `b3bbee1cb` | `claude/sirixdb-1-0-faults-ssyveq`, `651d7c183e` (the message of the merge has a wrong last digit) | A failed parallel import and a repeated commit return their page frames (TXN-709, TXN-305) |
| the merge behind it | the same branch, `5d9ef52337` | Thirteen test classes give back the pages that they make |

After the first join was accepted:

| Merge | Branch and head | What it adds |
|---|---|---|
| `51b992dd2` | #1740, `9a5a1a7d03` | The joined page format. It is not in `main` yet |
| `4aabae713` | `claude/sirixdb-rest-rollback-zl4b3p`, `8f472a48de` | A store or load that fails leaves nothing behind (TXN-407); the writers of several resources are taken in one order (QRY-815); a failed automatic commit leaves no writer (QRY-816) |
| `1ad85a60b` | `claude/sirixdb-1-0-faults-ssyveq`, `a7d0957ff6` | The flag of a repeated member name (FMT-506, TXN-915), which lets the vectorized routes answer from the first member or step aside |
| `6ea91ce19` | `claude/sirixdb-rest-rollback-zl4b3p`, `12246fbebe` | Two tests |
| `1b350f548` | `claude/sirixdb-1-0-faults-ssyveq`, `c8a29d7f26` | A shorter look at the members of an object, a slot copied into a page without two volatile writes, and tests |
| `430776691` | `main`, `622ca44054` | The rows of a projection index and queries that leave a live writer to the document (#1746). It changes no stored byte's form; a projection over an array has one row for each element |
| `47d04ed78` | `claude/sirixdb-1-0-faults-ssyveq`, `e5d0b4195d` | A single value is a JSON document on every import route (TXN-922) |
| `f67ba023f` | `claude/sirixdb-rest-rollback-zl4b3p`, `741059e632` | One sentence of TXN-407, about a replacement with a large document |
| `95059d14c` | the same branch, `e9aa5f6978` | The test that counts the record pages an import writes (TXN-701), and the memory of a replacement as a known limit |
| `5be5e492f` | `claude/sirixdb-1-0-faults-ssyveq`, `c6a9a75638` | Tests and budgets of the flag of a repeated name in full pages, in copied histories and out of reach |
| `bb935679e` | `claude/sirixdb-rest-rollback-zl4b3p`, `c105e61d04` | No file: its three tests are here in the form that TXN-314 asks for |
| `6a5f43a07` | `claude/sirixdb-1-0-faults-ssyveq`, `5d01b968fa` | More tests of the flag of a repeated name |
| `441ca5bba` | `claude/crc32c-native-image-perf-exdtfh`, `d08fc1ea6e`, as signed-off copies of its 20 commits | CRC32C on the processor's instruction in the native programs, which need CLMUL now (decided by the project owner); memory layouts as constants of the image |
| `8eb2ed646` | `claude/sirixdb-1-0-faults-ssyveq`, `e185211c74` | No file: it takes the numbers TXN-915 and FMT-506, which are in use here |
| `63ca8386c`, `b0775ec52` | `claude/sirixdb-rest-rollback-zl4b3p`, `853dc5fbc3`, and `claude/sirixdb-1-0-faults-ssyveq`, `06d421f523` | No file |
| `12a1beebe` | #1740, `ffafe62c60` | An insert into a HOT index is refused if a node misleads the first key of its first child or the last key of its last one (FMT-311), with the tests of each check |

The second round of repairs, on `38159d7d4`:

| Merge | Branch and head | What it adds |
|---|---|---|
| `77e552e36` | `claude/xml-projection-format-and-repairs`, `181ddb4557` | What the flags, keys and labels of a projection over XML mean (FMT-312), which rows and cells it has (TXN-916), and six repairs of its maintenance |
| `65d6eac1e` | `claude/sirixdb-1-0-faults-ssyveq`, `53658de048` | The record path of a JSON projection ends in an array or is refused (TXN-914), three faults of allowed paths, and a test that no longer ends its process |
| `cd7cf0b4e` | the same branch, `755f6f3c4e`, picked alone | A mutation entry for a method that is gone is deleted |
| `d134f43ce` | `claude/sirix-format-validation-jk2htk`, `7156f95a97`, as signed-off copies | The repairs of the [search for lost data](../LOSS-SEARCH.md) that its list marks as done: cases 3, 8, 10, 12, 13, 14 and 15. Cases 1, 2, 4, 5, 6, 7, 9 and 11 were repaired here before |

| `395313094` | `claude/sirixdb-rest-rollback-zl4b3p`, `73c86afcd8` | No product code: its rule for pages that an import still changes is TXN-314 here ([where they met](#where-two-branches-met)). One test, `WriterRecordPageCacheTest.aHeldPageThatIsOnlyReadIsWrittenByTheNextFlush` |
| `0ea3f7f07`, `db9a3ba98` | `claude/sirixdb-integrate-repairs-7bxmsm`, `7e66a36be1`, picked alone | The trace of the pipeline lets a writer learn of a failed hardening before its next commit; the second commit binds the event of the publication to the published head |
| `df9e9f2ae` | `claude/sirix-format-validation-jk2htk`, `95c9a62027`, picked alone | Case 16 of the search: a background commit that has just finished is not taken for one whose thread has died (TXN-707 clause 3) |
| `436e69dc2` | written here | TXN-914: an edit may replace or remove a side page that the batch of its own build still owns. Five tests that asked for the earlier refusal are written again from the requirement, and a power-loss test is new |
| `66589e7b6`, `535bfc704` | `claude/sirix-format-validation-jk2htk`, `a8739d07d1` and the parts of `226897c54c` about cases 15 and 17 | Case 17: samples for a symbol table no longer change the page, so a flushed bulk load with FSST text keeps its long values |
| `dc6e9a672` | found by the test suites here | `jn:load` with three arguments is Sirix's function also in a program that used Brackit alone before its first Sirix query (QRY-817) |
| `819e50698` | `claude/sirix-format-validation-jk2htk`, `0fd5d29b22` | Case 18: a background commit that goes on in the moment in which a waiting call gives it up is not given up (TXN-707). The model of the pipeline has finer steps |
| `1fb981c79` | the same branch, `19af04758a` | Case 19: an XML projection index follows everything directly inside a field. Case 20: a move waits for the commit before, if a sorted view needs it (TXN-914, TXN-703) |
| `7d2490ec3` and the commit behind it | the same branch, `b09411b551` | Case 21, an XML rename under a projection index: the tests. The repair was here already (`6dbdbc2d8`) |
| `3f82d64d0` and, its counts and a test, `4004c9231` | the same branch, `698ed6821`, `dc5c419af` | Cases 22 and 23: the cursor of a writer never reads memory that its page has given back or that the flush writes over (TXN-924) |
| `7288c4e21`, `0cf2a9c3e` | the same branch, `00cbb028d`, `46467fe5a` | Cases 24 and 26: in a resource without a path summary the scan answers a path through an array, also beside a name index (QRY-940) |
| `eba9f3629`, `70b6204d7` | the same branch, `eadbf3bb8`, `f4154b85c` | Case 25: an index that cannot be created leaves no definition in the catalogue (TXN-912) |
| `49254514a`, `16ea081e1` | `main` at `c4f6733d7` (#1740) | The 1.0 format. The first merge brings its last head `25f4ecdbf` with its history and changes one product file, `AbstractHOTIndexWriter`: the text of a refusal starts in a buffer of a fixed size. The second records the squash, whose tree is the same |

Of the branch of the search these stay out, because they are no repair: the search programs in the two packages `losssearch` with `recorder.c`, and the numbers of its second search
(`a488a957f8`, the rest of `226897c54c`, `c79cc3b1bb`). All 26 cases of its list are repaired here; the search goes on there. Its repair of `BulkLoadCrashTest` was here already. Of the branch for overtaken changes its own form of the rule for an import
(TXN-701 there, with `TransactionIntentLogOpenPageTest` and its write-up) stays out. The empty "turn ended" commits are not in the history.

Numbers used twice are free ones now, on the later side: TXN-406 is TXN-407, QRY-814 is QRY-816 and QRY-811 is QRY-814 in the first branch, REST-228 and REST-229 are REST-231 and REST-232; FMT-504 of the second branch is FMT-506. TXN-914 of
that branch is TXN-915 since `main` at `622ca44054` uses the number for the rows of a projection index (#1746).

One more is `claude/sirixdb-xml-dtd-import-buxeg6`: XML content, one reading of document types on every way of an import, the difference import, and import and replacement as one
change (#1679). The merge `188d9f188` takes it up to `e3eabfc9f`. Its later commits came one by one, because two of them change stored bytes:

| Here | There | Content |
|---|---|---|
| `5fda65dbb`, `f0293f72e`, `e67bbf610` | `92ef143df`, `7acc05bf2`, `735b13572` | An import checks the names of an element when the element is complete (JAPI-310) |
| `157d913bf` | `f051a478b` | Where the cursor stands after a rollback (TXN-401), without the rollback inside `truncateTo` |
| `cc67d30c5` | `84d91829d` | The shell reads a JSON document given with `-f` (QRY-807) |
| `1c7558763` | `4ac57c7d8` | Creation of an index with one argument (QRY-808) |
| `07f671be9` | `7cfea91f3` | A step that leads nowhere (QRY-809) |
| `3b81e1126`, `f8bf1377d` | the same, `7ccf84a1f` | Tests of these |
| `cf018628b` | `2eb10c450` | An XML update over REST without `nodeId` acts on the root element |
| `79a2758cf`, `2698d93ce`, `35f4b4bb1`, `2f48ba183` | `4049a1b9e`, `0f54242a0`, `ffa40517d` | A load that fails after it changed the document leaves the writer rollback-only (TXN-315) |
| `d1a81a413` | `27fad2196` | A moved text is in the indexes at its new place only (JAPI-316) |
| `b8d4e11e0`, `8bba77998` | `95731eedd`, `fc9db917c` | Path statistics follow moves and renames (JAPI-321) |
| `54b83d357`, `145760d8e` | `3ff40f0f0`, `82ec94865` | Tests of replacements, moves and truncations in random histories |
| `b9cfabfa3` | the test of `6d2b19647` | A path summary of a revision number that was given again; the repair was here already, see below |
| `d95551b47` | `fc8145ac5` | `following` and `preceding` from an attribute (QRY-810) |
| `1c4a1f614` | `147a1f050` | A JSON document node is printed as its value (QRY-811) |
| `6f3d8ea14`, `d9a923cb9`, `408ecef4a` | `ebb840a31`, `d94bfc629`, `a5fdfcbe6` | Less code and more tests for it |
| `5c4816dec`, `cebc92d1b` | `f4b944e89`, `bed81d334` | An insert position that an update over REST cannot have is answered 400 (REST-229) |

With them the branch is in up to its end, `5e0e2af072`, but for the [two changes of stored bytes](#two-changes-of-stored-bytes), and #1679 is covered.

`main` at `aa29328a93` is merged behind them. It had taken the first part of the XML branch as one squashed commit (#1744), and the rights of a query at the place where the engine writes
(#1749). The merge was made against the original commits of #1744, whose last tree is that of the squash, so that only what one side changed afterwards met: 13 files instead of 71.

## Where two branches met

| Place | What stays | What went, and why |
|---|---|---|
| Kept entries of removed names in a copied history (FMT-503) | #1725: the entries of every revision come from the source and are checked | #1711 added the entries in front of each name it bound. Both give the same entries, but an import from a file has no open source to ask. The property test of #1711 stays and holds the copy |
| Truncation while a reader holds a removed revision (#1677, TXN-404) | The fence, which both sides had; the list of steps, the three outcomes and the cache identity of the writer branch | One step after the other, where a failure skipped the rest |
| Backup (#1675, #1701) | A backup of pinned revisions. The refusal of a truncation names a running backup | `copyResource` and `admitWriter`, which held the writer still |
| Lock of a bulk load (TXN-506, TXN-309) | `runBulkLoad` holds it for the whole load | The change that the first branch put around the two loaders: the same lock a second time |
| Load of a revision root | The reader of the writer branch, through the cache; it names an unreadable page as #1726 asks | The older load |
| Failure handler of the REST server (REST-209) | A pruned revision answers 410 and an unreadable page 500 | Nothing; each branch knew one of them |
| Pages that a scan leaves out (QRY-209, TXN-404) | The lists of several revisions, bounded in number, of the query branch; as key the incarnation of the resource, of #1677 | The commit time as key: a caller can choose it. A resource made again with the same time answered 33 instead of 785 (`VectorizedAnswersAfterTruncateTest`). The one list for each field of #1677: queries of two revisions in turn scanned all pages each time |
| Creation of a resource whose files cannot be forced, wait for a commit in progress | The tests of the writer branch | The repairs made here in the meantime |
| Flush that its writer waits for (TXN-708 clauses 4 and 5), repaired on both sides at once | The rule of the writer branch: a flush is taken over if no thread is going to write it at two looks, 50 milliseconds apart. Added here: each step of the pool starts the stall time of a flush in its queue again, and behind threads that stand still the writer writes it | The repair made here, which looked once and could take a flush from a thread that was only slow to begin. On the writer branch a flush failed if its turn took longer than the stall time, or if the threads in front stood still; its pages were whole |
| Author and message of a commit (VER-209, FMT-703) | A rollback clears them, as the writer branch has it, unless the credentials were taken over from the source of a copied history, as the release branch has it | Nothing; the XML branch touched the same lines |
| Load of an XML document (TXN-506, TXN-309) | One change under one lock for the whole load | The locks of the single insertions in it |
| Changes over REST (REST-228, TXN-307) | The turns of the writers, and the one owner that closes a committed writer | The close in each route |
| An update of an unreadable resource with a body that is refused | 500 for the page before 400 for the body: the damage is the news | The other order |
| Cases of the fault sweep with a derived resource | The pause of the maintenance before the store opens, of the XML branch | The wait for the maintenance added here: the worker could still begin in between |
| Readers that a session or a query chain keeps (TXN-404) | The refusal while one of a removed revision is open. So a reader that is kept needs only thread and revision as key | The identity of the history as a third part of the key. With it a kept reader of a revision that stays was opened again after every truncation (`SharedReadersAfterTruncationTest`) |
| Cursor after `truncateTo` (TXN-401, TXN-404) | The transaction refuses every change until its rollback; that one puts the cursor in place | The rollback inside `truncateTo`; see [choices](#choices-a-maintainer-may-decide-otherwise) |
| `sdb:path` (QRY-931, QRY-809) | For JSON the walk of the query branch, for XML the check for the document node | The older walk for JSON, which gave wrong positions |
| Replacement of a resource (TXN-613, REST-226) | The question for the rights of a replacement, of `main`, then the refusal while a backup holds the resource | The question for a plain write in front of the backup |
| `bit:parse` of a document with a document type declaration in a REST query (REST-226, JAPI-320) | The refusal of `main`. The reader of the XML branch opens nothing that a declaration names, so it is a second guard now | The test that a call without a policy reads the file: JAPI-320 refuses it by name |
| Counts of descendants after an insertion to the left (TXN-901) | The count of `main`, from the left neighbour or the parent | The walk to the left from the anchor |
| Flush of a writer that gets no place in the queue (TXN-708 clause 4), repaired on both sides at once | The writer writes its flush itself; both sides had the same rule | Nothing |
| Path summaries after `truncateTo` (TXN-404) | The mechanism of the query branch: a truncation drops the summaries of the resource, and one that a reader loads late is stored under the ended cache identity. The tests of both sides pass on it | The XML branch emptied the cache only, so a late reader could put an old summary back |
| A load that fails (TXN-315) inside one change (TXN-506) | The mark is set before the change ends, so no timer commits in between. Over REST the answer is sent after it | The mark behind the change. The loaders of the other branches need none: a bulk load (TXN-309) marks the writer itself, a replay of a history rolls back, and an import of an export is aborted |
| Walks through the history of a node (VER-208, QRY-814) | The axes here, which continue behind a revert. Each reader that they open is marked with what the walk asked for, as the branch for overtaken changes needs it | The axes of that branch: the older walk |
| Threads of a query over REST (REST-228, REST-231) | The threads for queries of this line; the repeated attempts run there, too | `executeBlocking` of the other side, where a waiting writer could take the threads of the readers |
| Whether an index function uses the writer that is open (QRY-814) | `WriterAdmission`, the one way to take a writer for every function | `IndexDdl`, which asked the same for index functions only |
| What an evaluation remembers of a resource (QRY-814) | The incarnation of the resource as its key | The identity of the session: reading it fails once the session is closed, so a compiled query that answers again after that failed (`TruncatedHistoryQueryConformanceTest`) |
| A reader that only names its revision (QRY-930, QRY-814) | `getTrxUnpositioned`, of the query branch, in the places that the other branch added, too | A move of the cursor for each of them |
| A load that fails (TXN-315) while another writer commits (QRY-814, REST-231) | Both rules. The failure is the answer; nothing is saved, the change of the other writer stays and the writer is free (`FailedLoadDuringOverlapTest`, `HeldWriterUpdateTest`) | Nothing |
| Windows of `TruncatedHistoryReadPropertyTest` | 1, 3 and 8 for all versioning types | The writer branch had left out 1 for two types |
| Identity of a resource (`ResourceId`, QRY-815) | Database number, resource number, then the incarnation: the first two are the order in which writers are taken, the third tells a restored backup from its original | The incarnation alone, which has another order, and the two numbers alone, which a backup shares with its original |
| A resource that needs recovery while a store still makes it (TXN-705, TXN-407) | The refusal says where the resource is | Its internal name, which the caller never gave |
| Export and the flag of a repeated name (FMT-701, FMT-506) | A `path` line has `nameRepeated` where the class has the flag | A copy without the flag: the vectorized routes would have read one member of two, without an error. Nothing in the content of a revision says that a removed member once repeated a name |
| Pages that an import wrote before it was done with them, repaired on both sides (TXN-314, TXN-701) | TXN-314 of the page format: up to 16 pages are held, a page that rests is written, and a held page does not count for the next flush. The test of the other side passes on it: at most 8 record pages more than the content makes, for 10,000 and 40,000 objects | The rule of the branch for overtaken changes: half of the log for open pages, which count there. Its reuse of the two arrays of an epoch went with it; the states of the entries (TXN-314) would have to follow the change of arrays |
| Memory layouts that a native image does not see as constants (1538acc89 and 54621d8f2 of the native branch) | Their rule for all classes: an access names the layout of `LE`. `HOTLeafBody` and `TemporalAggregatePacking` of the joined format derived layouts of their own, and follow it now. The checks of the joined leaves and pages are as before | `HOTPostingFrame`, which the joined format does not have |
| What a query asks before its first answer (TXN-914, TXN-915, QRY-940) | The one read of `main` for the scopes of all fields and the kind of the root. It reads the repeated names, too, and takes the key of a field from the name dictionary | The older scopes of this line, and a second read for the repeated names. The key from the hash, as `main` has it: of two names with one hash the later one has another key (FMT-503), and a count over it was wrong |
| A projection over a path that selects nothing (TXN-914, TXN-916) | An empty projection. The XML side starts empty, and a JSON path always ends in an array, which starts empty as well | The error for it, and the parameter that switched it off: no path reached them any more |
| A text for a record before the open one, in an armed load of XML (TXN-916 clause 6) | The load and the commit succeed, and the index is right or unavailable | The refusal. The branch of the record path had a test that asked for it; the same history is a test of the rule now (`ProjectionIndexXmlLoadTest`) |
| The mode of a listener over records that are no array elements | One flag, whether the resource is XML | `bulkSkipsNamedKinds` and `arrayElementRoot`, which are always true for JSON since TXN-914 refuses other paths |

**Renumbered.** TXN-911 had clauses 5 and 6 more than once. Clause 5 is about indexes after a rename, clause 6 about the names a path node needs
(#1711), clauses 7 and 8 about the loads of a path summary (#1687). REST-226 was used three
times: on `main` it is the rights of a query and stays so. The content of an XML document over REST is REST-227, as on `main`, the turns of the writers are REST-228, and the insert positions of an update REST-229.
Of the branch for overtaken changes QRY-811 is QRY-814 here, REST-228 is REST-231 and REST-229 is REST-232; its QRY-812, QRY-813 and REST-230 keep their numbers.

**The rule for an overtaken change on the other routes.** Inserts, updates, moves, reverts and deletions over REST, imports of a new version, the shell and the MCP tools take the writer first and read
through it, so nothing can change in between. Queries, index functions, `sdb:commit` and the methods of an XML item go through `WriterAdmission`, which has the rule. `OverlappingUpdateProperty` checks
JSON and XML with queries, updates, moves, index creation, reverts and imports at once. An import makes the newest revision equal to its document: a change that another writer saved
just before is gone from the newest revision, by JAPI-118, and stays in the history.

## Found while they met

- **A timed commit after a truncation made the resource unreadable** (TXN-404, [write-up](postmortems/2026-12-timed-commit-after-truncate.md)).
  No branch had it in its tests; the test of the locks below showed it. Repaired in a commit of its own.
- **A close could fail with "unreadable page" when the owner moved its cursor beside it** (TXN-506 clause 8,
  [write-up](postmortems/2026-12-close-moves-the-cursor.md)). No page was damaged. `SessionCloseDuringLongChangeTest` failed with it in 11 of 75 runs on the
  merges 2 to 4. Repaired in a commit of its own.
- **An import refused a name whose key a revert had given to another one** (FMT-503). Only the join had this: the check of #1711 stood in front of the case
  that #1725 allows. The check is one again.
- **A damaged path summary had two messages.** A path node that does not exist is "the path summary is damaged", one on an unreadable page "cannot be
  read", as #1726 has it.
- **A writer with a short commit timer could not always be opened** (TXN-105 clause 6, [write-up](postmortems/2026-12-timer-before-the-writer-is-open.md)). The timer started
  inside the constructor. The storage base has the same code; the test of the locks met it.
- **Each commit took 488 bytes more than on the base.** See [allocation](#allocation).
- **Two tests depended on which thread was first.** The cases of `FailedWriteConformanceTest` with a derived resource counted a commit more or less, as its worker or the pause
  of the test came first; with that order forced the base fails too. Its cases of a creation did not know the refusal of TXN-705 clause 5; the head of the writer branch
  failed the same two.
- **`check-models.sh` did not read one message of TLC.** Three models that end in the expected violation were reported as unexpected.
- **Two tests asked for what the other side had changed.** `ReaderOpenWorkBudgetTest` expects the failure of a page as the cause of the named failure
  (FMT-248).
- **A compiled query failed after its session had closed** (QRY-208). It may outlive the session it first ran on, as #1677 has it; the new question for arrays asked that session.
  The executor takes the answer when it is made. `TruncatedHistoryQueryConformanceTest#aCompiledQueryOverAProjectionCanBeRepeated` failed.
- **The indexes of a bulk load stayed in memory in one mode** (TXN-309, TXN-711). The writer branch lets a load write in steps with `KEEP_OPEN_ASYNC_COMMIT` too; the query
  branch builds the indexes of a load in bounded memory, but asked by a rule that this mode never fulfils. Of 237 index leaves all stayed, where 80 are allowed.
  `IndexCreationMemoryBoundTest#theIndexesOfABulkLoadHoldABoundedNumberOfLeaves` failed for this mode only. The rule of a load step counts there now.
- **A writer could write beside the full pool of writing threads** (TXN-708 clause 5, [write-up](postmortems/flush-writer-lost-before-its-start.md)). The repair for a lost thread took every flush that had not
  begun after 50 milliseconds, also one behind the flush of another writer. The [append saturation](../bundles/sirix-query/bench/clickbench/README.md) of the base allows no append on the thread of a caller;
  `PinnedTrieProjectionSpillColdReopenTest#fourResourcesSaturateAppendAdmissionAndColdReopen` failed.
- **A flush failed while it waited for its turn** (TXN-708 clause 5). The stall time ran in the queue, too. `FlushWriterThreadLossTest#aFlushBehindAThreadThatAdvancesOutlastsTheStallTime` and
  `#aFlushBehindThreadsThatStandStillIsWrittenByTheWriter` failed with "made no progress".
- **An import refused `xmlns=""`** (JAPI-310, [write-up](postmortems/import-refused-for-new-namespace.md)). An element without a namespace has none stored, the declaration says the empty one, and the check at the end
  of an element took the two for different. Importing `<l id="1"><p xmlns="">a</p></l>` over `<l id="1"/>` failed. `XmlContentPropertyTest` found it; four cases of `XmlStartTagNamesTest` and `ImportConformanceTest` failed before the repair.
- **The lists of tests had come apart.** A merge by lines had mixed eleven entries of the mutation associations, and one wrong entry voids the whole file. Seven work
  budgets of three branches were missing from the inventory, and the change scope of the CI did not know the module of the API manifest. The branches, too, lacked the budgets; the tests of the
  scripts find all of it now.
- **Two tests broke the rules that another branch had made stricter.** `BulkLoadCrashTest` reads from an endless `Reader` that returned 0 when it was asked for one character, which a `Reader` must not do. The
  check for a byte order mark asks for exactly one, and nine loads ended with "unexpected character". `RestPathSummaryHistoryProperty` wrote a line break into a name of a JSON text without escaping it, and every
  import refuses that now (TXN-922). Both tests are corrected; the product was right.

## The locks

The first branch gave a transaction one lock, taken at the start of a change; the fourth has locks of its own. A close, a commit and a truncation take
them in one order: the lock of the transaction, the slot of the commit in the background, the history lock of the derived indexes, the commit lock.
The background part of a commit takes only what it can always get, so whoever waits for it ends. TXN-506 clause 7 states this.

- `CloseTruncateCommitInterlockTest` stops the background part at each of its steps and lets a close and a truncation meet it in both orders, for
  JSON and XML; it does the same with a background part that stands still; and it closes at a random moment while a writer commits in the background, or its timer
  commits, and truncates.
- The model [GateOrder](model-checking/reader-page-safety/README.md) finds no deadlock in 9,436 states, and each call ends in 5,912. Taken out one at a time, each of three
  rules gives a counterexample.

## Counts

Against `0e82d80411`, with [count.sh](model-checking/cost/README.md). The store holds an array of 4,000 objects with two members each, sliding snapshot, a path summary and the default hashes.

### Allocation

Bytes of the calling thread for one operation, the least of several, through `FILE_CHANNEL`, with the simple compiler alone; two processes each.

| Operation | Base | Joined |
|---|---:|---:|
| 1,000 ordinary inserts | 95,440 | 95,440 |
| Commit of 1 record | 387,176 to 387,184 | 386,720 to 386,808 |
| Commit of 200 records | 1,288,592 to 1,288,824 | 1,288,680 |
| Commit of 20,000 records | 98,354,656 to 98,358,888 | 98,350,920 to 98,352,328 |
| Commit of 1,000 records with flushes in the background | 5,079,296 to 5,079,616 | 5,078,792 to 5,078,824 |
| The same five times | 24,942,048 to 24,942,328 | 24,941,680 to 24,942,264 |
| Open and close a storage reader | 2,016 | 2,016 |
| Open and close a node reader | 2,816 | 2,816 |
| Open a node reader, empty caches | 106,744 | 106,672 |
| 1,000 point reads | 182,712 | 182,712 |
| Scan of all nodes | 53,904 | 53,904 |
| 1,000 steps to the right sibling | 552 | 552 |
| Scan of all nodes, empty caches | 1,218,928 to 1,219,088 | 1,217,056 to 1,217,472 |
| Commit of 200 changes with a derived index whose maintainer waits | 1,251,136 to 1,251,464 | **1,291,808 to 1,294,568** |
| The maintenance of that commit | 554,536 to 555,240 | 508,688 to 508,784 |
| The same commit and its maintenance together | 1,334,168 to 1,334,832 | 1,338,856 to 1,338,944 |
| Read through the aggregate | 93,528 | **96,192** |
| Read through the aggregate, empty caches | 133,856 | 123,344 |

Two rows take more. A commit whose maintainer waits allocates 40 to 43 KB more on the thread of the writer: the writer loads two pages there that the reader of the notification loaded before, and that reader
is no longer opened ([count](model-checking/cost/README.md)); with the maintenance the sum is 0.3 % above the base. A warm read through the aggregate allocates 2.7 KB more, 2.8 %, and a cold one 10.5 KB less; that
comes with the narrow columns of #1740 and was the same on the merge of #1740 alone. In the count with the optimizing compiler a commit of 20,000
records differs by up to 3 % from one process to the next, because the compiler removes more or fewer objects; the simple compiler shows no difference.

The first count found 488 bytes more in each commit. Every commit makes a new writer, and since TXN-709 and TXN-710 it came with a buffer for the
open containers of a subtree and a set of parked index leaves. Both are made with the first subtree and the first parked leaf now, and
`WriterStateAllocationBudgetTest` holds that, in the allocation task: in a process where another test mocks the log, Mockito adds 24 bytes to its constructor. A new transaction log takes 7,120 bytes and new hash maintenance 1,904, on the base 7,104 and 1,904; the merge had 7,168 and 2,328.

The branch for overtaken changes gave a reader one flag more, whether its revision was asked for. It was the fifth boolean of the object, which grew from 136 to 144 bytes. The mark
of a close that has begun was a number with two values; it is a boolean now, and the object has its size back. `ReaderStateAllocationBudgetTest` holds the opening and closing of a
reader at 2,728 bytes; the base takes 2,736 in the same test.

The second round of the query branch brought 88 bytes more for a scan with empty caches, eight for each page read: the regions of every page had room for the
kinds of the values, which only a condition on a text asks for (QRY-208). They hang on a reference now that fits into the padding of the object, and take
24 bytes for a page that is asked. `ValueKindsAllocationBudgetTest` holds the size: 160 bytes before, 152 here and on the base.

### Instructions

Counted with callgrind on the calling thread, the least of the runs, base and joined code of `44af37302` side by side. One commit differs from the next by up to 80 %, because the compiler is ready at other times, so the rows of the commits, the least of three each, say only that nothing large was added. The
[bytecodes](#work), which do not depend on the compiler, are 0.01 % more for a commit of one record and 0.35 % less for 200. The rows for opening a reader and for empty caches need a long warm-up: with a short
one the same code gave +4 % and +8 % in one process and −4 % in another.

| Operation | Compiler | Base | Joined | Difference |
|---|---|---:|---:|---:|
| 1,000 ordinary inserts | Simple | 31,668,384 | 31,539,471 | −0.41 % |
| Commit of 1 record | Simple | 45,600,307 | 44,058,350 | −3.38 % |
| Commit of 200 records | Simple | 73,059,752 | 71,975,343 | −1.48 % |
| Open and close a storage reader | Simple | 24,856 | 24,305 | −2.22 % |
| Open and close a node reader | Simple | 32,211 | 31,613 | −1.86 % |
| Open a node reader, empty caches | Simple | 24,666,984 | 23,630,571 | −4.20 % |
| 1,000 point reads | Optimizing | 1,470,598 | 1,459,796 | −0.73 % |
| 1,000 point reads | Simple | 6,177,925 | 6,102,567 | −1.22 % |
| Scan of all nodes | Optimizing | 10,248,410 | 9,105,265 | −11.15 % |
| 1,000 steps to the right sibling | Optimizing | 528,753 | 483,739 | −8.51 % |
| Scan of all nodes, empty caches | Simple | 223,555,505 | 211,487,405 | −5.40 % |

**The point read was 1.43 % above the base in code of the simple compiler** on `b4bd36001`, 0.36 % after the later merges, and is below it now. Each suspected line was
taken out alone and counted in 40 runs of 1,000 reads:

| Variant, simple compiler | Instructions | Against the base |
|---|---:|---:|
| Base | 6,176,567 | |
| Joined, before the change | 6,198,522 | +0.36 % |
| without the exchange in `NodeStorageEngineReader.holdPageGuard` | 6,160,051 | −0.27 % |
| without the exchange in `AbstractNodeReadOnlyTrx.replaceCurrentPageGuard` | 6,159,127 | −0.28 % |
| with both exchanges, the state of the page read as a field | 6,084,947 | **−1.48 %** |

The two lines are `CURRENT_PAGE_GUARD_VH.getAndSet(this, guard)`, 39 instructions each for a read of another page. They are the repair of a session that
closes beside a reader ([write-up](postmortems/session-close-lost-page-guards.md)); the model finds the fault again without them (`MC_hunt_close_steal`), so
they stay. What went instead is on the same path and no part of the repair: `KeyValueLeafPage` read its volatile field `stateFlags` through a handle each time
it took or gave back a guard or asked whether the page is closed. A read of the field is the same volatile read and takes 114 instructions less for each point
read. In code of the optimizing compiler the same change goes from −0.55 % to −0.86 % in 20 runs.

The JVM ends in a crash under Valgrind with optimized code, because it takes a read of null from the fault that the processor reports and Valgrind reports
it late. With `--vex-iropt-register-updates=allregs-at-mem-access` it runs. The switches of these counts were `-Xbatch -XX:-TieredCompilation` for the
optimizing compiler and `-XX:TieredStopAtLevel=1` for the simple one.

### Work

What the methods of `io.sirix` execute in all threads, through `FILE_CHANNEL`; the numbers for `MEMORY_MAPPED` differ in the channel calls and move in the same way.

| operation | bytecodes | volatile accesses | atomic calls | monitor enters | allocations | channel forces | channel writes | channel reads | bytes written |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1000 ordinary inserts | 8,851,646 → 8,921,654 | 35,092 → 51,082 | 15,102 → 4,112 | 0 | 3,029 | 0 | 0 | 0 | 0 |
| commit of 1 records | 6,543,633 → 6,544,030 | 20,871 → 21,213 | 3,984 → 3,810 | 27 | 1,006 → 1,007 | 4 | 12 | 38 | 21,968 |
| commit of 200 records | 12,476,876 → 12,433,552 | 37,723 → 59,549 | 42,298 → 29,595 | 27 | 12,176 → 12,177 | 4 | 12 | 38 | 22,128 |
| commit of 20000 records | 796,213,727 → 792,882,110 | 2,487,659 → 4,800,395 | 4,190,926 → 2,854,584 | 66 | 1,217,476 → 1,217,477 | 4 | 12 | 63 | 40,528 |
| commit of 1000 records with background flushes, times 1 | 45,191,850 → 44,987,162 | 137,748 → 249,810 | 206,965 → 142,139 | 29 | 60,022 → 60,023 | 4 | 12 | 45 | 30,528 |
| commit of 1000 records with background flushes, times 5 | 203,368,321 → 202,664,441 | 628,351 → 1,200,520 | 1,042,577 → 712,095 | 36 | 302,147 → 302,160 | 4 | 20 | 49 | 36,576 |
| open and close a storage reader | 3,258 → 3,213 | 67 → 70 | 11 | 4 | 31 → 30 | 0 | 0 | 0 | 0 |
| open and close a node reader | 5,445 → 5,308 | 88 → 93 | 26 → 23 | 5 | 40 → 39 | 0 | 0 | 0 | 0 |
| open a node reader, cold caches | 6,050,529 → 6,049,408 | 6,262 → 6,295 | 24,179 → 24,148 | 7 | 591 → 590 | 0 | 0 | 10 | 0 |
| 1000 point reads | 1,989,734 → 1,974,188 | 3,979 → 12,923 | 16,888 → 11,916 | 0 | 4,965 | 0 | 0 | 0 | 0 |
| scan of all nodes | 227,897,430 → 206,156,669 | 1,184,970 → 1,483,331 | 300,765 → 3,564 | 0 | 1,461 | 0 | 0 | 0 | 0 |
| 1000 steps to the right sibling | 558,386 → 489,341 | 4,019 → 5,046 | 1,051 → 36 | 0 | 15 | 0 | 0 | 0 | 0 |
| scan of all nodes, cold caches | 675,743,629 → 653,987,347 | 1,279,162 → 1,579,152 | 636,594 → 337,764 | 111 | 8,383 → 8,382 | 0 | 0 | 366 | 0 |
| commit of 200 changes, maintainer paused | 19,811,048 → 19,828,854 | 32,645 → 36,261 | 26,991 → 24,342 | 17 → 16 | 8,911 → 8,904 | 4 | 12 | 69 → 70 | 44,794 |
| maintenance of that commit | 2,116,035 → 1,637,089 | 6,715 → 3,584 | 10,078 → 5,942 | 20 → 18 | 5,635 → 5,184 | 4 | 12 | 81 → 53 | 24,614 → 24,624 |
| commit of 200 changes and its maintenance | 23,190,525 → 22,534,675 | 40,685 → 40,543 | 39,669 → 31,543 | 44 → 34 | 15,278 → 14,648 | 8 | 24 | 161 → 129 | 72,256 → 72,656 |
| read through the aggregate | 211,230 → 211,822 | 888 → 789 | 1,751 → 1,918 | 8 | 694 → 727 | 0 | 0 | 5 | 0 |
| read through the aggregate, cold caches | 387,338 → 384,469 | 1,493 → 1,146 | 3,784 → 3,516 | 12 → 11 | 1,105 → 989 | 0 | 0 | 36 → 25 | 0 |

- An ordinary insert takes the lock of the transaction and asks whether its name repeats one: 70 bytecodes more (+0.79 %).
- A scan executes 9 % fewer bytecodes and a step to the right sibling 12 % fewer: a move looks up the slot of a record once, not twice.
- The state of a page is read as a field. Before, each read went through a handle and counted as an atomic call. So the atomic calls fall, from 300,765 to 3,564 in a scan, and the volatile accesses rise; on x64
  a volatile read is a plain load either way.
- Forces, channel calls and written bytes of every commit are the same. In the row with the maintenance the base writes 72,256 or 72,704 bytes from one process to the next, and the joined code 72,656 or 72,960.

### The whole branch against `main` at `c4f6733d7`

The code of `14fde893c`, one process for each side and storage, the smallest of the runs in it; `FILE_CHANNEL`. `MEMORY_MAPPED` has the same differences within 0.4 points.

| Operation | Bytecodes | Difference | Allocations | Forces | Channel writes | Channel reads | Bytes written |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1000 ordinary inserts | 8,842,976 → 8,836,394 | −0.07 % | 3,029 | 0 | 0 | 0 | 0 |
| commit of 1 records | 6,546,167 → 6,540,651 | −0.08 % | 1,002 → 1,007 | 4 | 12 | 38 | 21,984 → 21,968 |
| commit of 200 records | 12,493,687 → 12,162,563 | −2.65 % | 12,172 → 12,177 | 4 | 12 | 38 | 22,352 → 22,128 |
| commit of 20000 records | 797,039,001 → 763,579,148 | −4.20 % | 1,217,473 → 1,217,477 | 4 | 12 | 63 | 40,992 → 40,528 |
| commit of 1000 records with background flushes, times 1 | 45,398,543 → 43,591,479 | −3.98 % | 60,019 → 60,023 | 4 | 12 | 45 | 31,392 → 30,528 |
| commit of 1000 records with background flushes, times 5 | 205,517,805 → 195,502,248 | −4.87 % | 302,372 → 302,160 | 4 | 20 | 49 | 42,304 → 36,576 |
| open and close a storage reader | 3,212 → 3,213 | +0.03 % | 31 → 30 | 0 | 0 | 0 | 0 |
| open and close a node reader | 5,824 → 5,182 | −11.02 % | 41 → 39 | 0 | 0 | 0 | 0 |
| open a node reader, cold caches | 6,315,491 → 6,049,288 | −4.22 % | 608 → 590 | 0 | 0 | 11 → 10 | 0 |
| 1000 point reads | 1,971,860 → 1,849,070 | −6.23 % | 4,965 | 0 | 0 | 0 | 0 |
| scan of all nodes | 227,892,088 → 206,119,748 | −9.55 % | 1,461 | 0 | 0 | 0 | 0 |
| 1000 steps to the right sibling | 558,332 → 488,963 | −12.42 % | 15 | 0 | 0 | 0 | 0 |
| scan of all nodes, cold caches | 751,861,199 → 653,950,778 | −13.02 % | 8,338 → 8,382 | 0 | 0 | 367 → 366 | 0 |
| commit of 200 changes, maintainer paused | 19,871,855 → 19,727,750 | −0.73 % | 8,957 → 8,904 | 4 | 12 | 70 | 45,128 → 44,794 |
| maintenance of that commit | 1,643,700 → 1,636,741 | −0.42 % | 5,179 → 5,184 | 4 | 12 | 51 → 53 | 24,944 → 24,624 |
| commit of 200 changes and its maintenance | 22,589,776 → 22,432,766 | −0.70 % | 14,704 → 14,648 | 8 | 24 | 127 | 74,158 → 72,656 |
| read through the aggregate | 217,740 → 211,822 | −2.72 % | 732 → 727 | 0 | 0 | 5 | 0 |
| read through the aggregate, cold caches | 391,198 → 384,469 | −1.72 % | 989 | 0 | 0 | 25 | 0 |
| 1000 inserts of an object with two members | 31,086,812 → 31,557,414 | **+1.51 %** | 9,058 → 9,059 | 0 | 0 | 0 | 0 |
| 1000 renames of a member | 13,279,035 → 13,486,530 | **+1.56 %** | 12,516 → 11,516 | 0 | 0 | 0 | 0 |
| 1000 changes of a number | 1,991,000 → 1,954,000 | −1.86 % | 0 | 0 | 0 | 0 | 0 |
| commit of 1 objects with two members | 10,761,963 → 10,751,705 | −0.10 % | 1,808 → 1,822 | 4 | 12 | 48 | 26,320 |
| commit of 200 objects with two members | 33,414,974 → 32,652,038 | −2.28 % | 27,418 → 27,431 | 4 | 12 | 50 | 30,672 → 30,128 |
| scan that asks each node for its hash | 86,428,360 → 80,371,276 | −7.01 % | 746 | 0 | 0 | 0 | 0 |
| 1000 inserts of an object with two members, with hashes | 80,139,090 → 80,119,704 | −0.02 % | 42,058 | 0 | 0 | 0 | 0 |
| 1000 renames of a member, with hashes | 32,745,066 → 33,042,446 | **+0.91 %** | 21,516 → 20,516 | 0 | 0 | 0 | 0 |
| 1000 changes of a number, with hashes | 5,523,000 → 5,177,000 | −6.26 % | 0 | 0 | 0 | 0 | 0 |
| commit of 1 objects with two members, with hashes | 10,799,280 → 10,787,419 | −0.11 % | 1,843 → 1,857 | 4 | 12 | 48 | 26,448 → 26,432 |
| commit of 200 objects with two members, with hashes | 43,245,776 → 42,434,602 | −1.88 % | 34,020 → 34,033 | 4 | 12 | 51 | 35,328 → 34,768 |
| scan that asks each node for its hash, with hashes | 86,428,560 → 80,305,121 | −7.08 % | 746 | 0 | 0 | 0 | 0 |
| axis child | 2,660,017 → 2,383,230 | −10.41 % | 60 | 0 | 0 | 0 | 0 |
| axis descendant | 10,482,931 → 8,321,690 | −20.62 % | 131 | 0 | 0 | 0 | 0 |
| axis post-order | 23,821,227 → 18,271,798 | −23.30 % | 240 | 0 | 0 | 0 | 0 |
| axis level-order | 10,851,336 → 8,691,772 | −19.90 % | 153 | 0 | 0 | 0 | 0 |
| axis following | 12,074,569 → 8,864,056 | −26.59 % | 172 | 0 | 0 | 0 | 0 |
| axis preceding | 10,184,953 → 7,887,404 | −22.56 % | 182 | 0 | 0 | 0 | 0 |
| axis following-sibling | 1,330,042 → 1,191,648 | −10.41 % | 30 | 0 | 0 | 0 | 0 |
| axis preceding-sibling | 1,383,711 → 1,244,894 | −10.03 % | 50 | 0 | 0 | 0 | 0 |
| axis ancestor, 1,000 times | 6,116,000 → 5,731,000 | −6.29 % | 10,000 | 0 | 0 | 0 | 0 |
| first 100 commits of a resource, one object each | 196,408,580 → 194,335,304 | −1.06 % | 121,153 → 122,336 | 412 | 1,200 | 4,160 → 4,162 | 2,361,924 → 2,363,252 |
| first 1000 commits of a resource, one object each | 8,920,024,971 → 8,825,708,446 | −1.06 % | 1,401,897 → 1,415,197 | 4,124 | 12,024 | 45,798 → 45,803 | 46,196,238 → 46,163,758 |
| XML: 1000 inserts of an element with attribute and text, with hashes | 55,201,554 → 52,910,242 | −4.15 % | 17,028 | 0 | 0 | 0 | 0 |
| XML: 1000 renames of an element, with hashes | 36,047,994 → 35,186,403 | −2.39 % | 18,032 | 0 | 0 | 0 | 0 |
| XML: commit of 1 elements with attribute and text, with hashes | 6,652,314 → 5,835,622 | −12.28 % | 1,301 → 1,220 | 4 | 12 | 52 → 50 | 27,600 → 27,040 |
| XML: commit of 200 elements with attribute and text, with hashes | 18,876,390 → 17,562,252 | −6.96 % | 4,725 → 4,643 | 4 | 12 | 56 → 52 | 35,024 → 34,224 |
| XML: 1000 inserts of an element with attribute and text | 35,225,686 → 35,227,622 | +0.01 % | 16,028 | 0 | 0 | 0 | 0 |
| XML: 1000 renames of an element | 27,483,286 → 27,285,867 | −0.72 % | 14,032 | 0 | 0 | 0 | 0 |
| XML: commit of 1 elements with attribute and text | 6,629,435 → 5,818,645 | −12.23 % | 1,300 → 1,219 | 4 | 12 | 52 → 50 | 27,488 → 26,928 |
| XML: commit of 200 elements with attribute and text | 14,796,900 → 13,947,383 | −5.74 % | 4,525 → 4,443 | 4 | 12 | 56 → 52 | 30,048 → 29,264 |

- **Reads** cost less: a scan −9.6 %, a step to the right sibling −12.4 %, an axis −6 to −27 %, a point read −6.2 %, opening a node reader −11 %.
- **Commits** cost the same or less, with the same forces and channel writes, and write up to 14 % fewer bytes; the first 100 commits of a resource write 0.06 % more. 1,000 ordinary commits: −1.06 %. The commits of an XML resource write five pages less if no name is new (FMT-505).
- **Changes inside a transaction** cost −6.3 to +1.6 %. A plain insert cost 1.2 % and a rename 4.4 % more than on `main` at `99629bf89`. Two checks do the same with less work since then:
  - The check of a record's route, which each access to a record makes, asks for the document first (`f39079eac`): about 16 bytecodes less for each access. It refuses each type that it does not know.
  - A change compares the larger of its two page numbers with their bound, not each of them (`14fde893c`).
- **What stays** is the work of the repairs, counted for each method, for one change:
  - The lock of the transaction, so that a timed commit or a close cannot come in between (TXN-506): about 40 bytecodes with one compare-and-set. Without it a close would run beside the change.
  - The question whether a member's object has the name already ([FMT-506](FORMAT_INTEGRATION.md#the-flag-of-a-repeated-member-name)): about 210 bytecodes for a rename, which leaves one path class and enters another, so both are looked up. The
    flag says for each path class that no object has the name twice, and readers rely on it, so no member may pass without the question.
  - Whether a text or a name can be stored exactly (TXN-921): about 70 for a rename. A name is asked before the first change and encoded after it.
  - A page names the cursor that stands on it (TXN-924), 8 bytecodes for each move to another page.
- **Allocations** grow by at most 14 for a commit, and by 13 for each of the 1,000 commits; changes and renames allocate the same or less. Atomic calls fall in every row that reads pages, because the state of a page is read as a field.

### The second round against `38159d7d4`

`FILE_CHANNEL`, two processes for each side without hashes and one with them; the smallest of their runs, on `f9c4bd1fc`. Forces, channel writes, channel reads and written pages are equal in every row. `MEMORY_MAPPED` has the same differences.

| Operation | Bytecodes | Difference | Allocations | Bytes of the calling thread | Bytes written |
|---|---:|---:|---:|---:|---:|
| 1000 ordinary inserts | 8,921,502 | 0 % | 3,029 | 95,440 | 0 |
| 1000 inserts of an object with two members | 31,879,926 → 31,904,212 | +0.08 % | 9,058 | 396,544 | 0 |
| 1000 changes of a number | 2,088,000 → 2,044,000 | **−2.11 %** | 0 | 13,952 | 0 |
| 1000 renames of a member | 13,726,084 → 13,747,584 | +0.16 % | 11,516 | 1,329,904 | 0 |
| commit of 1 records | 6,544,116 → 6,544,024 | 0 % | 1,007 | 387,104 → 386,896 | 21,968 |
| commit of 200 records | 12,433,691 → 12,433,566 | 0 % | 12,177 | 1,288,744 → 1,288,568 | 22,128 |
| commit of 1 objects with two members | 10,759,827 → 10,759,954 | 0 % | 1,822 | 2,617,136 → 2,617,072 | 26,320 |
| commit of 200 objects with two members | 33,276,386 → 33,281,083 | +0.01 % | 27,431 | 5,172,616 → 5,172,448 | 30,128 |
| first 100 commits of a resource, one object each | 194,856,143 → 194,857,959 | 0 % | 122,336 | 31,337,504 → 31,336,640 | 2,363,252 |
| first 1,000 commits of a resource, one object each | 8,833,046,498 → 8,833,013,356 | 0 % | 1,415,197 | 417,400,248 → 417,449,008 | 46,163,758 |
| 1000 point reads | 1,974,188 | 0 % | 4,965 | 182,712 | 0 |
| scan of all nodes | 206,156,927 → 206,156,755 | 0 % | 1,461 | 53,904 | 0 |
| scan of all nodes, cold caches | 653,987,337 → 653,987,358 | 0 % | 8,382 | 1,216,928 → 1,217,216 | 0 |
| 1000 steps to the right sibling | 489,341 | 0 % | 15 | 552 | 0 |
| axis child | 2,384,742 | 0 % | 60 | 2,256 | 0 |
| axis descendant | 8,325,009 → 8,324,966 | 0 % | 131 | 4,960 | 0 |
| axis post-order | 18,277,889 → 18,277,846 | 0 % | 240 | 8,880 | 0 |
| axis level-order | 8,695,552 → 8,695,638 | 0 % | 153 | 105,744 | 0 |
| axis following | 8,868,340 → 8,868,426 | 0 % | 172 | 6,448 | 0 |
| axis preceding | 7,891,940 | 0 % | 182 | 6,816 | 0 |
| axis following-sibling | 1,192,404 | 0 % | 30 | 1,152 | 0 |
| axis preceding-sibling | 1,246,154 | 0 % | 50 | 1,888 | 0 |
| axis ancestor, 1000 times | 5,983,000 | 0 % | 10,000 | 416,000 | 0 |
| scan that asks each node for its hash | 74,554,294 → 80,390,050 | **+7.83 %** | 746 | 27,592 | 0 |
| XML: 1000 inserts of an element with attribute and text | 35,555,806 → 35,555,763 | 0 % | 16,028 | 1,979,040 | 0 |
| XML: 1000 renames of an element | 27,745,932 → 27,769,932 | +0.09 % | 14,032 | 1,763,552 | 0 |
| XML: commit of 1 elements with attribute and text | 5,821,919 → 5,821,832 | 0 % | 1,219 | 2,403,496 → 2,403,560 | 26,928 |
| XML: commit of 200 elements with attribute and text | 14,015,963 → 14,015,871 | 0 % | 4,443 | 2,797,088 → 2,796,992 | 29,264 |
| 1000 inserts of an object with two members, with hashes | 81,064,536 → 81,413,493 | +0.43 % | 42,058 | 5,445,024 | 0 |
| 1000 renames of a member, with hashes | 33,397,219 → 33,681,762 | **+0.85 %** | 20,516 | 2,793,888 | 0 |
| 1000 changes of a number, with hashes | 5,510,043 → 5,422,043 | **−1.60 %** | 0 | 13,952 | 0 |
| commit of 1 objects with two members, with hashes | 10,819,305 → 10,819,677 | 0 % | 1,857 | 2,623,128 → 2,622,976 | 26,432 |
| commit of 200 objects with two members, with hashes | 43,199,168 → 43,269,116 | +0.16 % | 34,033 | 6,188,776 → 6,188,856 | 34,768 |
| scan that asks each node for its hash, with hashes | 74,554,681 → 80,324,368 | **+7.74 %** | 746 | 27,592 | 0 |
| XML: 1000 inserts of an element with attribute and text, with hashes | 55,541,353 → 53,394,396 | **−3.87 %** | 17,028 | 1,739,264 | 0 |
| XML: 1000 renames of an element, with hashes | 35,563,715 → 35,769,457 | **+0.58 %** | 18,032 | 2,315,712 | 0 |
| XML: commit of 1 elements with attribute and text, with hashes | 5,841,129 → 5,838,918 | −0.04 % | 1,220 | 2,403,344 → 2,403,416 | 27,040 |
| XML: commit of 200 elements with attribute and text, with hashes | 18,090,849 → 17,661,980 | **−2.37 %** | 4,643 | 2,749,240 → 2,748,928 | 34,240 → 34,224 |

All operations were counted once more at the end of the round, on `535bfc704` with the case 16 and 17 repairs of the [search](../LOSS-SEARCH.md) in it, one process for each side and storage. Every row has the
difference of this table again, to 0.01 points, and 1,000 ordinary commits cost the same: 8,833,046,498 → 8,833,013,356 bytecodes, 4,124 forces, 12,024 channel writes. The commit in the background asks nothing more where its
part has ended by itself, and only a resource with FSST text takes samples; [what that repair costs](postmortems/sample-of-long-values-changes-the-page.md) is counted in its write-up.
In that count the bytes of the calling thread differ by more than 0.5 % in three rows, at equal bytecodes and allocations of our code: a read through the aggregate (81,720 → 83,640 through `FILE_CHANNEL`, 81,760 → 80,992 through
`MEMORY_MAPPED`), the same with empty caches, and the maintenance of a derived index (507,592 → 491,760). Three more processes for each side show that one side differs from itself by as much: the maintenance takes 492,880 to
509,424 here and 508,744 to 509,528 in the base, the read 81,720 to 84,152 here and always 84,152 in the base; through `MEMORY_MAPPED` the base itself takes 82,800 to 84,208. The bytecodes and the number of allocations are the same each time.
Reads of volatile fields grow where the hash of a name's text is used: 11.1 % in the scan that asks for each hash, 0.3 to 2.2 % in changes with hashes.

Every difference above 0.5 % in the table comes from the hash that covers the text of a name (TXN-909 clauses 7 to 9):

- **A change of a number, −2.1 % and −1.6 %.** The own hash of a member has the four bytes of the name key no longer. A change computes it on a resource without hashes, too.
- **A scan that asks each node for its hash, +7.8 %.** A member without children stores no hash, so its reader computes one, and the hash of the name's text is added now: 132 bytecodes for each of the 44,043 members. The text is hashed once
  for each name and reader. Nothing else in a scan or an axis asks for a hash.
- **An insert of an element with hashes, −3.9 %, and a commit of 200 of them, −2.4 %.** Three name keys of an element and of an attribute are no longer written into each of the hashes that an insert computes. The commit
  writes 16 bytes less: the hashes are other numbers, so the compressed pages have another length.
- **A rename with hashes, +0.85 % of a JSON member and +0.58 % of an element.** The writer hashes the former and the present name. With the library of the hash function counted as well it is +1.15 % and +0.85 %. Other rows change by less than 0.3
  points when the libraries count.

#### 1,000 steps to the right sibling in code of the simple compiler

One count with callgrind had given 1,417,319 → 1,607,568 instructions, +13.4 %, at equal bytecodes. It is the moment of the compilation and no change of the code. The simple compiler translates a method once, with the
classes that are loaded and the callees that are known at that moment, and never again, so what the process did before decides what the method contains. Counted again on the calling thread, each number the least of
5 to 10 runs in a process of its own, `38159d7d4` against `535bfc704`:

| What the process did before | Base | Here | Difference |
|---|---:|---:|---:|
| Nothing; the base twice, this branch twice | 1,723,659 and 1,714,862 | 1,708,573 and 1,701,957 | −0.8 % |
| A writer, point reads, a scan; the base twice | 1,622,745 and 1,623,814 | 1,623,232 | 0 % |
| Inserts, 32 commits, point reads; each twice | 1,582,448 and 1,582,596 | 1,582,598 and 1,582,764 | 0.01 % |
| All that [Operations](model-checking/cost/Operations.java) does before; each twice | 1,669,291 and 1,669,510 | 1,669,512 and 1,669,293 | 0 % |
| Nothing, `-XX:CompileThresholdScaling=0.02` | 1,386,560 | 1,408,396 | +1.6 % |
| the same with 0.2 | 1,388,944 | 1,390,112 | +0.08 % |
| the same with 5 | 1,699,751 | 1,701,103 | +0.08 % |
| the same with 20 | 1,729,726 | 1,730,457 | +0.04 % |
| **Optimizing compiler, warm**, after inserts, commits and point reads | 453,232 | 453,393 | **+0.04 %** |

The last setting changes nothing but when a method is translated, and the same classes of the base take 1.39 to 1.73 million instructions with it, 25 % apart. Both numbers of the first count lie in that range. At each
setting the two sides are equal but for the first one, where the runs of one process are still 10 % apart. 1,000 point reads in the same processes: 1,438,355 → 1,438,513 with the optimizing compiler (+0.01 %), 5,504,194 → 5,492,937 with the simple
one. A count with the simple compiler is therefore worth something only if both sides do the same before, and if it was done twice.

## Tests

After each merge the tests of both sides, the allocation and work budgets and the models of the part ran. At the end:

| What | On | Tests | Failed | Skipped |
|---|---|---:|---:|---:|
| All suites but those below, with the REST server without Keycloak | `99629bf89` | 44,279 | 1 | 303 |
| REST server against Keycloak | `99629bf89` | 1,941 | 1 | 2 |
| Crash suites with `sirix.crash.run=true` | `99629bf89` | 185 | 0 | 2 |
| Allocation budgets and the other tests that need a process of their own, by Gradle | `99629bf89` | 563 | 0 | 4 |
| The shared library as a native image, `:sirix-native:verifyNativeLibrary` with GraalVM 25.6.5.1 | `44af37302` | 11 checks | 0 | 0 |

After `99629bf89` only documents changed.

One failure is `CommittedManifestTest#frozenReleasesAreKept`: the shards ran outside Gradle, which sets a property it needs. `:sirix-api-manifest:test` passes. The other is
`ConditionalWriteRaceTest#aCommitPlacedBeforeTheRemovalIsNotDestroyedByAConditionalDelete`, unchanged since #1663. It starts a delete and takes the gate of the resource after that; beside three other suites the delete was
done before. The resource was gone before the test had committed anything, so no commit was lost. All of six further runs of the class passed.

**The proof that nothing is lost**, `io.sirix.durability` and the crash tests of [the joined format](FORMAT_INTEGRATION.md#proof-that-nothing-is-lost), ran on `99629bf89` with new seeds and found no difference:

| Run | Seeds | Histories | Checked |
|---|---|---:|---|
| JSON, every revision after every commit | 1070, 1080, 1090; 6500 with 300 records and 15 steps; 7500 with 500 records | 176 | 2,288 revisions |
| XML, the same | 1798905001, 1798905101, 1798905201 | 336 | 4,368 revisions |
| Values at the limits of their types | 1070, 1080 | 72 | 936 revisions |
| Power loss at every write and force, JSON and XML, four versioning types, windows 1, 2, 3 and 8 | 131, 231, 331 | 384 | 57,378 stores after a crash |
| Power loss during a flush in the background | 8 histories for each setting | | 64 tests |
| Damaged and exchanged older pages, 12 damages for each | | | 10 tests, all refused |

The skipped tests need a switch (crash suites, traces, planned steps of the specification) or a user without the rights of root. Not run: the native images of the command line program and the server, and `durabilityTest`.

Models on the code of the last head: the 54 stored executions of the [commit](model-checking/harness/trace-coverage.md) models and the 16 files of [reader page safety](model-checking/reader-page-safety/README.md), 100 executions each, are
behaviours of their models. All were recorded again, the 1,600 of reader page safety with another seed, and explained but for one of the 53 of the commit models. That is a thread whose death in the recording came after the
writer had written the window itself, while the test suites used every core; the other five recordings of this case are explained ([which machine it needs](model-checking/harness/trace-coverage.md)).
All configurations of the flush ended as [listed](model-checking/README.md), with the same number of states, on `44af37302`; no model of the flush changed since.

Mutants of the lines written for the join, in five rounds of 152, 129, 41, 61 and 24. Those that survived or had no test led to tests, to less code, and to one repair, a wait that read its clock wrong. One is
equivalent and has its entry. One is left: a single row of a table that `SirixStringSerializer` prints through the general path has the same text and takes more work, and no test counts that; `main` has
the condition since #1283. PIT cannot change `SirixVectorizedExecutor` (too many operations); its five mutants were made by hand, and behaviour tests kill each.

## Commits of the older pull requests

| Pull request | Commits |
|---|---|
| #1675, backup | `ca2c62c8d`, `8ba381757`, `ba695639c`; it is built on #1677 |
| #1677, truncation under open readers | `156a073d6`, `4f76db460`, `cd3b0f118`, `d57ecc476`; on the writer branch `b0e5a9e80` |
| #1679, root element, replacement and difference import of XML | in the merge `188d9f188`: `dc4b13cc5`, `bc157a5f3`, `7e537a5b9`, `2fe532464`, `6c4059835`, `f7dcad282`; then `cf018628b`, `79a2758cf`, `2698d93ce`, `35f4b4bb1`, `d1a81a413`, `b8d4e11e0` |
| #1687, path summary route | `bd557f580`, `6a87467d4`, `99464ebd8` |
| #1701, a waiting writer holds up nobody | `78ad41f73` |
| #1710, API manifest | `c2d8dfae2` |
| #1711, path summary after a name key is reused | `f43ca0a4e` |
| #1724, derived maintenance yields to commits | `f662793d5` |
| #1725, export and import | `f6780483e`, `0ab4231c9`, `9cb27b23e`, `c388e531f` |
| #1726, unreadable pages | `8dfae3897`, `e6aae0a30`, `824d9358a` |
| #1728, vector search | `07cb4225a`, `5c625f404` |

## Choices a maintainer may decide otherwise

The choices inside a part stand in its document: [release features](RELEASE_FEATURES.md#choices-a-maintainer-may-decide-otherwise),
[models of the commit](model-checking/README.md#decisions), [unreadable pages](postmortems/unreadable-page-read-as-absent.md),
[vectors](postmortems/2026-12-vectors-after-deletions.md). These came with the join:

| Choice | Price of the other way |
|---|---|
| After `truncateTo` the transaction refuses every change and every commit until its rollback or close | `truncateTo` rolls back itself, as the XML branch had it (`f051a478b`): one call less, but the cursor moves, and a close or a coordinator that needs no new writer pays for one |
| A second `truncateTo` needs no rollback in between | Refusing it as well is one rule more to explain, and `TransactionImpl` takes back several commits |
| A close that discards changes does not make the transaction ready again; a move beside it may fail | Every move takes the lock of the transaction: two atomic operations for each step of a scan by a writer |
| The key of a page list is the incarnation of the resource, not the commit time (QRY-209) | The time saves a field in the executor and gives a wrong answer where a caller chooses the times |
| A load that fails makes the whole transaction rollback-only (TXN-315), so the caller loses its earlier changes in it, too | The load takes back its own part: a second way to undo beside the rollback |
| A REST query may not parse a document with a document type declaration, as on `main` | `PUT` and `POST` accept its internal subset, and the reader opens no file, so a query could be allowed the same: one rule of REST-226 less, but a right is loosened |
| A writer that gets no place in the queue of flushes writes its flush itself, beside `sirix.asyncFlush.appendParallelism` (TXN-708 clause 4) | It waits until a place is free: places that idle writers keep for lost flushes stop it for ever, or it fails after the stall time |
| An update over REST at a place that cannot take the body is answered 400 with the reason (REST-229) | 500, as before: the client cannot tell its own fault from one of the server |
| An update that was overtaken is evaluated up to three times by the server; before the third attempt it takes the writers (REST-231) | One attempt and a 409: simpler, but each client has to repeat |
| A query over REST that only calls an index function saves nothing without `sdb:commit`, as the function says, and the answer does not mention it (REST-230) | A commit at the end of each successful request: a new default |
| A request that fails behind its own commit has the status of the error and the member `commitOutcome` (REST-232) | A 500 for each: clients and proxies that repeat after a 5xx would repeat the change |
| A flush holds up to 16 pages that are still changing, and a held page does not count for the next flush (TXN-314) | Half of the log for open pages, which count there, as the branch for overtaken changes had it: one array pair less for each epoch, but an epoch has less room for new pages |
| The 20 commits of the native branch came in as copies with a sign-off | The commits as they are: the DCO check of a pull request fails for each |
| The repairs of the search for lost data came in as copies with a sign-off, without the search programs | The branch as it is: none of its 54 commits has a sign-off, and a branch that is still written comes in half |
| The hash of a record covers the text of its names (case 8 of the search) | The key, as before: a name that takes the key of a removed one changes neither the hash nor the diff. Asking a node for its hash reads the name once for each record with a name, and a scan that does only that executes 7.8 % more |
| The order of the locks is a clause of TXN-506 | A comment in the code: no test or model is bound to it |

## What changes a stored byte against main

Against `main` at `c4f6733d7`, which has the 1.0 format of #1740. 1.0 has one format: no reader for earlier bytes, no migration. A store that `main` wrote since then is therefore refused where a
row below says so, and has to be loaded again. Sizes of the joined format are in [its own document](FORMAT_INTEGRATION.md#bytes).

**From the storage base**

| What | Requirement | Bytes |
|---|---|---|
| The checksums of older fragments stand once in the page that follows them, behind its envelope (flag `0x40`), and no longer in every parent that names them. Hash form 1 of a reference block gives way to form 3 and is refused | FMT-201, FMT-228 to FMT-230, FMT-249 | [fewer](FRAGMENT_CHECKSUMS.md): at most 12 per older fragment in a parent, not 20 |
| The value page in slot 15 of the revision root: symbol tables and whole values of projections leave the name page; the first NAME index gets a lower number | FMT-274 to FMT-277 | [its counts](VALUE_PAGE.md) |
| A reference to an overflow page: CRC32C in four bytes and frame numbers of a shared width, hash form 4 | FMT-249 | fewer: 4 per reference, not 8, and narrower frame numbers; the former form is refused |
| A value that has no exact form is refused. JSON stored `?` for half a surrogate pair | TXN-921 | 0 |

**From the branches joined here**

| What | Requirement | Bytes |
|---|---|---|
| The names of a path class in an XML resource: −1 for a part that is not there, and the key from the dictionary | [FMT-504](#two-changes-of-stored-bytes) | 0: other numbers in the same fields |
| `xs:untyped` is entered once, when the resource is made | [FMT-505](#two-changes-of-stored-bytes) | fewer: five pages less for each commit of an XML resource that changes no name |
| Bit 7 in the kind byte of a path class whose name an object has twice | [FMT-506](FORMAT_INTEGRATION.md#the-flag-of-a-repeated-member-name) | 0: `b4` instead of `34` |
| The hash of a named record covers the text of its name, not the key. It is stored in objects, arrays, elements and the document of a resource with `ROLLING` hashes; the default has none | TXN-909 clauses 7 to 9, case 8 of the [search](../LOSS-SEARCH.md) | 0: other numbers in the same fields |
| Projections over XML: a number whose text is not its plain form sets flag `0x02`, a text that only Java takes for a number has no value, and a record inside a record has a row | FMT-312, TXN-916 | 0 in the form; a row for each inner record |

**The same format, but other pages or records for the same call.** They need no reader of their own, yet a comparison of two stores byte for byte finds them: a commit stores no index page that did
not change (TXN-313, in `main`) and here a flush writes fewer pages twice (TXN-314); the links of a vector index keep every vector reachable (VER-501); the path statistics of an XML resource follow moves and renames (JAPI-321); a moved
text leaves the indexes at its old place (JAPI-316); a bulk import with 512 or more field names stores the counts of names and paths that an ordinary load stores (FMT-502), and its change file names the document (FMT-218); a flushed bulk load with FSST text stores the long values that `main` loses (case 17);
an object whose neighbour lost a member no longer gives the name the flag of a repeated one (TXN-915); the counts of descendants, hashes and links are right after a flush that could not write a page (TXN-314); an XML import stores what the document type says (JAPI-310 and its neighbours, #1744 in `main` has the first part).

**Files that are not part of a committed revision.** While a store or load runs, its resources lie under `$create-…`, and the first of them holds `.sirix-create-publish` while several are published
(TXN-407). Both are gone afterwards, and the next opening of the database resolves what a crash leaves. The exported form of a history (FMT-701) is new, and `nameRepeated` is a member of its `path` lines; an export is a file and no store.

### Which cases of the loss search change what is written

No case changes the form of a stored byte. By what was wrong before, the 26 cases of [the search](../LOSS-SEARCH.md) are:

| | Cases |
|---|---|
| **Something wrong was stored, or a value was lost; now other bytes are written** | 1 (message of a commit), 2, 9 and 17 (texts and long values), 4, 6, 19 and 21 (rows and entries of an index), 8 (hash and change file after a rename), 10 (change file), 12 (count of a name), 14 (mark of a repeated name), 15 (descendants, hash and links of a record), 23 (path classes of attributes and their index entries), 25 (definition of an index that does not exist) |
| **A change or a commit failed, with an error; now it is stored.** Nothing wrong was stored | 3, 7, 13, 16, 18, 20, 22 and the rename of the outer element in 21 |
| **Only answers were wrong or failed** | 5, 11, 24, 26; also the reads inside an import in 22 |

## Two changes of stored bytes

The XML branch holds two repairs that change what is stored. They were kept out of the join at first ("nothing changes on disk"); the project owner decided on 2027-01-01 that both go in before 1.0. There is one
format and no older data, so there is no reader for the earlier bytes, no migration and no warning.

| Repair | What is stored | What was wrong |
|---|---|---|
| [FMT-504](../spec/FMT-disk-format.md#fmt-504--the-names-of-a-path-class), the names of a path class | −1 for a part that the name does not have, not 0, and the key that the name has in the dictionary. Same records, other keys | Queries and indexes missed nodes where the hashes of names collide |
| [FMT-505](../spec/FMT-disk-format.md#fmt-505--the-type-name-of-an-xml-resource), the name `xs:untyped` | It is entered once, when the resource is made | Each commit of an XML resource wrote five pages for nothing: 9.0 instead of 4.0 pages and 2,960 instead of 1,574 bytes for the change of one text (sliding snapshot, ordinary store) |

Neither adds a byte: the first stores other numbers in the same fields of four bytes, the second leaves pages out. Each has its own proof:

- **Crash states.** `StoredHistoryPowerLossTest` stops a store with colliding names, one that returns to the empty revision, and the creation of a resource at every write and every force, each write lost, whole or
  torn, for all four versioning types. Each store opens with one of the two revisions around the crash, all its revisions are right, and it goes on.
- **Damage.** `DamagedXmlNamesTest` changes one bit in each byte of every page that holds names. Every revision answers as before or names the page.
- **Older revisions.** All of these, and the random histories of `CollidingNamesPropertyTest`, compare every revision of the store with a plain tree, after renames, reverts and truncations too.

## Open

- **Case 28 of the search: a valid insert into a full index is refused**, with `HOT structural height requires a resolved child page`, when two full nodes above each other are split at once. The transaction has to be rolled back, and
  the same insert is refused again; nothing that was committed is lost. `main` has the same code. Repaired on `claude/sirix-format-validation-jk2htk` (`595778162`), for the next pull request.
- **Case 29: an insert beside stored index nodes is refused**, also without loss of anything committed. Repaired there (`b7536fa12`), for the next pull request.
- **Case 27: a removed JSON node that comes back with its old key loses its history** (`copyNodeWithKey`, which only a program in Java can call). The repair there (`7968070f1`) refuses a key that a committed revision has
  used. That takes back a promise of the interface, so a maintainer has to agree.
- **`ConditionalWriteRaceTest` can fail on a busy machine** ([above](#tests)). Taking the gate before the delete starts would end that.
- **A failed force in the background can show a read error first.** With `KEEP_OPEN_ASYNC_COMMIT`, a mutation that runs while the force of the commit before it fails can meet bytes that the force has lost. It then fails with
  "Page … cannot be read: Corrupt page reference", and only the rollback, the close or the next commit names the failed commit with `CommitOutcomeUnknownException`. TXN-705 clause 2 allows it, and
  [the known limits](KNOWN_LIMITATIONS.md) tell users to roll back before they judge the error. It is older than this round and no small repair: a failed read is reported in 22 places, optional
  routes decline on exactly that type of exception, and the failure may not be recorded yet, so the read would have to wait for the background part while its writer holds the lock. The way to do it: let the
  mutation, where it marks itself as failed, wait for the background part and report its failure with the read error as suppressed, and change "MAY" in clause 2 to "MUST NOT".
- **Time** was not measured; a quiet machine has to do that.
- **Segment dictionaries with a restore window** cannot be read back ([storage base](STORAGE_BASE.md#segment-dictionaries-with-a-restore-window)); off by default.
- **A timed commit and a cursor that moves.** The timer's commit comes from another thread and puts the cursor back where it stood. If the owner moves it meanwhile outside
  `runLocked`, the move is undone or fails; without a close beside it, 25 of 40 timed writers of the base failed so and 1 of 40 here, and no value came to a wrong place. `beginNodeTrx` and
  [JAPI-104](../spec/JAPI-java-api.md) say so now. A repair is a lock in every move or a commit by the thread of the owner.
- **`DocumentRootHeapEncodingTest#repeatedEncodingReusesScratch…`** counts 5,320 bytes in some runs after other tests in the same JVM: 5 of 8 on the base, 1 of 8 here. The bound stays.
- **A compiled query that runs for the first time after its session has closed** still fails with "session is already closed", with and without the last merge. Only what it has asked before is kept.
- **The result of a descendant step (`=>>`) can be read once.** An embedded caller that reads it a second time finds it empty, and `Query.evaluate` has read it once already. Printed
  answers and bound variables are right. The base does the same.
