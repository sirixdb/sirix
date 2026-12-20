# Reading an old price from Sirix node history

Suppose a shop records a price of 1,200 cents on Monday. On Tuesday
someone corrects it to 1,050. You want to answer “What price did we have
on Wednesday?” Sirix already knows which revisions changed the price.
With **integer history** enabled, the same list also remembers how much
the price was after each edit. The reader can answer from that list
without opening Wednesday's document.

This is an experimental Java feature for repeated lookups of JSON integer
fields by node ID. It is off by default. It requires node history and a
new resource created with the option enabled. Engines that predate the
setting reject the resource. Use a separate test resource when evaluating
it. There is no conversion step for an existing resource.

## Five commits, two identities

Imagine the first price has node ID 5. After someone removes the field,
adding a field named `price` gives it a new ID, say 9. These numbers
illustrate the example. Read the actual IDs from the write cursor.

| Revision | What the writer commits | ID 5 | ID 9 | Price in the document |
| --- | --- | ---: | ---: | ---: |
| 1 | Adds price | 1,200 | absent | 1,200 |
| 2 | Corrects price | 1,050 | absent | 1,050 |
| 3 | Commits without editing price | 1,050 | absent | 1,050 |
| 4 | Removes price | absent | absent | absent |
| 5 | Adds price again | absent | 990 | 990 |

At revision 5, the first history contains `(1, 1200), (2, 1050), (4, deleted)`.
The second contains only `(5, 990)`. For revision 3, pick the last change
at or before 3. That is revision 2, worth 1,050 cents. Zero is a valid
price. Deletion has its own marker.

An ID identifies one node for its lifetime. A field name alone cannot tell
you which node to ask for. The application in this example knows both IDs
and knows their lifetimes do not overlap. If you only know a path, you
still need to resolve the node at the requested revision. This API does
not discover earlier IDs or maintain a mapping from business keys to nodes.

## What commits together

Think of the **revision root** as the table of contents for one committed
version. Opening revision 3 selects the document and index entries that
belong to revision 3. A later commit publishes a new table of contents.
Readers holding the previous one continue to see the old version.

```text
revision 3 root                       revision 5 root
  document   -> price ID 5, 1050        document   -> price ID 9, 990
  node history                           node history
    ID 5 -> 1:1200, 2:1050                 ID 5 -> 1:1200, 2:1050, 4:deleted
                                           ID 9 -> 5:990
```

Name, path, CAS (content and structure), projection and temporal indexes
also start from a revision root. Their page layouts vary. This feature
uses the existing node-key index, `RECORD_TO_REVISIONS`, in slot 2 of
[`RevisionRootPage`](../bundles/sirix-core/src/main/java/io/sirix/page/RevisionRootPage.java).
There is already one place to look up the list for an ID.

1. The JSON writer edits the document and asks
   [`RecordToRevisionsIndex`](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/RecordToRevisionsIndex.java)
   to create or copy the corresponding history entry. Both edits use the
   same storage writer and transaction intent log, where pending edits live.
2. Rolling back discards both edits. Committing publishes both through
   the ordinary Sirix commit path. Two changes to the same field in one
   transaction can have the same revision number. The last change wins.
3. The normal data file, `sirix.data`, holds both trees.
   `sirix.revisions` keeps its existing revision metadata. The index needs
   no extra file, separate commit, refresh callback or recovery procedure.
   Reopening an older revision selects its own history even after a deletion.

## Try it in Java

The example runs with the project's Java 25 setup and `sirix-core` on
the classpath. It creates a temporary database and removes it afterwards.
The read transaction pins revision 5, which sets the latest revision the
reader can answer. Keep it open for the duration of the reads. Create a
new reader for a new transaction and use each reader on one thread.

```java
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.page.pax.CoveringLongHistory;
import io.sirix.service.json.shredder.JsonShredder;
import java.nio.file.Files;

public class PriceHistory {
  public static void main(String[] args) throws Exception {
    var dir = Files.createTempDirectory("price-history-");
    var dbPath = dir.resolve("db");
    Databases.createJsonDatabase(new DatabaseConfiguration(dbPath));
    try (var db = Databases.openJsonDatabase(dbPath)) {
      db.createResource(ResourceConfiguration.newBuilder("prices")
          .storeNodeHistory(true).storeIntegerHistory(true).build());
      try (var session = db.beginResourceSession("prices");
           var writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(
            JsonShredder.createStringReader("{\"price\":1200}"), JsonNodeTrx.Commit.NO);
        writer.moveToDocumentRoot();
        if (!writer.moveToFirstChild()) throw new IllegalStateException();
        long product = writer.getNodeKey();
        if (!writer.moveToFirstChild()) throw new IllegalStateException();
        long original = writer.getNodeKey();
        writer.commit();                            // 1. Price recorded
        writer.moveTo(original);
        writer.setNumberValue(1050);
        writer.commit();                            // 2. Correction
        writer.commit();                            // 3. No change
        writer.moveTo(original);
        writer.remove();
        writer.commit();                            // 4. Price removed
        writer.moveTo(product);
        writer.insertObjectRecordAsFirstChild("price", new NumberValue(990));
        long replacement = writer.getNodeKey();
        writer.commit();                            // 5. New identity

        try (var pin = session.beginStorageEngineReader(5)) {
          var reader = new CoveringLongHistory(pin, 4096);
          reader.prepare(original, replacement);
          for (int rev = 1; rev <= 5; rev++) {
            boolean found = reader.tryRead(replacement, rev)
                || (!reader.deletionConfirmed() && reader.tryRead(original, rev));
            System.out.println(rev + " -> " + (found ? reader.value() : "absent"));
          }
          if (!reader.tryRead(original, 3) || reader.value() != 1050) {
            throw new AssertionError("Unexpected revision 3");
          }
        }
      }
    } finally {
      Databases.removeDatabase(dbPath);
      Files.deleteIfExists(dir);
    }
  }
}
```

Expected output

```text
1 -> 1200
2 -> 1050
3 -> 1050
4 -> absent
5 -> 990
```

Call `value()` only after `tryRead` returns true. A missing node, a deletion
or a nonintegral value yields false. An invalid key, a revision above the
pin or a closed pin is an error. Access checks still apply to snapshots
whose history has been pruned.

There are two reasons to get no price from a newer ID. Before its
creation, keep looking at older IDs. After a confirmed deletion, stop.
For example, if ID 9 is deleted at revision 6, fetching ID 5 again would
waste a disk read. The call to `deletionConfirmed()` uses the result of
the lookup just made. It does no extra I/O and adds no data to the file.
It returns false when an exact document read cannot prove a deletion.

This shortcut is safe here because the shop knows there is only one price
at a time and it knows every ID in newest-first order. Do not apply it to
unrelated or overlapping IDs. Sirix answers for one ID at a time.

## What the reader actually fetches

A page can hold histories for many node IDs. Under sliding snapshots, a
commit may store just the slots that changed. The latest page fragment
might hold yesterday's change to a different price. Reading the same slot
number from an arbitrary fragment would give the wrong answer.

For a one-off read, skip `prepare`. Sirix can resolve the history through
the ordinary index. For repeated reads of known keys, `prepare` groups the
keys by logical page and walks the pinned chain from newest to oldest.
The first definition of a slot wins, including an unsupported entry.
A deletion cannot expose an older value.

Preparation checks older references against their own revision roots.
It reads and decodes pages up front to establish ownership and creation
revisions. It discards the decoded prices. The in-memory directory holds
page references, revision numbers and read-size hints for this pin.
On a miss the reader can fetch the owning fragment, check its checksum,
index type, logical page, revision, slot and node identity, then decode
the record. A size hint cannot override the stored frame length.
Ordinary index lookup handles missing routes, disabled checksum
verification, shared pages and other versioning policies. Corruption
errors still propagate.

For a supported file-channel page the reader now verifies the whole frame,
then decodes just one history. Think of opening a parcel, checking the
packing list and taking out one item. The reader still has to read the
parcel. If the page body is compressed, it expands the body in reusable
scratch memory. It checks the slot directory and reads the requested
record without building a complete in-memory leaf. The scratch memory
is released for reuse even if decoding fails. Other layouts and custom
serializers use the ordinary page reader.

The constructor budget counts retained revision and value arrays, at
12 bytes per event. Map entries, objects, the optional directory and
the database's page cache are separate. A zero budget disables retention
of those arrays. `clearValues()` releases them and preserves routing
metadata. The public counters report retained payload bytes, histories
loaded, direct fragment reads and fallbacks to document reads.
`inlineReads()` counts the subset of direct reads that skipped building
a complete leaf.

## Limits and storage cost

The writer covers fused JSON object fields containing Java `Integer` or
`Long` values. It retains up to 256 events per ID, including repeated
changes in one commit. If the type becomes unsupported or a 257th event
arrives, the entry returns to the ordinary revision list. All revisions
remain available under normal retention rules. This limit applies to
the extra values for one node, independently of the database revision
count. Earlier pins keep their original entries.

Plain lists, missing histories and reverted snapshots use the exact
document reader. If an event's revision was pruned but the requested
snapshot is accessible, the reader can check that snapshot directly.
A request for a pruned snapshot still fails.

The [record specification](../spec/experimental-covering-long-history.md)
defines the wire format. A covered entry uses six bytes of header, plus
one revision and one value per event, before page compression and framing.

| Component | Width for the whole entry |
| --- | --- |
| Revision | 2 bytes through revision 65,535, then 4 |
| Signed price | 2, 4 or 8 bytes, chosen to fit every value in the entry |

For nine small changes the payload is `6 + 9 × (2 + 2) = 42` bytes.
The ordinary nine-revision list uses `5 + 9 × 4 = 41` bytes. With wide
revisions and 64-bit values the covered entry would use 114 bytes. A
single large price widens the entire entry. Ordinary longer lists can
also compress. Physical growth depends on the pages rewritten, compression
and alignment, so the byte formula alone cannot predict database size.

## Measurements on a price history

These local measurements describe one workload. They are exploratory
and do not certify a release performance threshold.

Each database had 1,024 one-day price intervals, 8,193 commits and
9,216 price events. The initial price was 1. In revision `r` after
the first commit, the writer edited day `(r × 811) mod 1024`, normally
setting its price to `r`. In the replacement run the third and sixth
passes deleted each field. The fourth and seventh added it again,
giving 3,072 distinct IDs. For one day the IDs were 5, 5120 and 6144.

Sirix used sliding snapshots. The window is the maximum number of
revisions to restore. The control used normal node history with integer
history disabled. Both kept the documents and the valid-time index.
Reopening each enabled database and comparing every day at every commit
against the expected price or absence checked 25,168,896 answers across
the three runs. All matched, with zero document fallbacks.

| Workload | Window | sirix.data, off and on | sirix.revisions, off and on | Extra allocated space |
| --- | ---: | ---: | ---: | ---: |
| Stable IDs | 3 | 50,724,864 B | 327,680 B | 0 B |
| Stable IDs | 32 | 42,336,256 B | 327,680 B | 0 B |
| Two replacements per day | 32 | 59,113,472 B | 327,680 B | 0 B |

The resource settings grew by 27 bytes. Both data files had the same
length as their controls and the sum of allocated filesystem blocks
did not change. All events fit the narrow encoding. The decoded arrays
for all keys occupied 110,592 bytes per reader, excluding overhead.
The whole Sirix databases still occupied roughly 41–57 MiB. SQLite
stored only the price history in 340–344 KiB. That difference includes
the cost of keeping full Sirix documents, revisions and indexes.

### Random reads after preparation

Each cell gives the median and 99th percentile. Lower is faster.

| Workload | Sirix warm, ns | SQLite warm, ns | Sirix cold, µs | SQLite cold, µs |
| --- | ---: | ---: | ---: | ---: |
| Stable, window 3 | 338 / 589 | 815 / 1,206 | 275 / 578 | 311 / 622 |
| Stable, window 32 | 335 / 623 | 817 / 1,251 | 264 / 517 | 313 / 638 |
| Replacements, window 32 | 443 / 897 | 823 / 1,310 | 295 / 730 | 336 / 645 |

**Sirix had lower warm and cold medians in all three workloads.** The
slowest one percent of cold reads were still more expensive for Sirix
when fields had been replaced. SQLite also started faster. Across
workloads, median Sirix opening took 721–768 ms and client preparation
took 417–622 ms, including 22–144 ms to prepare fragment locations.
SQLite took about 0.8–1.0 ms to open and 2.8–4.1 ms to prepare.
The clients have different startup work. The Sirix client reads the
current document, builds a sorted interval table, binds known IDs and
opens the pin. The SQLite client prepares a statement.

For each query the client resolved the day and the commit timestamp.
Sirix used the interval table and the pinned revision index. When an ID
had been replaced, the client in this baseline tried the known IDs
newest first until it found a price. It did not yet stop after a
confirmed deletion. That explains why the replacement tail matters.
Of 45 Sirix reads above 640 µs in this workload, 44 returned no price.
SQLite used a native prepared statement on a `WITHOUT ROWID` table
keyed by `(vf, ts)`. A SQL NULL represented a deletion.

```sql
SELECT price FROM hist WHERE vf = ? AND ts <= ? ORDER BY ts DESC LIMIT 1
```

- The Linux run used GraalVM JDK 25 in JVM mode with three active
  processors and a 768 MiB maximum heap. Sirix used the file-channel
  backend with the revision-root window and compact revision index enabled.
- Both clients stayed open. Sirix allowed 32 MiB for decoded history
  arrays. SQLite used a 32 MiB page cache with memory mapping disabled.
- Three runs used 48 batches of 4,096 random reads each. Warm numbers
  are medians of batch percentiles from the last eight batches of each
  run. They exclude the initial population of the cache.
- Cold means **data cold after preparation**. Between requests the
  clients discarded values or cached pages and the harness evicted
  database files from the OS cache. It verified zero resident file
  pages before each read and positive physical read bytes afterwards.
  The pin, routing metadata and prepared statement stayed live.
- Cold results pool 600 paired requests per run, seeds 901716 through
  901718, balancing the order of the two engines. This measures a
  point lookup with known intervals and IDs. It does not time path
  discovery or an arbitrary bitemporal query.

## Checks in the repository

- [CoveringLongHistoryTest](../bundles/sirix-core/src/test/java/io/sirix/page/pax/CoveringLongHistoryTest.java)
  compares results to document reads across four versioning policies
  and two file backends. It exercises rollback, concurrent commits,
  reopening, replacement, reverts, cache limits and distinct fragments.
- [SparseRevisionHistoryTest](../bundles/sirix-core/src/test/java/io/sirix/io/SparseRevisionHistoryTest.java)
  prunes the revision that changed a price and reads the price from a
  later retained snapshot. Reading the pruned revision itself fails.
- [IntegerHistoryEncodingTest](../bundles/sirix-core/src/test/java/io/sirix/node/IntegerHistoryEncodingTest.java)
  checks exact bytes, signed boundaries, invalid records, ordinary lists
  and the transition at 257 events.
- [IntegerHistoryContractTest](../bundles/sirix-core/src/test/java/io/sirix/page/pax/IntegerHistoryContractTest.java)
  derives expected snapshots from the edits alone, including replacing
  a container and crossing the 256-event limit.
- [IntegerHistoryAddressTest](../bundles/sirix-core/src/test/java/io/sirix/page/pax/IntegerHistoryAddressTest.java)
  checks that invalid fragment links stop preparation before another read.
- [IntegerHistoryLeafTest](../bundles/sirix-core/src/test/java/io/sirix/page/IntegerHistoryLeafTest.java)
  checks page identity, codec compatibility, malformed inputs and scratch
  reuse on both successful and failed reads.
- [IntegerHistoryDeletionTest](../bundles/sirix-core/src/test/java/io/sirix/page/pax/IntegerHistoryDeletionTest.java)
  checks which of three successive IDs ends a lookup at each of seven
  commits, with and without preparation or a decoded history cache.
