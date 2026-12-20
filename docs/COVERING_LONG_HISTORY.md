# Looking up a price as it was recorded in the past

Suppose a shop advertised a price of $12.00 for Saturday. On Monday,
someone discovered that Saturday’s price should have been $10.50 and
corrected the record. A customer asks for the corrected Saturday price.
An auditor asks what the system **showed on Sunday** about Saturday.

Both answers matter. SirixDB keeps the earlier versions, so the shop can
answer both questions. This guide explains an experimental Java feature
that makes repeated lookups of selected whole numbers cheaper.

**The short version.** SirixDB already records when a value changed. For
the numbers you choose, `CoveringLongHistory` keeps a separate file with
the actual values beside those changes. Once the file is ready, one small
read can answer a question that would otherwise require finding the old
document page too. You pay for the file, the time to build it and the
work to keep it current. Existing applications do nothing extra.

## Follow one price through five revisions

A **revision** is a numbered snapshot saved by a commit. A **node key** is
the identifier SirixDB assigns to one item in a document. Editing a number
can keep its key. Deleting a field and creating another field with the
same name can give it a different key.

Here the shop stores prices in cents to avoid rounding. A and B label two
different keys. The reader learns the actual key numbers from SirixDB.

| Revision | What the shop did | What a reader sees | What goes into the file |
| --- | --- | --- | --- |
| 1 | Recorded Saturday’s price | $12.00 | A changed to 1200 |
| 2 | Corrected the price | $10.50 | A changed to 1050 |
| 3 | Committed without changing the price | $10.50 | No new price entry |
| 4 | Removed the price | No price | A was deleted |
| 5 | Added a price under the same name | $9.90 | B was created with 990 |

To answer the question for revision 3, find the last change at or before
3. That is revision 2, so the answer is 1050. At revision 4 the last
change is a deletion. Going back one more step would incorrectly bring
the old price back. At revision 5, looking up A alone still reports that
it is absent. The application must also know B.

A price of zero is a real price. The Java method `tryRead` returns a
boolean so that a free product and a missing price remain distinct.

### Where the two dates come in

The date the price applies to is its **valid time**. The date the system
learned something is its **transaction time**. Asking about both is a
**bitemporal query**. For the shop, the steps are as follows.

1. Find the price record whose date range includes Saturday. An application
   can use a valid-time index for this step.
2. Select the revision the system had reached by the end of Sunday.
   For a timestamp, use the session’s revision lookup with the appropriate
   upper bound.
3. Look up the selected record’s numeric key at that revision. This last
   step is what the covering index accelerates.

The Java example below starts at step 3. It already knows which price is
of interest and uses revision numbers directly. The index does not search
by field name, discover replacements or convert a date into a revision.

## Why keep a second copy?

A normal history lookup can find a list like `[1, 2, 4]` for key A. That
list tells you **when** to look. To learn **what** the value was, the
reader may then fetch and decode part of the old document. The second
read can only begin once the reader knows where to look.

The optional file contains enough information to answer the lookup itself.
Database engineers call this a **covering index**. The same question now
has a shorter path when the complete history fits.

```text
Question                         What was A at revision 3?

History of A                     1            2             4
Stored value in cents           1200         1050         deleted
                                               ↑
                                  last change no later than 3
```

A **block** is a 4 KiB piece of the file. The index groups keys in the
order supplied by the caller. If A and B share a block, reading B and
then A can reuse the same data. The reader loads a block only when
needed and can keep it in memory for later requests.

## How much space does it take?

Count the **distinct keys** you select, including old and replacement
keys. Divide by 30 and round up to get the block count. The list must
contain at least one key. The highest key number does not affect the size.

| Item | Logical size in bytes |
| --- | ---: |
| Completed mutable file | 4,096 × blocks |
| Extra information added when sealing | 4 × blocks + 32 |
| Complete sealed file | **4,100 × blocks + 32** |

For example, 30 keys take 4,132 bytes sealed. Key 31 starts a second
block, bringing the total to 8,232 bytes. A million selected keys need
about 130 MiB. A filesystem can reserve more space by rounding up to its
own allocation unit. These numbers exclude the source database and memory.

The following measurements used 1,024 price records and 8,193 revisions.
The storage policy kept up to 3 or 32 page fragments for reconstruction.
That number is called the *window* below. It does not limit the number of
committed revisions.

| Workload | Selected keys | Sirix database alone | Extra sealed file | Added space |
| --- | ---: | ---: | ---: | ---: |
| Stable keys, window 3 | 1,024 | 48.69 MiB | 143,532 bytes | 0.28% |
| Stable keys, window 32 | 1,024 | 40.69 MiB | 143,532 bytes | 0.34% |
| Delete and recreate twice, window 32 | 3,072 | 56.69 MiB | 422,332 bytes | 0.71% |

The percentages use logical file lengths and depend on the original
database size. The third workload had three identities per price.
It needed more space because it covered more keys. The filesystem
allocated 144 KiB for each stable file and 416 KiB for the third file.

### Is that a lot?

For short histories, yes. The percentage of the whole database hides the
cost per value. A group of 30 keys with one change each uses only 360
bytes of its 4,096-byte block for changes. The first key alone still
needs a whole block. A large set averages about 137 bytes per selected
key even if each key changed only once.

We counted the entries in the files above. Each workload stored exactly
9,216 changes, including deletions. At 12 bytes each, the entries need
108 KiB in total.

| Workload | Changes per key | File bytes per change | Share of file occupied by changes |
| --- | ---: | ---: | ---: |
| Stable keys | 9 | 15.6 | 77% |
| Delete and recreate twice | 2, 3 or 4 | 45.8 | 26% |

For scale, the SQLite files holding just the benchmark price histories
were 340 KiB and 344 KiB respectively. The second covering file alone
exceeded the corresponding SQLite file. The Sirix database also retains
the versioned documents and other indexes. The percentages above describe
only the extra cost of enabling this feature on those Sirix databases.

The fixed layout makes a key easy to locate and lets a growing history
reuse space without moving its neighbours. A future **sealed** layout
could pack as many related histories as fit in each block. Grouping the
three keys per price together would fit 35 prices per block in this
example. That would take 30 blocks, about 120 KiB before any additional
directory needed to find each group. This estimate assumes the current
8-byte header, 2-byte offsets, 12-byte entries and checksum trailer.
The current implementation uses fixed groups of 30 keys throughout.

**More changes do not grow the file indefinitely.** A block has space
for 335 change entries shared by up to 30 keys. If the next key’s entire
history cannot fit, that key uses the ordinary reader. A shorter history
after it may still fit. A heavily edited key can therefore lose acceleration
without losing any history in SirixDB.

The memory limit passed to `reader` is separate. It caps cached block
payloads in 4 KiB steps. A smaller budget disables block reads. The
ordered and sorted key arrays, key positions, checksums, cache bookkeeping,
reader scratch space and Java object overhead also consume memory.

## When to use it

It is a good candidate for a long-running application that repeatedly
asks about historical integer values and already knows their keys. Prices
in cents, counts and meter readings are examples. Measure the real key
distribution and how often the values change.

For a one-off query, start with ordinary reads. A new covering file must
inspect the history and verify the underlying data. It can cost more to
build the file than to answer a few questions directly. The same applies
if most histories are too long to fit, frequently change type, or the
application constantly needs new keys.

## Try it in Java

The example uses the Sirix core library and a temporary JSON database.
It discovers both keys from the writer, builds a file, asks about the
five revisions, closes the file, then opens it again to check revision 3.
It deletes its own temporary data when finished.

A **pin** is a read-only view fixed at a revision. The pin at revision 5
lets this reader ask about revisions up to and including 5. Keep it open
for the lifetime of the reader. Each thread needs its own reader.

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
    var file = dir.resolve("prices.cover");
    Databases.createJsonDatabase(new DatabaseConfiguration(dbPath));
    try (var db = Databases.openJsonDatabase(dbPath)) {
      db.createResource(ResourceConfiguration.newBuilder("prices")
          .storeNodeHistory(true).build());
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

        try (var pin = session.beginStorageEngineReader(5);
             var index = new CoveringLongHistory(file, 8192, original, replacement)) {
          index.refresh(pin);
          var reader = index.reader(pin, 4096);
          for (int rev = 1; rev <= 5; rev++) {
            boolean found = reader.tryRead(replacement, rev)
                || reader.tryRead(original, rev);
            System.out.println(rev + " -> " + (found ? reader.value() : "absent"));
          }
          index.seal(pin);
        }
        try (var pin = session.beginStorageEngineReader(5);
             var saved = CoveringLongHistory.open(pin, file, 8192, original, replacement)) {
          var reader = saved.reader(pin, 4096);
          if (!reader.tryRead(original, 3) || reader.value() != 1050) {
            throw new AssertionError("Unexpected revision 3");
          }
        }
      }
    } finally {
      Files.deleteIfExists(file);
      Databases.removeDatabase(dbPath);
      Files.deleteIfExists(dir);
    }
  }
}
```

Expected output, apart from library logging, is

```text
1 -> 1200
2 -> 1050
3 -> 1050
4 -> absent
5 -> 990
```

The example tries B first because it knows A and B never coexist. If an
application allows overlapping records, its own selection rules must decide
which one applies. Call `value()` only after a successful `tryRead`.
A missing or noninteger value returns `false`. A closed pin, invalid key
or inaccessible revision is an error.

## Build, refresh and reopen

- **Build.** Choose a new private path and a file budget in bytes. Enable
  node history and checksum verification. The builder supports committed JSON
  snapshots on file-channel and memory-mapped storage. The normal Sirix
  database files stay unchanged.
- **Refresh.** Pass a new committed pin after an edit. On adjacent commits
  the builder checks which history pages changed, reuses verified entries
  and writes only blocks whose bytes changed. The return value counts
  written blocks. Zero can mean no change or that acceleration is unavailable.
  Inspect `blocksRead()` and `fallbacks()` on the reader for actual use.
- **Keep reads consistent.** The index can also be registered with
  `addPostCommitHook`. Delivery is asynchronous and best effort. A reader
  for a newer revision uses ordinary reads until an appropriate snapshot is
  available. A missed revision causes a rebuild on the next refresh. Create
  a new reader after refreshing to use the new snapshot.
- **Seal.** Stop updating the index before calling `seal(pin)`. Sealing
  makes that file read-only through this API and writes the information
  needed to reopen it. Leave enough room for the trailer. A mutable file
  closed without sealing must be rebuilt.
- **Reopen.** Supply the same committed history and the same keys in the
  same order. Reopening checks the resource identity, document and history
  roots, ordered keys, checksum table and metadata for every revision.
  It reads this metadata in batches. A longer history increases open time.
  An incompatible or incomplete snapshot fails to open. Rebuild at a new
  path or use the ordinary reader.
- **Retire.** Closing releases the file handle. The caller owns deletion.
  A sealed file remains a copy of historical application data even after
  source data changes. Apply database-grade access, backup, erasure and
  retention controls to every copy. Keep the file in a trusted directory.
  The integrity checks cannot authenticate an untrusted file.

## How Sirix checks the answer

For readers who want the implementation details, a page number describes
a range of keys. Several versions of that page can exist. The number
alone cannot identify the correct bytes.

1. Read the selected key’s list of changes from `RECORD_TO_REVISIONS`.
   This requires complete node history. The builder uses the document
   tree of **each change’s own revision** to find the stored page.
2. Verify the page checksum, document index, logical page number, occupied
   slot and node identity. A newly allocated page can have an earlier
   revision in its header. For an integer, the record’s last modification
   must match the change. A deletion requires a stored deletion record
   on a page of that revision. An empty slot proves neither.
3. Store the complete verified list or omit it. The current fast path
   handles supported whole-number fields in JSON objects. An unsupported
   representation, a type change or the special minimum signed long value
   can force ordinary reads for the entire key. The reader still returns
   the exact result for the requested snapshot.
4. At lookup, check access to the requested revision. Verify each block
   when loading it, then use binary search to find the last applicable
   change. Check access to that event when it differs from the requested
   revision. If the source event was pruned, the requested snapshot may
   still have the value. Ask the ordinary reader.
5. A mismatched snapshot, damaged block, missing key or reverted timeline
   can also require the ordinary reader. A database checksum failure during
   construction remains an error. The covering file is disposable and
   does not replace checking the database itself.

Each block has an 8-byte header and thirty 2-byte end offsets. Each change
takes 12 bytes, with a 4-byte signed revision and an 8-byte value. A
negative **revision** encodes a deletion. The value itself can be negative.
The trailer adds a CRC32C checksum per block and a 32-byte SHA-256 digest
binding the checksums to the input history and ordered keys.

## What the measurements mean

These are exploratory measurements on one machine. They answer a narrow
question. Once each engine is open and the relevant keys and time ranges
are known, how long does a random historical price lookup take?

The test used 1,024 daily intervals and 8,193 committed revisions.
The application selected a day and a transaction timestamp. Sirix mapped
the timestamp to a revision and tried the known keys for that day.
SQLite 3.45.1 used a prepared query against a table organized by day
and transaction timestamp, with no separate row ID.

```sql
SELECT price FROM hist WHERE vf = ? AND ts <= ? ORDER BY ts DESC LIMIT 1
```

**Cold** means the data files had to be read from storage. The processes,
metadata and prepared queries were already available. **Warm** means both
readers had served many queries. The median is the middle response time.
The 99th percentile (p99) is the time within which 99 out of 100 queries
finished. Lower is better in both columns.

| Workload | Engine | Cold median / p99 (µs) | Warm median / p99 (ns) |
| --- | --- | ---: | ---: |
| Stable, window 3 | Sirix with sealed index | 225 / 416 | 445 / 703 |
| | SQLite | 292 / 625 | 815 / 1,181 |
| Stable, window 32 | Sirix with sealed index | 201 / 407 | 447 / 697 |
| | SQLite | 233 / 586 | 816 / 1,233 |
| Delete and recreate, window 32 | Sirix with sealed index | 205 / 418 | 658 / 1,050 |
| | SQLite | 282 / 612 | 821 / 1,161 |

A microsecond (µs) is 1,000 nanoseconds (ns). For each workload, three
fresh processes per engine each ran 600 paired cold requests with balanced
order. We cleared reader caches, asked Linux to evict the files, checked
that no file pages were resident and confirmed physical reads. Median
data read was 4 KiB for Sirix and 8 KiB for SQLite. Each engine had a
32 MiB cache budget for data. Warm results are the medians of batch
percentiles from the last 8 of 48 batches of 4,096 requests in each run.

**Startup changes the result.** SQLite was faster in the first batch of
every workload. Opening and preparing took a median of about 3.8 ms for
SQLite and 1.16 seconds for Sirix in this setup. Building the covering
file from existing history took about 0.9 to 2.7 seconds in separate
runs. Reopening an existing file avoids that build. Reopening still has
to check the history and took about 21 ms in the comparison runs.

**Updates also cost work.** Replaying 8,192 individual changes per
workload wrote one block per refresh. Median explicit refresh times
ranged from 0.31 to 0.67 ms, excluding the commit and opening the pin.
After reopening, all 25,168,896 price lookups across the three workloads
matched the expected answers. None needed the ordinary reader. A workload
with longer lists or unknown keys can behave very differently.

These measurements describe this example. They are separate from CI
performance gates. For an application, measure startup, refreshes,
fallback counts, total storage and the request distribution together.

## Further reading

- [Executable tests](../bundles/sirix-core/src/test/java/io/sirix/page/pax/CoveringLongHistoryTest.java)
- [CoveringLongHistory implementation](../bundles/sirix-core/src/main/java/io/sirix/page/pax/CoveringLongHistory.java)
- [Behavior and acceptance checks](../spec/experimental-covering-long-history.md)
- [SirixDB architecture and the two time dimensions](ARCHITECTURE.md)
