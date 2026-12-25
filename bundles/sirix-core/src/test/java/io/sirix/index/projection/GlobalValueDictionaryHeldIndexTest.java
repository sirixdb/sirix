/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.projection;

import io.sirix.access.DatabaseType;
import io.sirix.access.Databases;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineWriter;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.node.ValueDictionaryHeaderNode;
import io.sirix.page.NamePage;
import io.sirix.settings.VersioningType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-307 and FMT-308 for the lookup entries a write transaction holds back: what a reader is told
 * meanwhile, when they are written, and how much memory they may take.
 */
@Isolated
final class GlobalValueDictionaryHeldIndexTest {

  private static final long AMPLE = 64L << 20;
  private static final long KIB = 1L << 10;
  private static final long MIB = 1L << 20;

  @TempDir
  Path temporary;

  private Database<JsonResourceSession> database;
  private JsonResourceSession session;
  private JsonNodeTrx transaction;
  private StorageEngineWriter writer;

  @BeforeEach
  void setUp() {
    final Path path = temporary.resolve("db");
    DictionaryFixture.create(path, VersioningType.SLIDING_SNAPSHOT);
    database = Databases.openJsonDatabase(path);
    session = database.beginResourceSession(DictionaryFixture.RESOURCE);
    transaction = session.beginNodeTrx(Integer.MAX_VALUE, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH);
    transaction.insertArrayAsFirstChild();
    writer = transaction.getStorageEngineWriter();
  }

  @AfterEach
  void tearDown() {
    transaction.rollback();
    transaction.close();
    session.close();
    database.close();
    Databases.getGlobalBufferManager().clearAllCaches();
  }

  @Test
  @DisplayName("FMT-307: while entries are held every lookup is unknown, and the ids are readable")
  void heldEntriesAreUnknownToReaders() {
    final ValueDictionaryHeaderNode stored = store("old", 100);
    final long key = stored.getNodeKey();
    final GlobalValueDictionaryHeldIndex held = new GlobalValueDictionaryHeldIndex(0, stored, AMPLE);

    append(held, "new", 0, 50);

    assertEquals(50, held.heldEntries());
    assertEquals(150, header(key).getEntryCount());
    assertFalse(header(key).supportsValueProbe());
    assertEquals(GlobalValueDictionary.ID_UNKNOWN, probe(key, value("old", 3)), "known before, but not provable now");
    assertEquals(GlobalValueDictionary.ID_UNKNOWN, probe(key, value("new", 3)));
    assertEquals(GlobalValueDictionary.ID_UNKNOWN, probe(key, "nowhere"), "a wrong absent would hide a row");
    assertEquals(value("new", 49), GlobalValueDictionary.value(key, 150, writer));
  }

  @Test
  @DisplayName("FMT-308: the transaction finds held values itself and older ones through the last complete index")
  void theTransactionFindsHeldAndOlderValues() {
    final ValueDictionaryHeaderNode stored = store("old", 100);
    final GlobalValueDictionaryHeldIndex held = new GlobalValueDictionaryHeldIndex(0, stored, AMPLE);
    assertEquals(0, find(held, value("new", 0)), "nothing is held yet");
    assertEquals(0, held.heldEntries());

    append(held, "new", 0, 50);
    append(held, "new", 50, 30);

    assertEquals(101, find(held, value("new", 0)));
    assertEquals(180, find(held, value("new", 79)));
    assertEquals(0, find(held, value("old", 7)), "an older value is not held");
    assertEquals(8, probeIndexed(held, value("old", 7)));
    assertEquals(GlobalValueDictionary.ID_ABSENT, probeIndexed(held, value("new", 0)));
  }

  @Test
  @DisplayName("FMT-307: values stored in value order stay provable while later ones are held, the others are unknown")
  void anOrderedDictionaryKeepsAnsweringForItsOwnValues() {
    final GlobalValueDictionaryWriter ordered = new GlobalValueDictionaryWriter(0, AMPLE);
    ordered.markRankOrdered();
    for (int value = 0; value < 300; value++) {
      intern(ordered, "ordered-" + (1_000 + value));
    }
    final long key = ordered.flush(writer.getNamePage(writer.getActualRevisionRootPage()),
        GlobalValueDictionary.databaseTypeOf(writer), writer, writer.getLog());
    final GlobalValueDictionaryHeldIndex held = new GlobalValueDictionaryHeldIndex(0, header(key), AMPLE);

    append(held, "new", 0, 50);

    assertEquals(8, probe(key, "ordered-1007"));
    assertEquals(GlobalValueDictionary.ID_UNKNOWN, probe(key, value("new", 0)));
    assertEquals(GlobalValueDictionary.ID_UNKNOWN, probe(key, "nowhere"));
    assertEquals(GlobalValueDictionary.ID_ABSENT, probeIndexed(held, value("new", 0)));

    held.complete(writer);

    assertEquals(300, header(key).getOrderedPrefixCount());
    assertEquals(1, probe(key, "ordered-1000"));
    assertEquals(300, probe(key, "ordered-1299"));
    assertComplete(key, "new", 50, 300);
  }

  @Test
  @DisplayName("FMT-308: completing adds every held entry, and the next flush starts from the new index")
  void completingAddsEveryHeldEntry() {
    final ValueDictionaryHeaderNode stored = store("old", 100);
    final long key = stored.getNodeKey();
    final GlobalValueDictionaryHeldIndex held = new GlobalValueDictionaryHeldIndex(0, stored, AMPLE);
    append(held, "new", 0, 50);

    held.complete(writer);

    assertEquals(0, held.heldEntries());
    assertComplete(key, "old", 100, 0);
    assertComplete(key, "new", 50, 100);
    assertEquals(101, probeIndexed(held, value("new", 0)), "the older values now include the first batch");

    append(held, "later", 0, 20);
    assertEquals(151, find(held, value("later", 0)));
    held.complete(writer);
    assertComplete(key, "old", 100, 0);
    assertComplete(key, "new", 50, 100);
    assertComplete(key, "later", 20, 150);
    held.complete(writer);
    assertEquals(170, header(key).getEntryCount(), "completing again changes nothing");
  }

  @Test
  @DisplayName("FMT-308: a failed pass makes the transaction rollback-only")
  void aFailedPassMakesTheTransactionRollbackOnly() {
    final GlobalValueDictionaryHeldIndex held =
        new GlobalValueDictionaryHeldIndex(0, withUnreadableLookup(store("old", 100)), AMPLE);
    append(held, "new", 0, 50);

    assertThrows(RuntimeException.class, () -> held.complete(writer));

    assertThrows(RuntimeException.class, transaction::commit);
  }

  @Test
  @DisplayName("FMT-308: a failed pass of a flush above the budget makes the transaction rollback-only")
  void aFailedImmediatePassMakesTheTransactionRollbackOnly() {
    final GlobalValueDictionaryHeldIndex held =
        new GlobalValueDictionaryHeldIndex(0, withUnreadableLookup(store("old", 100)), 2 * MIB);

    assertThrows(RuntimeException.class, () -> appendLarge(held, 0, 500, 4 * KIB));

    assertThrows(RuntimeException.class, transaction::commit);
  }

  @Test
  @DisplayName("FMT-308: a bucket takes 128 values in one record, and passes that crowd it further lose none")
  void aBucketIsWrittenOncePerPassUntilItIsFull() {
    final int values = 300;
    final GlobalValueDictionaryWriter generation = new GlobalValueDictionaryWriter(0, AMPLE);
    generation.markDecodeOnly();
    for (int value = 0; value < values; value++) {
      intern(generation, value("crowd", value));
    }
    final NamePage namePage = writer.getNamePage(writer.getActualRevisionRootPage());
    final ValueDictionaryHeaderNode stored =
        header(generation.flush(namePage, DatabaseType.JSON, writer, writer.getLog()));
    long root = 0L;
    int added = 0;
    for (final int until : new int[] {128, 228, values}) {
      final long before = lastRecordKey(namePage);
      root = GlobalValueDictionaryRadix.appendLookup(root, stored.getReverseRootKey(), values,
          new SameBucket(generation, added, until), namePage, DatabaseType.JSON, writer, writer.getLog());
      if (added == 0) {
        assertEquals(4, lastRecordKey(namePage) - before, "one bucket and the three nodes above it");
      }
      added = until;
      for (int value = 0; value < values; value++) {
        assertEquals(value < added
            ? value + 1
            : GlobalValueDictionary.ID_ABSENT, probeSameBucket(root, stored, value("crowd", value)));
      }
    }
  }

  @Test
  @DisplayName("FMT-307: values whose hashes are all equal are told apart by their bytes")
  void valuesWithEqualHashesKeepTheirIds() {
    final int values = 300;
    final GlobalValueDictionaryWriter generation = new GlobalValueDictionaryWriter(0, AMPLE);
    generation.markDecodeOnly();
    for (int value = 0; value < values; value++) {
      intern(generation, value("equal", value));
    }
    final NamePage namePage = writer.getNamePage(writer.getActualRevisionRootPage());
    final ValueDictionaryHeaderNode stored =
        header(generation.flush(namePage, DatabaseType.JSON, writer, writer.getLog()));
    final long root = GlobalValueDictionaryRadix.appendLookup(0L, stored.getReverseRootKey(), values,
        new EqualHashes(values), namePage, DatabaseType.JSON, writer, writer.getLog());

    for (int value = 0; value < values; value++) {
      assertEquals(value + 1, probeEqualHashes(root, stored, value("equal", value)));
    }
    assertEquals(GlobalValueDictionary.ID_ABSENT, probeEqualHashes(root, stored, "nowhere"));
  }

  private int probeEqualHashes(final long root, final ValueDictionaryHeaderNode stored, final String value) {
    final byte[] utf8 = utf8(value);
    return GlobalValueDictionaryRadix.probe(root, stored.getReverseRootKey(), stored.getEntryCount(), SameBucket.HASH,
        SameBucket.HASH, utf8, 0, utf8.length, writer.getNamePage(writer.getActualRevisionRootPage()),
        DatabaseType.JSON, writer).id();
  }

  /**
   * Ids {@code count} down to 1, all with the same primary AND secondary hash, so only the stored
   * bytes tell them apart. The highest id comes first, so every later one is compared with it.
   */
  private record EqualHashes(int count) implements GlobalValueDictionaryRadix.LookupEntries {
    @Override
    public int size() {
      return count;
    }

    @Override
    public long hashAt(final int index) {
      return SameBucket.HASH;
    }

    @Override
    public long secondaryHashAt(final int index) {
      return SameBucket.HASH;
    }

    @Override
    public int idAt(final int index) {
      return count - index;
    }
  }

  /** Entries {@code from + 1} to {@code to} of a generation, all with the same primary hash. */
  private record SameBucket(GlobalValueDictionaryWriter generation, int from,
      int to) implements GlobalValueDictionaryRadix.LookupEntries {
    private static final long HASH = 0x0102_0304_0506_0708L;

    @Override
    public int size() {
      return to - from;
    }

    @Override
    public long hashAt(final int index) {
      return HASH;
    }

    @Override
    public long secondaryHashAt(final int index) {
      return generation.secondaryHashAt(idAt(index));
    }

    @Override
    public int idAt(final int index) {
      return from + index + 1;
    }
  }

  private int probeSameBucket(final long root, final ValueDictionaryHeaderNode stored, final String value) {
    final byte[] utf8 = utf8(value);
    return GlobalValueDictionaryRadix.probe(root, stored.getReverseRootKey(), stored.getEntryCount(), SameBucket.HASH,
        GlobalValueDictionary.secondaryValueHash(utf8, 0, utf8.length), utf8, 0, utf8.length,
        writer.getNamePage(writer.getActualRevisionRootPage()), DatabaseType.JSON, writer).id();
  }

  private static long lastRecordKey(final NamePage namePage) {
    return namePage.getMaxNodeKey(NamePage.projectionValueDictionaryOffset(DatabaseType.JSON));
  }

  private NamePage namePage() {
    return writer.getNamePage(writer.getActualRevisionRootPage());
  }

  /**
   * Every dictionary record key reserved since {@code before} resolves to a stored record. The oracle
   * is the store itself: a pass that over-estimates its plan would leave a reserved key with nothing
   * behind it, and FMT-307 clause 2 lets no addressable key stay empty.
   */
  private void assertEveryKeySince(final long before) {
    final NamePage namePage = namePage();
    final long after = lastRecordKey(namePage);
    assertTrue(after > before, "a pass that adds entries reserves keys");
    for (long key = before + GlobalValueDictionary.PERSISTENT_RECORD_STRIDE; key <= after; key +=
        GlobalValueDictionary.PERSISTENT_RECORD_STRIDE) {
      assertNotNull(namePage.getProjectionValueDictionaryRecord(key, DatabaseType.JSON, writer),
          "the pass reserved key " + key + " and wrote no record under it");
    }
  }

  @Test
  @DisplayName("FMT-308: every record key a lookup pass reserves holds a record, whatever shape it writes")
  void everyKeyAPassReservesHoldsARecord() {
    final NamePage namePage = namePage();

    // A pass that extends an index which already has buckets and the nodes above them.
    final ValueDictionaryHeaderNode stored = store("old", 300);
    final GlobalValueDictionaryHeldIndex held = new GlobalValueDictionaryHeldIndex(0, stored, AMPLE);
    append(held, "new", 0, 300);
    final long beforeExtend = lastRecordKey(namePage);
    held.complete(writer);
    assertEveryKeySince(beforeExtend);
    assertComplete(stored.getNodeKey(), "new", 300, 300);

    // A bucket crowded past the 128 entries one record holds, which moves it into a secondary tree.
    final int values = 300;
    final GlobalValueDictionaryWriter crowd = new GlobalValueDictionaryWriter(0, AMPLE);
    crowd.markDecodeOnly();
    for (int value = 0; value < values; value++) {
      intern(crowd, value("crowd", value));
    }
    final ValueDictionaryHeaderNode crowded = header(crowd.flush(namePage, DatabaseType.JSON, writer, writer.getLog()));
    long root = 0L;
    int added = 0;
    for (final int until : new int[] {128, 228, values}) {
      final long beforeSlice = lastRecordKey(namePage);
      root = GlobalValueDictionaryRadix.appendLookup(root, crowded.getReverseRootKey(), values,
          new SameBucket(crowd, added, until), namePage, DatabaseType.JSON, writer, writer.getLog());
      assertEveryKeySince(beforeSlice);
      added = until;
    }
    assertEquals(values, probeSameBucket(root, crowded, value("crowd", values - 1)));

    // Values whose primary and secondary hash are equal, which the collision tree tells apart.
    final long beforeEqual = lastRecordKey(namePage);
    final long equalRoot = GlobalValueDictionaryRadix.appendLookup(0L, crowded.getReverseRootKey(), values,
        new EqualHashes(values), namePage, DatabaseType.JSON, writer, writer.getLog());
    assertEveryKeySince(beforeEqual);
    assertEquals(1, probeEqualHashes(equalRoot, crowded, value("crowd", 0)));
  }

  @Test
  @DisplayName("FMT-308: completing after a flush that was indexed at once runs no pass")
  void completingAnEmptyFrontRunsNoPass() {
    final ValueDictionaryHeaderNode stored = store("old", 100);
    final long key = stored.getNodeKey();
    final GlobalValueDictionaryHeldIndex held = new GlobalValueDictionaryHeldIndex(0, stored, 2 * MIB);
    appendLarge(held, 0, 500, 4 * KIB);
    assertEquals(0, held.heldEntries(), "the flush was indexed at once, so nothing is held");
    final ValueDictionaryHeaderNode indexed = held.indexed();
    final long before = lastRecordKey(namePage());

    held.complete(writer);

    assertSame(indexed, held.indexed(), "an empty front has no entry to add and no header to rewrite");
    assertEquals(before, lastRecordKey(namePage()), "and reserves no record key");
    assertEquals(0, held.heldEntries());

    append(held, "later", 0, 10);
    assertEquals(601, find(held, value("later", 0)), "the dropped front is replaced by the next flush");
    held.complete(writer);
    assertComplete(key, "later", 10, 600);
  }

  @Test
  @DisplayName("FMT-308: a flush indexed at once is an early pass too, so the next one holds under the doubled budget")
  void aFlushIndexedAtOnceDoublesTheBudget() {
    final ValueDictionaryHeaderNode stored = store("old", 1);
    final long key = stored.getNodeKey();
    final GlobalValueDictionaryHeldIndex held = new GlobalValueDictionaryHeldIndex(0, stored, 96 * MIB);
    assertEquals(16 * MIB, held.budgetBytes());

    // 96 values of 128 KiB are 12 MiB: above what a 16 MiB front can hold beside its table, below
    // what a 32 MiB one can.
    appendLarge(held, 0, 96, 128 * KIB);
    assertEquals(0, held.heldEntries(), "the first flush is indexed at once");
    assertEquals(16 * MIB, held.budgetBytes(), "a pass that held nothing has not doubled it yet");

    appendLarge(held, 1, 96, 128 * KIB);

    assertEquals(32 * MIB, held.budgetBytes(), "the flush indexed at once was an early pass");
    assertEquals(96, held.heldEntries(), "and the same size is held under the doubled budget");

    held.complete(writer);
    assertEquals(193, header(key).getEntryCount());
    for (int batch = 0; batch < 2; batch++) {
      assertEquals(2 + batch * 96, probe(key, large(batch, 0, 128 * KIB)));
      assertEquals(1 + (batch + 1) * 96, probe(key, large(batch, 95, 128 * KIB)));
    }
  }

  /** The dictionary with a lookup root that names its value index, as a damaged store would. */
  private static ValueDictionaryHeaderNode withUnreadableLookup(final ValueDictionaryHeaderNode header) {
    return new ValueDictionaryHeaderNode(header.getNodeKey(), header.getVersion(), header.getEntryCount(),
        header.getReverseRootKey(), header.getReverseRootKey(), header.getGeneration(), header.getOrderedPrefixCount());
  }

  @Test
  @DisplayName("FMT-308: the first pass may hold 16 MiB, each early pass doubles that, half the column budget is the cap")
  void theBudgetDoublesUpToHalfOfTheColumnBudget() {
    final ValueDictionaryHeaderNode stored = store("old", 1);
    final GlobalValueDictionaryHeldIndex held = new GlobalValueDictionaryHeldIndex(0, stored, 96 * MIB);
    assertEquals(16 * MIB, held.budgetBytes());

    // 1,000 values of 4 KiB are close to 4 MiB; the budget also pays for the hash table beside them.
    int batches = 0;
    while (held.budgetBytes() == 16 * MIB) {
      final int before = held.heldEntries();
      appendLarge(held, batches++, 1_000, 4 * KIB);
      assertTrue(held.budgetBytes() > 16 * MIB || held.heldEntries() == before + 1_000);
    }
    assertEquals(32 * MIB, held.budgetBytes());
    assertTrue(batches >= 3, "16 MiB must hold at least two batches of 4 MiB, was " + batches);
    assertEquals(1_000, held.heldEntries(), "the batch that did not fit opens the next pass");
    assertEquals(1 + (batches - 1) * 1_000, held.indexed().getEntryCount(), "the pass indexed all batches before it");
    assertTrue(held.indexed().supportsValueProbe());
    while (held.budgetBytes() == 32 * MIB) {
      appendLarge(held, batches++, 1_000, 4 * KIB);
    }
    assertEquals(48 * MIB, held.budgetBytes(), "64 MiB would be more than half of the column budget");

    held.complete(writer);
    final ValueDictionaryHeaderNode complete = header(stored.getNodeKey());
    assertEquals(1 + batches * 1_000, complete.getEntryCount());
    for (int batch = 0; batch < batches; batch++) {
      assertEquals(2 + batch * 1_000, probe(stored.getNodeKey(), large(batch, 0, 4 * KIB)));
      assertEquals(1 + (batch + 1) * 1_000, probe(stored.getNodeKey(), large(batch, 999, 4 * KIB)));
    }
  }

  @Test
  @DisplayName("FMT-308: a small column budget is the cap from the start")
  void aSmallColumnBudgetIsTheCap() {
    final ValueDictionaryHeaderNode stored = store("old", 1);
    final GlobalValueDictionaryHeldIndex small = new GlobalValueDictionaryHeldIndex(0, stored, 6 * MIB);
    assertEquals(3 * MIB, small.budgetBytes());
    assertEquals(3 * MIB, small.generationBudgetBytes(), "held entries and new values share the column budget");
    final GlobalValueDictionaryHeldIndex large = new GlobalValueDictionaryHeldIndex(0, stored, 40 * MIB);
    assertEquals(16 * MIB, large.budgetBytes());
    assertEquals(24 * MIB, large.generationBudgetBytes());
  }

  @Test
  @DisplayName("FMT-308: a flush that is larger than the whole budget is indexed at once")
  void aFlushAboveTheBudgetIsIndexedAtOnce() {
    final ValueDictionaryHeaderNode stored = store("old", 100);
    final long key = stored.getNodeKey();
    final GlobalValueDictionaryHeldIndex held = new GlobalValueDictionaryHeldIndex(0, stored, 2 * MIB);
    append(held, "new", 0, 10);

    appendLarge(held, 0, 500, 4 * KIB);

    assertEquals(0, held.heldEntries());
    assertComplete(key, "old", 100, 0);
    assertComplete(key, "new", 10, 100);
    for (int value = 0; value < 500; value++) {
      assertEquals(111 + value, probe(key, large(0, value, 4 * KIB)));
    }
    append(held, "later", 0, 10);
    assertEquals(611, find(held, value("later", 0)));
    held.complete(writer);
    assertComplete(key, "later", 10, 610);
  }

  /** Every value of the family is found by value and by id, and an unknown one is proven absent. */
  private void assertComplete(final long key, final String family, final int count, final int idBase) {
    final ValueDictionaryHeaderNode header = header(key);
    assertTrue(header.supportsValueProbe());
    for (int value = 0; value < count; value++) {
      assertEquals(idBase + value + 1, probe(key, value(family, value)));
      assertEquals(value(family, value), GlobalValueDictionary.value(key, idBase + value + 1, writer));
    }
    assertEquals(GlobalValueDictionary.ID_ABSENT, probe(key, "nowhere"));
  }

  private ValueDictionaryHeaderNode store(final String family, final int count) {
    final GlobalValueDictionaryWriter generation = new GlobalValueDictionaryWriter(0, AMPLE);
    for (int value = 0; value < count; value++) {
      intern(generation, value(family, value));
    }
    return header(generation.flush(writer.getNamePage(writer.getActualRevisionRootPage()),
        GlobalValueDictionary.databaseTypeOf(writer), writer, writer.getLog()));
  }

  private void append(final GlobalValueDictionaryHeldIndex held, final String family, final int from, final int count) {
    final GlobalValueDictionaryWriter generation = new GlobalValueDictionaryWriter(0, AMPLE);
    generation.markDecodeOnly();
    for (int value = from; value < from + count; value++) {
      intern(generation, value(family, value));
    }
    held.append(generation, writer);
    generation.release();
  }

  private void appendLarge(final GlobalValueDictionaryHeldIndex held, final int batch, final int count,
      final long bytes) {
    final GlobalValueDictionaryWriter generation = new GlobalValueDictionaryWriter(0, AMPLE);
    generation.markDecodeOnly();
    for (int value = 0; value < count; value++) {
      intern(generation, large(batch, value, bytes));
    }
    held.append(generation, writer);
    generation.release();
  }

  private static void intern(final GlobalValueDictionaryWriter generation, final String value) {
    final byte[] utf8 = utf8(value);
    generation.intern(utf8, 0, utf8.length);
  }

  private static String value(final String family, final int number) {
    return DictionaryFixture.value(family, number);
  }

  private static String large(final int batch, final int number, final long bytes) {
    final String name = DictionaryFixture.value("large-" + batch, number);
    return name + "x".repeat((int) bytes - name.length());
  }

  private ValueDictionaryHeaderNode header(final long key) {
    final ValueDictionaryHeaderNode header = GlobalValueDictionary.header(key, writer);
    assertNotNull(header);
    return header;
  }

  private int probe(final long key, final String value) {
    return GlobalValueDictionary.probe(key, utf8(value), writer);
  }

  private int probeIndexed(final GlobalValueDictionaryHeldIndex held, final String value) {
    final byte[] utf8 = utf8(value);
    return GlobalValueDictionary.probe(held.indexed(), utf8, 0, utf8.length, writer);
  }

  private static int find(final GlobalValueDictionaryHeldIndex held, final String value) {
    final byte[] utf8 = utf8(value);
    return held.find(utf8, 0, utf8.length);
  }

  private static byte[] utf8(final String value) {
    return value.getBytes(StandardCharsets.UTF_8);
  }
}
