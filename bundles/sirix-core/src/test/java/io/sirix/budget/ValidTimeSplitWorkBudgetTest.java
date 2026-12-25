package io.sirix.budget;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.axis.DescendantAxis;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.interval.IntervalDomain;
import io.sirix.index.interval.ValidTimeIntervalIndexFactory;
import io.sirix.io.StorageType;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.validtime.ValidTimeRange;
import io.sirix.service.validtime.ValidTimeSplit;
import io.sirix.service.validtime.ValidTimeSplitPatch;
import io.sirix.service.validtime.ValidTimeSplitResult;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;

import static io.brackit.query.util.path.Path.parse;
import static io.brackit.query.util.path.PathParser.Type.JSON;
import static io.sirix.budget.EngineWorkCounters.LIFECYCLE_DOCUMENT_VISITS;
import static io.sirix.budget.EngineWorkCounters.VALID_TIME_INTERVAL_REFS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The work of a split depends on the records it names, and reads do not notice that there was one.
 */
@Isolated
final class ValidTimeSplitWorkBudgetTest {
  private static final String RECORD =
      "{\"validFrom\":\"2026-01-01T00:00:00Z\",\"validTo\":\"2026-07-01T00:00:00Z\",\"city\":\"Berlin\"}";
  /** The object and its three members. */
  private static final int NODES = 4;
  private static final ValidTimeRange MIDDLE = ValidTimeRange.parse("2026-03-01T00:00:00Z", "2026-06-01T00:00:00Z");
  private static final ValidTimeRange NEVER = ValidTimeRange.parse("2027-01-01T00:00:00Z", null);
  private static final ValidTimeSplitPatch PATCH =
      ValidTimeSplitPatch.forJson("[{\"op\":\"replace\",\"path\":\"/city\",\"value\":\"Munich\"}]");

  @TempDir
  Path directory;

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  /**
   * An array of {@code count} equal records as revision 1; record {@code i} has the node key
   * {@code 2 + 4 i}.
   */
  private final class Store implements AutoCloseable {
    private final Path path;
    private final Database<JsonResourceSession> database;
    private final JsonResourceSession session;
    private final JsonNodeTrx wtx;

    Store(final String name, final String json, final boolean isIndexed) {
      path = directory.resolve(name);
      Databases.createJsonDatabase(new DatabaseConfiguration(path));
      database = Databases.openJsonDatabase(path);
      database.createResource(ResourceConfiguration.newBuilder("resource")
                                                   .storageType(StorageType.FILE_CHANNEL)
                                                   .validTimePaths("validFrom", "validTo")
                                                   .build());
      session = database.beginResourceSession("resource");
      wtx = session.beginNodeTrx();
      if (isIndexed) {
        session.getWtxIndexController(1)
               .createIndexes(
                   Set.of(IndexDefs.createValidTimeIdxDef(
                       Set.of(parse("/[]/validFrom", JSON), parse("/[]/validTo", JSON)), 0, IndexDef.DbType.JSON)),
                   wtx);
      }
      wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json), JsonNodeTrx.Commit.NO);
      wtx.commit();
    }

    @Override
    public void close() {
      wtx.rollback();
      wtx.close();
      session.close();
      database.close();
    }
  }

  private static String records(final int count) {
    return "[" + String.join(",", Collections.nCopies(count, RECORD)) + "]";
  }

  /** @return every {@code step}-th record, beginning in the middle of the resource */
  private static long[] keys(final int count, final int selected, final int step) {
    final long[] keys = new long[selected];
    for (int i = 0; i < selected; i++) {
      keys[i] = 2 + (long) NODES * (count / 2 + i * step);
    }
    return keys;
  }

  private static ValidTimeSplitResult split(final JsonNodeTrx wtx, final long[] keys, final ValidTimeRange portion,
      final boolean isUpdate) {
    return isUpdate
        ? ValidTimeSplit.update(wtx, keys, 0, keys.length, portion, PATCH)
        : ValidTimeSplit.delete(wtx, keys, 0, keys.length, portion);
  }

  private long visits(final int count, final long[] keys, final ValidTimeRange portion, final boolean isUpdate)
      throws Exception {
    try (Store store = new Store(count + "-" + keys.length + "-" + System.nanoTime(), records(count), false)) {
      final List<ValidTimeSplitResult> results = new ArrayList<>();
      final WorkReport work =
          WorkCapture.of(LIFECYCLE_DOCUMENT_VISITS).run(() -> results.add(split(store.wtx, keys, portion, isUpdate)));
      final ValidTimeSplitResult result = results.getFirst();
      assertEquals(portion == NEVER
          ? 0
          : 2 * keys.length, result.getCreated(), "at most two new records for each affected one");
      return work.of(LIFECYCLE_DOCUMENT_VISITS);
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  @Verifies("VTP-502")
  void unrelatedRecordsAreNotRead(final boolean isUpdate) throws Exception {
    for (final int selected : new int[] {1, 8}) {
      for (final ValidTimeRange portion : new ValidTimeRange[] {MIDDLE, NEVER}) {
        final long few = visits(32, keys(32, selected, 2), portion, isUpdate);
        final long many = visits(4_096, keys(4_096, selected, 2), portion, isUpdate);
        assertTrue(few > 0, "the counter is live");
        assertEquals(few, many, selected + " selected beside 32 and 4096 records");
      }
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  @Verifies("VTP-502")
  void aBatchNeedsNoMoreThanItsRecordsOneByOne(final boolean isUpdate) throws Exception {
    for (final ValidTimeRange portion : new ValidTimeRange[] {MIDDLE, NEVER}) {
      final long one = visits(4_096, keys(4_096, 1, 4), portion, isUpdate);
      final long many = visits(4_096, keys(4_096, 256, 4), portion, isUpdate);
      assertTrue(many <= 256 * one, "256 records needed " + many + " moves, one of them " + one);
    }
  }

  @Test
  @Verifies("VTP-502")
  void aRecordOutsideThePortionCostsItsMembersAndTheWayToTheRoot() throws Exception {
    final long one = visits(4_096, keys(4_096, 1, 4), NEVER, false);
    final long two = visits(4_096, keys(4_096, 2, 4), NEVER, false);
    // Found, checked to be a record, and read: the node three times, its parent once, its members once.
    assertTrue(two - one <= 3 * (3 + 1 + NODES), "a further record needed " + (two - one) + " moves");
  }

  @Test
  @Verifies("VTP-503")
  void readsAfterASplitDoTheWorkOfReadsOfTheSameRecords() throws Exception {
    final int count = 512;
    try (Store split = new Store("split", records(count), true)) {
      split(split.wtx, keys(count, 64, 2), MIDDLE, true);
      split.wtx.commit();
      final String json;
      try (JsonNodeReadOnlyTrx rtx = split.session.beginNodeReadOnlyTrx()) {
        json = json(rtx);
      }
      try (Store built = new Store("built", json, true)) {
        final WorkReport afterSplit = read(split.session);
        final WorkReport asBuilt = read(built.session);
        for (final WorkCounter counter : List.of(LIFECYCLE_DOCUMENT_VISITS, VALID_TIME_INTERVAL_REFS)) {
          assertTrue(asBuilt.of(counter) > 0, counter + " is live");
          assertEquals(asBuilt.of(counter), afterSplit.of(counter), counter.toString());
        }
      }
    }
  }

  private static WorkReport read(final JsonResourceSession session) throws Exception {
    try (JsonNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx()) {
      return WorkCapture.of(LIFECYCLE_DOCUMENT_VISITS, VALID_TIME_INTERVAL_REFS).run(() -> {
        json(rtx);
        final IntervalDomain domain = new IntervalDomain();
        final var tree = ValidTimeIntervalIndexFactory.createReaderTree(rtx.getStorageEngineReader(), 0, domain);
        for (int month = 1; month <= 8; month++) {
          tree.stabHalfOpen(domain.point(Instant.parse("2026-0" + month + "-01T00:00:00Z")), key -> {
          });
        }
      });
    }
  }

  private static String json(final JsonNodeReadOnlyTrx rtx) {
    final StringBuilder json = new StringBuilder("[");
    rtx.moveToDocumentRoot();
    for (final DescendantAxis axis = new DescendantAxis(rtx); axis.hasNext();) {
      axis.nextLong();
      if (rtx.isObject()) {
        json.append(json.length() == 1
            ? "{"
            : "},{");
      } else if (rtx.getName() != null) {
        json.append(json.charAt(json.length() - 1) == '{'
            ? "\""
            : ",\"").append(rtx.getName().getLocalName()).append("\":\"").append(rtx.getValue()).append('"');
      }
    }
    return json.append("}]").toString();
  }

  /**
   * The same changes one by one in one transaction give the same nodes and a file of the same size.
   */
  @Test
  @Verifies("VTP-503")
  void aSplitLeavesNothingBesideTheChangesItIsMadeOf() throws Exception {
    final int count = 64;
    final long[] keys = keys(count, 16, 1);
    try (Store split = new Store("split", records(count), true);
        Store manual = new Store("manual", records(count), true)) {
      split(split.wtx, keys, NEVER, true); // a call that affects nothing leaves no trace either
      split(split.wtx, keys, MIDDLE, true);
      split.wtx.commit();
      final JsonNodeTrx wtx = manual.wtx;
      try (JsonNodeReadOnlyTrx before = manual.session.beginNodeReadOnlyTrx(1)) {
        for (final long key : keys) {
          before.moveTo(key);
          wtx.moveTo(key);
          set(wtx, wtx.copySubtreeAsLeftSibling(before).getNodeKey() + 2, "2026-03-01T00:00:00Z");
          before.moveTo(key);
          wtx.moveTo(key);
          set(wtx, wtx.copySubtreeAsRightSibling(before).getNodeKey() + 1, "2026-06-01T00:00:00Z");
          set(wtx, key + 3, "Munich");
          set(wtx, key + 1, "2026-03-01T00:00:00Z");
          set(wtx, key + 2, "2026-06-01T00:00:00Z");
        }
      }
      wtx.commit();
      try (JsonNodeReadOnlyTrx one = split.session.beginNodeReadOnlyTrx();
          JsonNodeReadOnlyTrx other = manual.session.beginNodeReadOnlyTrx()) {
        assertEquals(nodes(other), nodes(one));
      }
      assertEquals(size(manual.path), size(split.path));
    }
  }

  private static void set(final JsonNodeTrx wtx, final long member, final String value) {
    wtx.moveTo(member);
    wtx.replaceObjectRecordValue(new StringValue(value));
  }

  private static String nodes(final JsonNodeReadOnlyTrx rtx) {
    final StringBuilder nodes = new StringBuilder();
    rtx.moveToDocumentRoot();
    for (final DescendantAxis axis = new DescendantAxis(rtx); axis.hasNext();) {
      nodes.append(axis.nextLong())
           .append(' ')
           .append(rtx.getKind())
           .append(' ')
           .append(rtx.getHash())
           .append(' ')
           .append(rtx.getLastModifiedRevisionNumber())
           .append('\n');
    }
    return nodes.toString();
  }

  private static long size(final Path database) throws Exception {
    try (var files = Files.walk(database)) {
      return files.filter(file -> file.getFileName().toString().startsWith("sirix."))
                  .mapToLong(file -> file.toFile().length())
                  .sum();
    }
  }
}
