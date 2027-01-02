package io.sirix.query.budget;

import io.brackit.query.Query;
import io.brackit.query.ErrorCode;
import io.brackit.query.QueryException;
import io.brackit.query.atomic.Int32;
import io.brackit.query.atomic.Bool;
import io.brackit.query.atomic.DateTime;
import io.brackit.query.atomic.Numeric;
import io.brackit.query.atomic.QNm;
import io.sirix.query.json.JsonDBObject;
import io.sirix.query.json.JsonDBCollection;
import io.sirix.query.json.JsonDBStore;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jdm.json.Array;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.budget.EngineWorkCounters;
import io.sirix.budget.WorkCapture;
import io.sirix.budget.WorkReport;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.function.jn.temporal.ValidTimeIntervalIndex;
import io.sirix.index.interval.ValidTimeIntervalIndexFactory;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.json.JsonDBItem;
import io.sirix.service.json.shredder.JsonShredder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import io.sirix.io.StorageType;
import io.sirix.settings.VersioningType;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Path;
import java.time.Instant;
import java.util.Arrays;
import java.util.Objects;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mockingDetails;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.withSettings;

/** Guards against eager candidate verification/materialization, using the real transaction seam. */
@Isolated
final class ValidTimeSliceWorkBudgetTest {
  private static final WorkCapture INDEX_WORK =
      WorkCapture.of(EngineWorkCounters.VALID_TIME_INTERVAL_REFS, EngineWorkCounters.VALID_TIME_POSTING_REFS,
          EngineWorkCounters.VALID_TIME_POSTING_LOOKUPS, EngineWorkCounters.VALID_TIME_EVIDENCE_VISITS);

  /** Both accessors observe the same unit: one timestamp field value read. */
  private static void assertTimestampReads(final JsonNodeReadOnlyTrx cursor, final long minimum, final long maximum) {
    final long reads = mockingDetails(cursor).getInvocations().stream().filter(invocation -> {
      final String method = invocation.getMethod().getName();
      return method.equals("getValue") || method.equals("getValueBytes");
    }).count();
    assertTrue(reads >= minimum && reads <= maximum,
        "timestamp field reads: expected [" + minimum + ", " + maximum + "] but saw " + reads);
  }

  @TempDir
  Path directory;

  @Test
  void noObjectReadsUntilDemandAndCountDoesNotReadTimestampFields() {
    assertSliceBudget(64, false);
  }

  @ParameterizedTest
  @ValueSource(ints = {2, 64})
  void userFunctionCountDoesNotMaterializeTheSlice(final int count) {
    assertSliceBudget(count, true);
  }

  @Test
  void reorderedBitemporalCountsRemainKeyOnlyAcrossRevisions() {
    shredRows("""
        [{"id":1,"vf":"2020-01-01T00:00:00Z","vt":"2030-01-01T00:00:00Z"},
         {"id":2,"vf":"2020-01-01T00:00:00Z","vt":"2030-01-01T00:00:00Z"}]
        """);
    try (var store = BasicJsonDBStore.newBuilder().location(directory).storageType(StorageType.FILE_CHANNEL).build();
        var context = SirixQueryContext.createWithJsonStore(store);
        var chain = SirixCompileChain.createWithJsonStore(store)) {
      new Query(chain,
          "let $d := jn:doc('budget','rows') let $i := jn:create-valid-time-index($d) return sdb:commit($d)").evaluate(
              context);
      final JsonDBCollection realCollection = store.lookup("budget");
      final JsonDBItem original = realCollection.getDocument("rows");
      final int originalRevision = original.getTrx().getRevisionNumber();
      final var reader = original.getTrx();
      reader.moveTo(original.getNodeKey());
      reader.moveToFirstChild();
      final long first = reader.getNodeKey();
      reader.moveToLastChild();
      reader.moveToFirstChild();
      final long firstEnd = reader.getNodeKey();
      reader.moveTo(first);
      reader.moveToRightSibling();
      final long second = reader.getNodeKey();
      final var session = original.getResourceSession();
      final JsonNodeTrx writer = session.getNodeTrx().orElseGet(session::beginNodeTrx);
      writer.moveTo(original.getNodeKey());
      writer.moveSubtreeToFirstChild(second);
      writer.commit();
      final int movedRevision = session.getMostRecentRevisionNumber();
      writer.moveTo(firstEnd);
      writer.setStringValue("2024-01-01T00:00:00Z");
      writer.commit();
      final int changedRevision = session.getMostRecentRevisionNumber();
      final JsonDBCollection collection = mock(JsonDBCollection.class, delegatesTo(realCollection));
      final JsonDBStore observedStore = mock(JsonDBStore.class, delegatesTo(store));
      doReturn(collection).when(observedStore).lookup("budget");
      try (var observedContext = SirixQueryContext.createWithJsonStore(observedStore);
          var observedChain = SirixCompileChain.createWithJsonStore(observedStore)) {
        for (final int revision : new int[] {originalRevision, movedRevision, changedRevision}) {
          final JsonDBItem document = realCollection.getDocument("rows", revision);
          final JsonNodeReadOnlyTrx cursor = mock(JsonNodeReadOnlyTrx.class, delegatesTo(document.getTrx()));
          final JsonDBItem observed =
              mock(JsonDBItem.class, withSettings().extraInterfaces(Array.class).defaultAnswer(delegatesTo(document)));
          doReturn(cursor).when(observed).getTrx();
          doReturn(cursor).when(observed).getTrxUnpositioned();
          doReturn(observed).when(collection).getDocument(eq("rows"), any(Instant.class));
          final String point = "xs:dateTime('2024-01-01T00:00:00Z')";
          final String source = "jn:open-bitemporal('budget','rows',xs:dateTime('2099-01-01T00:00:00Z')," + point + ")";
          for (final boolean start : new boolean[] {false, true}) {
            for (final boolean strict : new boolean[] {false, true}) {
              for (final boolean general : new boolean[] {false, true}) {
                for (final boolean mirror : new boolean[] {false, true}) {
                  final String predicate = comparisonPredicate(point, start, strict, general, mirror);
                  final String text = "for $x in " + source + " where " + predicate + " return $x";
                  final int expected = revision == changedRevision
                      ? 1
                      : 2;
                  clearInvocations(cursor);
                  final Sequence rows = new Query(observedChain, text).execute(observedContext);
                  assertNotNull(rows);
                  verify(cursor, never()).getFirstChildKey();
                  assertEquals(expected, rows.size().intValue(), text);
                  assertEquals(expected,
                      ((Numeric) new Query(observedChain, "count(" + text + ")").evaluate(observedContext)).intValue(),
                      text);
                  verify(cursor, never()).moveTo(anyLong());
                  verify(cursor, never()).getFirstChildKey();
                  assertTimestampReads(cursor, 0, 0);
                  clearInvocations(cursor);
                  try (var iterator = rows.iterate()) {
                    final JsonDBItem item = (JsonDBItem) iterator.next();
                    assertNotNull(item);
                    verify(cursor, times(1)).moveTo(anyLong());
                    verify(cursor, times(1)).getFirstChildKey();
                    assertTimestampReads(cursor, 0, 0);
                    assertEquals(expected == 1
                        ? second
                        : first, item.getNodeKey());
                  }
                }
              }
            }
          }
        }
      }
    }
  }


  @Test
  void exactOuterCohortCountsStayKeyOnlyWithInexactNestedArrayMembers() throws Exception {
    shredRows("""
        [{"id":1,"vf":"2023-01-01T00:00:00Z","vt":"2025-01-01T00:00:00Z",
          "nested":[{"id":99,"vf":"2020-01-01T00:00:00.000500Z","vt":"2021-01-01T00:00:00.000500Z"}]},
         {"id":2,"vf":"2023-01-01T00:00:00Z","vt":"2025-01-01T00:00:00Z"}]
        """);
    try (var store = BasicJsonDBStore.newBuilder().location(directory).storageType(StorageType.FILE_CHANNEL).build();
        var context = SirixQueryContext.createWithJsonStore(store);
        var chain = SirixCompileChain.createWithJsonStore(store)) {
      new Query(chain,
          "let $d := jn:doc('budget','rows') let $i := jn:create-valid-time-index($d) return sdb:commit($d)").evaluate(
              context);
      final JsonDBItem document = store.lookup("budget").getDocument("rows");
      final JsonNodeReadOnlyTrx cursor = mock(JsonNodeReadOnlyTrx.class, delegatesTo(document.getTrx()));
      final JsonDBItem observed =
          mock(JsonDBItem.class, withSettings().extraInterfaces(Array.class).defaultAnswer(delegatesTo(document)));
      doReturn(cursor).when(observed).getTrx();
      doReturn(cursor).when(observed).getTrxUnpositioned();
      final JsonDBCollection collection = mock(JsonDBCollection.class, delegatesTo(store.lookup("budget")));
      doReturn(observed).when(collection).getDocument(eq("rows"), anyInt());
      final JsonDBStore observedStore = mock(JsonDBStore.class, delegatesTo(store));
      doReturn(collection).when(observedStore).lookup("budget");
      try (var observedContext = SirixQueryContext.createWithJsonStore(observedStore);
          var observedChain = SirixCompileChain.createWithJsonStore(observedStore);
          var generic = SirixCompileChain.createWithJsonStoreWithoutAutoWiring(store)) {
        final String predicate = "[] where xs:dateTime($x.vf) le xs:dateTime('2024-01-01T00:00:00Z') and "
            + "xs:dateTime('2024-01-01T00:00:00Z') lt xs:dateTime($x.vt) return $x";
        final String source = "jn:doc('budget','rows')";
        assertEquals(2,
            ((Numeric) new Query(generic, "count(for $x at $position in " + source + predicate + ")").evaluate(
                context)).intValue());
        clearInvocations(cursor);
        final WorkReport work = INDEX_WORK.run(() -> assertEquals(2,
            ((Numeric) new Query(observedChain, "count(for $x in " + source + predicate + ")").evaluate(
                observedContext)).intValue()));
        work.assertExactly(EngineWorkCounters.VALID_TIME_INTERVAL_REFS, 2,
            "an exact outer cohort must use one chunk-wise half-open stab")
            .assertZero(EngineWorkCounters.VALID_TIME_POSTING_REFS,
                "cohort exactness must not enumerate membership or unrelated verification references")
            .assertBetween(EngineWorkCounters.VALID_TIME_POSTING_LOOKUPS, 2, 7,
                "admission and candidates may only probe their compressed evidence chunks");
        verify(cursor, never()).moveTo(anyLong());
        verify(cursor, never()).getFirstChildKey();
        assertTimestampReads(cursor, 0, 0);
      }
    }
  }

  private static String comparisonPredicate(final String point, final boolean start, final boolean strict,
      final boolean general, final boolean mirror) {
    final String bound = "xs:dateTime($x." + (start
        ? "vf"
        : "vt") + ")";
    final String operator = general
        ? (strict
            ? "<"
            : "<=")
        : (strict
            ? "lt"
            : "le");
    final String swapped = general
        ? (strict
            ? ">"
            : ">=")
        : (strict
            ? "gt"
            : "ge");
    return mirror
        ? (start
            ? point + " " + swapped + " " + bound
            : bound + " " + swapped + " " + point)
        : (start
            ? bound + " " + operator + " " + point
            : point + " " + operator + " " + bound);
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void provenCohortComparisonSequenceNeverReadsTheTieChunk(final VersioningType versioning) throws Exception {
    // Row 3 ends exactly at the point: a closed stab would deliver its chunk for verification, the
    // half-open stab of a proven-exact cohort never reads it. Nested 99 is inexact and registered
    // over the whole domain, nested 98 matches; both are removed by membership, not by a field read.
    shredRows("""
        [{"id":1,"vf":"2023-01-01T00:00:00Z","vt":"2025-01-01T00:00:00Z",
          "nested":[{"id":99,"vf":"2023-01-01T00:00:00.000500Z","vt":"2024-01-01T00:00:00.000500Z"},
                    {"id":98,"vf":"2023-01-01T00:00:00Z","vt":"2025-01-01T00:00:00Z"}]},
         {"id":2,"vf":"2023-01-01T00:00:00Z","vt":"2025-01-01T00:00:00Z"},
         {"id":3,"vf":"2023-01-01T00:00:00Z","vt":"2024-01-01T00:00:00Z"}]
        """, versioning);
    try (var store = BasicJsonDBStore.newBuilder().location(directory).storageType(StorageType.FILE_CHANNEL).build();
        var context = SirixQueryContext.createWithJsonStore(store);
        var chain = SirixCompileChain.createWithJsonStoreWithoutAutoWiring(store)) {
      new Query(chain,
          "let $d := jn:doc('budget','rows') let $i := jn:create-valid-time-index($d) return sdb:commit($d)").evaluate(
              context);
      final JsonDBItem document = Objects.requireNonNull(store.lookup("budget").getDocument("rows"));
      final var config = Objects.requireNonNull(document.getResourceSession().getResourceConfig().getValidTimeConfig());
      // The first primitive request establishes the cohort proof; the second is the half-open reference.
      assertEquals(2, ValidTimeIntervalIndex.keys(document, Instant.parse("2024-01-01T00:00:00Z"), true).length);
      final var reference =
          INDEX_WORK.call(() -> ValidTimeIntervalIndex.keys(document, Instant.parse("2024-01-01T00:00:00Z"), true));
      final long[] expected = reference.result();
      assertEquals(2, expected.length);
      final long halfOpenRefs = reference.work().of(EngineWorkCounters.VALID_TIME_INTERVAL_REFS);
      assertTrue(halfOpenRefs >= 2 && halfOpenRefs <= 4,
          "the half-open stab emits the matches and the nested registrations");
      final JsonNodeReadOnlyTrx cursor = mock(JsonNodeReadOnlyTrx.class, delegatesTo(document.getTrx()));
      final JsonDBItem observed =
          mock(JsonDBItem.class, withSettings().extraInterfaces(Array.class).defaultAnswer(delegatesTo(document)));
      doReturn(cursor).when(observed).getTrx();
      doReturn(cursor).when(observed).getTrxUnpositioned();
      final var captured =
          INDEX_WORK.call(() -> Objects
                                       .requireNonNull(ValidTimeIntervalIndex.routedKeys(
                                           ValidTimeIntervalIndex.comparisonSequence(observed,
                                               () -> new DateTime("2024-01-01T00:00:00Z"), config, false, true)))
                                       .keys());
      assertArrayEquals(expected, captured.result());
      captured.work()
              .assertExactly(EngineWorkCounters.VALID_TIME_INTERVAL_REFS, halfOpenRefs,
                  "the folded comparison on a proven cohort issues the same half-open stab as the primitive key"
                      + " request, never the chunk of the interval ending at the point")
              .assertZero(EngineWorkCounters.VALID_TIME_POSTING_REFS,
                  "cohort admission uses compressed evidence rather than enumerating its members");
      verify(cursor, never()).moveTo(anyLong());
      assertTimestampReads(cursor, 0, 0);
    }
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void exactHalfOpenRoutedKeysNeedOnlyOneStab(final VersioningType versioning) throws Exception {
    shredRows("""
        [{"id":1,"vf":"2023-01-01T00:00:00Z","vt":"2025-01-01T00:00:00Z",
          "nested":[{"id":99,"vf":"2023-01-01T00:00:00.000500Z","vt":"2024-01-01T00:00:00.000500Z"},
                    {"id":98,"vf":"2023-01-01T00:00:00Z","vt":"2025-01-01T00:00:00Z"}]},
         {"id":2,"vf":"2023-01-01T00:00:00Z","vt":"2025-01-01T00:00:00Z"},
         {"id":3,"vf":"2023-01-01T00:00:00Z","vt":"2024-01-01T00:00:00Z"}]
        """, versioning);
    try (var store = BasicJsonDBStore.newBuilder().location(directory).storageType(StorageType.FILE_CHANNEL).build();
        var context = SirixQueryContext.createWithJsonStore(store);
        var chain = SirixCompileChain.createWithJsonStoreWithoutAutoWiring(store)) {
      new Query(chain,
          "let $d := jn:doc('budget','rows') let $i := jn:create-valid-time-index($d) return sdb:commit($d)").evaluate(
              context);
      final LongArrayList expected = new LongArrayList(2);
      final Sequence oracle = new Query(chain, """
          for $x at $position in jn:doc('budget','rows')[]
          where xs:dateTime($x.vf) le xs:dateTime('2024-01-01T00:00:00Z')
            and xs:dateTime('2024-01-01T00:00:00Z') lt xs:dateTime($x.vt)
          return $x
          """).execute(context);
      assertNotNull(oracle);
      try (var iterator = oracle.iterate()) {
        for (var item = iterator.next(); item != null; item = iterator.next()) {
          expected.add(((JsonDBItem) item).getNodeKey());
        }
      }
      assertEquals(2, expected.size());
      final long[] expectedKeys = expected.toLongArray();
      Arrays.sort(expectedKeys);
      final JsonDBItem document = Objects.requireNonNull(store.lookup("budget").getDocument("rows"));
      final JsonNodeReadOnlyTrx cursor = mock(JsonNodeReadOnlyTrx.class, delegatesTo(document.getTrx()));
      final JsonDBItem observed =
          mock(JsonDBItem.class, withSettings().extraInterfaces(Array.class).defaultAnswer(delegatesTo(document)));
      doReturn(cursor).when(observed).getTrx();
      doReturn(cursor).when(observed).getTrxUnpositioned();
      assertArrayEquals(expectedKeys,
          ValidTimeIntervalIndex.keys(observed, Instant.parse("2024-01-01T00:00:00Z"), true));
      clearInvocations(cursor);
      final var captured =
          INDEX_WORK.call(() -> ValidTimeIntervalIndex.keys(observed, Instant.parse("2024-01-01T00:00:00Z"), true));
      assertArrayEquals(expectedKeys, captured.result());
      captured.work()
              .assertAtMost(EngineWorkCounters.VALID_TIME_INTERVAL_REFS, 4,
                  "one half-open stab visits the two outer matches and at most two nested candidates")
              .assertZero(EngineWorkCounters.VALID_TIME_POSTING_REFS,
                  "cohort admission uses compressed evidence rather than enumerating its members");
      verify(cursor, never()).moveTo(anyLong());
      assertTimestampReads(cursor, 0, 0);
      captured.result()[0] = -1L;
      assertArrayEquals(expectedKeys,
          ValidTimeIntervalIndex.keys(observed, Instant.parse("2024-01-01T00:00:00Z"), true),
          "the caller owns its result array without changing later lookups");
      final var session = document.getResourceSession();
      try (var writer = session.getNodeTrx().orElseGet(session::beginNodeTrx)) {
        assertTrue(writer.moveTo(document.getNodeKey()));
        assertTrue(writer.moveToLastChild());
        expected.add(writer.getNodeKey());
        assertTrue(writer.moveToLastChild());
        assertEquals("vt", writer.getName().getLocalName());
        writer.setStringValue("2024-01-01T00:00:00.000500Z");
        writer.commit();
      }
      final long[] updatedKeys = expected.toLongArray();
      Arrays.sort(updatedKeys);
      final JsonDBItem updated = Objects.requireNonNull(store.lookup("budget").getDocument("rows"));
      for (int lookup = 0; lookup < 2; lookup++) {
        assertArrayEquals(updatedKeys,
            ValidTimeIntervalIndex.keys(updated, Instant.parse("2024-01-01T00:00:00Z"), true),
            "an inexact endpoint in a new revision must retain verification");
      }
      assertArrayEquals(expectedKeys,
          ValidTimeIntervalIndex.keys(observed, Instant.parse("2024-01-01T00:00:00Z"), true),
          "the historical snapshot keeps its own exact cohort proof");
    }
  }

  @ParameterizedTest
  @ValueSource(ints = {32, 128})
  void selectivePlainFlworReusesMultiChunkAdmissionWithMatchFirst(final int count) throws Exception {
    assertPlainAdmissionBudget(count, true);
  }

  @ParameterizedTest
  @ValueSource(ints = {32, 128})
  void selectivePlainFlworReusesMultiChunkAdmissionWithMatchLast(final int count) throws Exception {
    assertPlainAdmissionBudget(count, false);
  }

  @Test
  @Tag("heavy")
  @EnabledIfEnvironmentVariable(named = "SIRIX_VALID_TIME_LARGE_BUDGET", matches = "true")
  void oneHundredThousandPlainCohortsWithMatchFirst() throws Exception {
    assertPlainAdmissionBudget(100_000, true);
  }

  @Test
  @Tag("heavy")
  @EnabledIfEnvironmentVariable(named = "SIRIX_VALID_TIME_LARGE_BUDGET", matches = "true")
  void oneHundredThousandPlainCohortsWithMatchLast() throws Exception {
    assertPlainAdmissionBudget(100_000, false);
  }

  private static String plainAdmissionRows(final int count, final boolean matchFirst) {
    final int padding = count == 32
        ? 2200
        : count == 128
            ? 600
            : 0;
    final String gap = ",\"gap\":[" + "0,".repeat(padding) + "0]";
    final StringBuilder json = new StringBuilder(count * (240 + gap.length()));
    json.append('[');
    for (int i = 0; i < count; i++) {
      if (i != 0) {
        json.append(',');
      }
      final boolean match = i == (matchFirst
          ? 0
          : count - 1);
      json.append("{\"id\":")
          .append(i)
          .append(",\"vf\":\"2023-01-01T00:00:00Z\",\"vt\":\"")
          .append(match
              ? "2025"
              : "2023")
          .append("-06-01T00:00:00Z\",")
          .append("\"nested\":[{\"vf\":\"2020-01-01T00:00:00.000500Z\",\"vt\":\"2021-01-01T00:00:00.000500Z\"}]")
          .append(gap)
          .append('}');
    }
    json.append(']');
    return json.toString();
  }

  private void assertPlainAdmissionBudget(final int count, final boolean matchFirst) throws Exception {
    shredRows(plainAdmissionRows(count, matchFirst));
    Databases.clearGlobalCaches();
    try (var store = BasicJsonDBStore.newBuilder().location(directory).storageType(StorageType.FILE_CHANNEL).build();
        var context = SirixQueryContext.createWithJsonStore(store);
        var chain = SirixCompileChain.createWithJsonStore(store)) {
      new Query(chain,
          "let $d := jn:doc('budget','rows') let $i := jn:create-valid-time-index($d) return sdb:commit($d)").evaluate(
              context);
      final JsonDBCollection realCollection = store.lookup("budget");
      final JsonDBItem document = realCollection.getDocument("rows");
      final var realCursor = document.getTrx();
      realCursor.moveTo(document.getNodeKey());
      realCursor.moveToFirstChild();
      final long firstKey = realCursor.getNodeKey();
      realCursor.moveTo(document.getNodeKey());
      realCursor.moveToLastChild();
      final long lastKey = realCursor.getNodeKey();
      final long matchKey = matchFirst
          ? firstKey
          : lastKey;
      assertTrue((lastKey >>> 16) > (firstKey >>> 16), "fixture must span multiple posting chunks");
      final var definition = document.getResourceSession()
                                     .getRtxIndexController(realCursor.getRevisionNumber())
                                     .getIndexes()
                                     .getIndexDefs()
                                     .stream()
                                     .filter(index -> index.isValidTimeIndex())
                                     .findFirst()
                                     .orElseThrow();
      final var membership =
          ValidTimeIntervalIndexFactory.createMembershipStore(realCursor.getStorageEngineReader(), definition.getID());
      final long cardinality = Objects.requireNonNull(membership.chunk(document.getNodeKey(), 0, firstKey))
                                      .getNodeKeys()
                                      .getLongCardinality();
      assertEquals(count > 64, cardinality > 64, "fixture must exercise the selected packed/bitmap representation");
      realCursor.moveTo(document.getNodeKey());
      final JsonNodeReadOnlyTrx cursor = mock(JsonNodeReadOnlyTrx.class, delegatesTo(realCursor));
      final JsonDBItem observed =
          mock(JsonDBItem.class, withSettings().extraInterfaces(Array.class).defaultAnswer(delegatesTo(document)));
      doReturn(cursor).when(observed).getTrx();
      doReturn(cursor).when(observed).getTrxUnpositioned();
      final JsonDBCollection collection = mock(JsonDBCollection.class, delegatesTo(realCollection));
      doReturn(observed).when(collection).getDocument("rows");
      doReturn(observed).when(collection).getDocument(eq("rows"), anyInt());
      final JsonDBStore observedStore = mock(JsonDBStore.class, delegatesTo(store));
      doReturn(collection).when(observedStore).lookup("budget");
      try (var observedContext = SirixQueryContext.createWithJsonStore(observedStore);
          var observedChain = SirixCompileChain.createWithJsonStore(observedStore)) {
        final String source = "jn:doc('budget','rows')[]";
        final String point = "xs:dateTime('2024-01-01T00:00:00Z')";
        final String closed = "for $x in " + source + " where xs:dateTime($x.vf) le " + point + " and " + point
            + " le xs:dateTime($x.vt) return $x";
        clearInvocations(cursor);
        final WorkReport cold = INDEX_WORK.run(() -> assertEquals(1,
            ((Numeric) new Query(observedChain, "count(" + closed + ")").evaluate(observedContext)).intValue()));
        cold.assertExactly(EngineWorkCounters.VALID_TIME_INTERVAL_REFS, 1, "cold admission must use the interval index")
            .assertZero(EngineWorkCounters.VALID_TIME_POSTING_REFS, "cold validation must not enumerate references")
            .assertAtLeast(EngineWorkCounters.VALID_TIME_EVIDENCE_VISITS, 7,
                "first admission must validate multiple compressed cohort chunks");
        verify(cursor, never()).moveTo(anyLong());
        verify(cursor, never()).getFirstChildKey();
        assertTimestampReads(cursor, 0, 0);
        for (int repetition = 0; repetition < 2; repetition++) {
          for (int mode = 0; mode < 4; mode++) {
            final String expression = "for $x in " + source + " where "
                + comparisonPredicate(point, true, (mode & 1) != 0, repetition != 0, repetition != 0) + " and "
                + comparisonPredicate(point, false, (mode & 2) != 0, repetition != 0, repetition != 0) + " return $x";
            for (int demand = 0; demand < 3; demand++) {
              clearInvocations(cursor);
              final int request = demand;
              final WorkReport warm = INDEX_WORK.run(() -> {
                if (request == 0) {
                  assertEquals(1, ((Numeric) new Query(observedChain, "count(" + expression + ")").evaluate(
                      observedContext)).intValue());
                } else if (request == 1) {
                  assertEquals(Bool.TRUE,
                      new Query(observedChain, "exists(" + expression + ")").evaluate(observedContext));
                } else {
                  try (var iterator = new Query(observedChain, expression).execute(observedContext).iterate()) {
                    assertNotNull(iterator.next());
                    assertEquals(matchKey, cursor.getNodeKey());
                  }
                }
              });
              // The half-open exact point (mode 2) on a proven cohort is exact from keys: only the
              // membership mask is consulted, never the verification mask.
              final int probes = mode == 2
                  ? 1
                  : 2;
              warm.assertBetween(EngineWorkCounters.VALID_TIME_INTERVAL_REFS, 1, 2,
                  "only the selected outer interval may be stabbed")
                  .assertZero(EngineWorkCounters.VALID_TIME_POSTING_REFS,
                      "warm admission must not enumerate references")
                  .assertExactly(EngineWorkCounters.VALID_TIME_POSTING_LOOKUPS, probes,
                      "only candidate membership and, off the half-open exact route, verification may be probed")
                  .assertExactly(EngineWorkCounters.VALID_TIME_EVIDENCE_VISITS, probes,
                      "warm admission must not decode cohort chunks again");
              assertTimestampReads(cursor, 0, 0);
              verify(cursor, times(request == 0
                  ? 0
                  : 1)).moveTo(anyLong());
              verify(cursor, times(request == 0
                  ? 0
                  : 1)).getFirstChildKey();
              System.out.printf(
                  "valid-time admission rows=%d first=%s mode=%d demand=%d coldChunks=%d warmChunks=%d intervalRefs=%d postingRefs=%d probes=%d objectReads=%d timestampReads=0%n",
                  count, matchFirst, mode, demand, cold.of(EngineWorkCounters.VALID_TIME_EVIDENCE_VISITS),
                  warm.of(EngineWorkCounters.VALID_TIME_EVIDENCE_VISITS),
                  warm.of(EngineWorkCounters.VALID_TIME_INTERVAL_REFS),
                  warm.of(EngineWorkCounters.VALID_TIME_POSTING_REFS),
                  warm.of(EngineWorkCounters.VALID_TIME_POSTING_LOOKUPS), request == 0
                      ? 0
                      : 1);
            }
          }
        }
        INDEX_WORK.run(() -> membership.scan(document.getNodeKey(), 0, 0, _ -> {
        }))
                  .assertExactly(EngineWorkCounters.VALID_TIME_POSTING_REFS, count,
                      "explicit enumeration must observe the whole cohort");
        INDEX_WORK.run(() -> assertEquals(count, membership.cardinality(document.getNodeKey(), 0)))
                  .assertAtLeast(EngineWorkCounters.VALID_TIME_EVIDENCE_VISITS, 2,
                      "explicit cardinality must decode multiple posting chunks");
        realCursor.moveTo(matchKey);
        clearInvocations(cursor);
        assertNotNull(new JsonDBObject(cursor, realCollection).get(new QNm("vf")));
        assertTimestampReads(cursor, 1, Long.MAX_VALUE);
        verify(cursor, times(1)).getFirstChildKey();
      }
    }
  }

  /**
   * Guards the candidate-source invariant: records needing exact verification are registered in the
   * RI-tree, so a closed stab that no interval contains must not re-materialize any of them.
   *
   * <p>
   * Healthy: zero {@code moveTo} and zero timestamp value reads for the empty answer, and at least 64
   * of each for the 64-record answer. Checked by mutation — making the verification-posting union
   * unconditional again fails the empty answer at its first {@code moveTo} inside
   * {@code ValidTimeIntervalIndex.keys}, while the other budget in this class stays green.
   * </p>
   */
  @Test
  void closedAndStrictStabsOutsideEveryIntervalReadNoObjectWhenEveryRecordNeedsVerification() throws Exception {
    assertInexactEmptyStabBudget(64);
  }

  @Test
  @Tag("heavy")
  @EnabledIfEnvironmentVariable(named = "SIRIX_VALID_TIME_LARGE_BUDGET", matches = "true")
  void oneHundredThousandInexactIntervalsHaveZeroReadEmptyStab() throws Exception {
    assertInexactEmptyStabBudget(100_000);
  }

  @ParameterizedTest
  @ValueSource(ints = {32, 128})
  void selectivePositiveStabsReadOnlyCandidatePostingsWithMatchFirst(final int count) throws Exception {
    assertSelectiveStabBudget(count, true);
  }

  @ParameterizedTest
  @ValueSource(ints = {32, 128})
  void selectivePositiveStabsReadOnlyCandidatePostingsWithMatchLast(final int count) throws Exception {
    assertSelectiveStabBudget(count, false);
  }

  @Test
  @Tag("heavy")
  @EnabledIfEnvironmentVariable(named = "SIRIX_VALID_TIME_LARGE_BUDGET", matches = "true")
  void oneHundredThousandSelectiveIntervalsWithMatchFirst() throws Exception {
    assertSelectiveStabBudget(100_000, true);
  }

  @Test
  @Tag("heavy")
  @EnabledIfEnvironmentVariable(named = "SIRIX_VALID_TIME_LARGE_BUDGET", matches = "true")
  void oneHundredThousandSelectiveIntervalsWithMatchLast() throws Exception {
    assertSelectiveStabBudget(100_000, false);
  }

  private static String selectiveStabRows(final int count, final boolean matchFirst) {
    final String match = """
        {"id":-1,"vf":"2023-01-01T00:00:00Z","vt":"2025-01-01T00:00:00Z",
         "nested":{"id":-2,"vf":"2023-01-01T00:00:00Z","vt":"2025-01-01T00:00:00Z"},
         "cohort":[{"id":-3,"vf":"2023-01-01T00:00:00Z","vt":"2025-01-01T00:00:00Z"}]}
        """;
    final StringBuilder json = new StringBuilder(count * 96);
    json.append('[');
    for (int i = 0; i < count; i++) {
      if (i != 0) {
        json.append(',');
      }
      if (i == (matchFirst
          ? 0
          : count - 1)) {
        json.append(match);
      } else {
        json.append("{\"id\":")
            .append(i)
            .append(",\"vf\":\"2020-01-01T00:00:00.000500Z\",\"vt\":\"2021-01-01T00:00:00.000500Z\"}");
      }
    }
    json.append(']');
    return json.toString();
  }

  private void assertSelectiveStabBudget(final int count, final boolean matchFirst) throws Exception {
    shredRows(selectiveStabRows(count, matchFirst));
    Databases.clearGlobalCaches();
    try (var store = BasicJsonDBStore.newBuilder().location(directory).storageType(StorageType.FILE_CHANNEL).build();
        var context = SirixQueryContext.createWithJsonStore(store);
        var chain = SirixCompileChain.createWithJsonStore(store)) {
      new Query(chain,
          "let $d := jn:doc('budget','rows') let $i := jn:create-valid-time-index($d) return sdb:commit($d)").evaluate(
              context);
      final var realCollection = store.lookup("budget");
      final JsonDBItem document = realCollection.getDocument("rows");
      final var realCursor = document.getTrx();
      realCursor.moveTo(document.getNodeKey());
      if (matchFirst) {
        realCursor.moveToFirstChild();
      } else {
        realCursor.moveToLastChild();
      }
      final long matchKey = realCursor.getNodeKey();
      realCursor.moveTo(document.getNodeKey());
      final JsonNodeReadOnlyTrx cursor = mock(JsonNodeReadOnlyTrx.class, delegatesTo(realCursor));
      final JsonDBItem observed =
          mock(JsonDBItem.class, withSettings().extraInterfaces(Array.class).defaultAnswer(delegatesTo(document)));
      doReturn(cursor).when(observed).getTrx();
      doReturn(cursor).when(observed).getTrxUnpositioned();
      final var config = observed.getResourceSession().getResourceConfig().getValidTimeConfig();
      final Instant point = Instant.parse("2024-01-01T00:00:00Z");
      for (int mode = 0; mode < 4; mode++) {
        for (int demand = 0; demand < 3; demand++) {
          final Sequence rows = Objects.requireNonNull(
              ValidTimeIntervalIndex.sequence(observed, point, config, (mode & 1) != 0, (mode & 2) != 0));
          clearInvocations(cursor);
          final int request = demand;
          final WorkReport work = INDEX_WORK.run(() -> {
            if (request == 0) {
              assertEquals(1, rows.size().intValue());
            } else if (request == 1) {
              assertNotNull(rows.get(Int32.ONE));
              assertEquals(matchKey, cursor.getNodeKey());
            } else {
              try (var iterator = rows.iterate()) {
                assertNotNull(iterator.next());
                assertEquals(matchKey, cursor.getNodeKey());
                assertNull(iterator.next());
              }
            }
          });
          assertSelectiveWork(work, cursor, count, matchFirst, mode, demand);
        }
      }
      clearInvocations(cursor);
      final var definition = document.getResourceSession()
                                     .getRtxIndexController(cursor.getRevisionNumber())
                                     .getIndexes()
                                     .getIndexDefs()
                                     .stream()
                                     .filter(index -> index.isValidTimeIndex())
                                     .findFirst()
                                     .orElseThrow();
      final WorkReport positive =
          INDEX_WORK.run(() -> ValidTimeIntervalIndexFactory
                                                            .createVerificationStore(cursor.getStorageEngineReader(),
                                                                definition.getID())
                                                            .scan(0, 0, 0, key -> {
                                                            }));
      positive.assertExactly(EngineWorkCounters.VALID_TIME_POSTING_REFS, count - 1L,
          "the same posting counter must observe unrelated references when explicitly enumerated");
      final Sequence inexact = Objects.requireNonNull(
          ValidTimeIntervalIndex.sequence(observed, Instant.parse("2020-06-01T00:00:00Z"), config, false, false));
      final WorkReport verification = INDEX_WORK.run(() -> assertNotNull(inexact.get(Int32.ONE)));
      verification.assertAtLeast(EngineWorkCounters.VALID_TIME_INTERVAL_REFS, count - 1L,
          "a positive control must still reach the inexact intervals");
      assertTimestampReads(cursor, 1, Long.MAX_VALUE);
      verify(cursor, atLeast(1)).getFirstChildKey();
      final JsonDBCollection collection = mock(JsonDBCollection.class, delegatesTo(realCollection));
      doReturn(observed).when(collection).getDocument("rows");
      doReturn(observed).when(collection).getDocument(eq("rows"), any(Instant.class));
      doReturn(observed).when(collection).getDocument(eq("rows"), anyInt());
      final JsonDBStore observedStore = mock(JsonDBStore.class, delegatesTo(store));
      doReturn(collection).when(observedStore).lookup("budget");
      try (var observedContext = SirixQueryContext.createWithJsonStore(observedStore);
          var observedChain = SirixCompileChain.createWithJsonStore(observedStore)) {
        for (final int mode : new int[] {0, 1, 2, 4, 5}) {
          final String expression = switch (mode) {
            case 4 -> "jn:valid-at('budget','rows',xs:dateTime('" + point + "'))";
            case 5 -> "jn:scan-valid-time-index(jn:doc('budget','rows'),xs:dateTime('" + point + "'))";
            default -> bitemporalExpression(point, mode);
          };
          for (int demand = 0; demand < 3; demand++) {
            clearInvocations(cursor);
            final int request = demand;
            final WorkReport work = INDEX_WORK.run(() -> {
              if (request == 0) {
                assertEquals(1, ((Numeric) new Query(observedChain, "count(" + expression + ")").evaluate(
                    observedContext)).intValue());
              } else if (request == 1) {
                assertEquals(Bool.TRUE,
                    new Query(observedChain, "exists(" + expression + ")").evaluate(observedContext));
              } else {
                final Sequence rows = new Query(observedChain, expression).execute(observedContext);
                try (var iterator = rows.iterate()) {
                  assertNotNull(iterator.next());
                  assertEquals(matchKey, cursor.getNodeKey());
                }
              }
            });
            assertSelectiveWork(work, cursor, count, matchFirst, mode, demand);
          }
        }
      }
    }
  }

  private static void assertSelectiveWork(final WorkReport work, final JsonNodeReadOnlyTrx cursor, final int count,
      final boolean first, final int mode, final int demand) {
    work.assertBetween(EngineWorkCounters.VALID_TIME_INTERVAL_REFS, 3, 6,
        "only the matching root record and its two nested records may be interval candidates")
        .assertZero(EngineWorkCounters.VALID_TIME_POSTING_REFS,
            "selective demands must never enumerate unrelated posting references")
        .assertBetween(EngineWorkCounters.VALID_TIME_POSTING_LOOKUPS, 2, 6,
            "only the three candidates' membership and verification chunks may be probed")
        .assertBetween(EngineWorkCounters.VALID_TIME_EVIDENCE_VISITS, 1, 6,
            "only the three candidates' compressed posting chunks may be read");
    assertTimestampReads(cursor, 0, 0);
    if (demand == 0) {
      verify(cursor, never()).moveTo(anyLong());
      verify(cursor, never()).getFirstChildKey();
    } else {
      verify(cursor, times(1)).moveTo(anyLong());
      verify(cursor, times(1)).getFirstChildKey();
    }
    System.out.printf(
        "valid-time selective records=%d first=%s mode=%d demand=%d intervalRefs=%d postingRefs=%d postingLookups=%d postingChunks=%d objectReads=%d timestampReads=0%n",
        count, first, mode, demand, work.of(EngineWorkCounters.VALID_TIME_INTERVAL_REFS),
        work.of(EngineWorkCounters.VALID_TIME_POSTING_REFS), work.of(EngineWorkCounters.VALID_TIME_POSTING_LOOKUPS),
        work.of(EngineWorkCounters.VALID_TIME_EVIDENCE_VISITS), demand == 0
            ? 0
            : 1);
  }

  private void assertInexactEmptyStabBudget(final int count) throws Exception {
    final StringBuilder json = new StringBuilder("[");
    for (int i = 0; i < count; i++) {
      if (i != 0) {
        json.append(',');
      }
      // Sub-millisecond bounds: every record is inexact, so every record carries a verification posting.
      json.append("{\"id\":")
          .append(i)
          .append(",\"vf\":\"2020-01-01T00:00:00.000500Z\",\"vt\":\"2020-12-31T23:59:59.000500Z\"}");
    }
    json.append(']');
    shredRows(json.toString());
    try (var store = BasicJsonDBStore.newBuilder().location(directory).storageType(StorageType.FILE_CHANNEL).build();
        var context = SirixQueryContext.createWithJsonStore(store);
        var chain = SirixCompileChain.createWithJsonStore(store)) {
      new Query(chain,
          "let $d := jn:doc('budget','rows') let $i := jn:create-valid-time-index($d) return sdb:commit($d)").evaluate(
              context);
      final JsonDBItem document = store.lookup("budget").getDocument("rows");
      final JsonNodeReadOnlyTrx cursor = mock(JsonNodeReadOnlyTrx.class, delegatesTo(document.getTrx()));
      final JsonDBItem observed =
          mock(JsonDBItem.class, withSettings().extraInterfaces(Array.class).defaultAnswer(delegatesTo(document)));
      doReturn(cursor).when(observed).getTrx();
      doReturn(cursor).when(observed).getTrxUnpositioned();

      final Instant[] outsidePoints = {Instant.parse("2019-01-01T00:00:00Z"), Instant.parse("2021-01-01T00:00:00Z")};
      assertDirectStabs(observed, cursor, count, outsidePoints);

      final JsonDBCollection collection = mock(JsonDBCollection.class, delegatesTo(store.lookup("budget")));
      doReturn(observed).when(collection).getDocument(eq("rows"), any(Instant.class));
      final JsonDBStore observedStore = mock(JsonDBStore.class, delegatesTo(store));
      doReturn(collection).when(observedStore).lookup("budget");
      try (var observedContext = SirixQueryContext.createWithJsonStore(observedStore);
          var observedChain = SirixCompileChain.createWithJsonStore(observedStore)) {
        assertBitemporalStabs(observedChain, observedContext, cursor, count, outsidePoints);
      }
    }
  }

  private static void assertDirectStabs(final JsonDBItem observed, final JsonNodeReadOnlyTrx cursor, final int count,
      final Instant[] outsidePoints) throws Exception {
    final var config = observed.getResourceSession().getResourceConfig().getValidTimeConfig();
    for (final Instant point : outsidePoints) {
      for (int mode = 0; mode < 4; mode++) {
        clearInvocations(cursor);
        final boolean strictStart = (mode & 1) != 0;
        final boolean strictEnd = (mode & 2) != 0;
        final var setup = INDEX_WORK.call(() -> Objects.requireNonNull(
            ValidTimeIntervalIndex.sequence(observed, point, config, strictStart, strictEnd)));
        final Sequence outside = setup.result();
        assertNotNull(outside);
        assertZeroIndexWork(setup.work(), count, point, mode, "before-demand");
        assertZeroObjectReads(cursor, count, point, mode, "before-demand");
        final WorkReport work = INDEX_WORK.run(() -> {
          assertEquals(0, outside.size().intValue());
          assertNull(outside.get(Int32.ONE));
          assertFalse(outside.booleanValue());
          try (var iterator = outside.iterate()) {
            assertNull(iterator.next());
          }
        });
        assertZeroIndexWork(work, count, point, mode, "sequence");
        assertZeroObjectReads(cursor, count, point, mode, "sequence");
      }
      for (final boolean strictEnd : new boolean[] {false, true}) {
        clearInvocations(cursor);
        final var capture = INDEX_WORK.call(() -> ValidTimeIntervalIndex.keys(observed, point, strictEnd));
        assertEquals(0, capture.result().length);
        assertZeroIndexWork(capture.work(), count, point, strictEnd
            ? 2
            : 0, "keys");
        assertZeroObjectReads(cursor, count, point, strictEnd
            ? 2
            : 0, "keys");
      }
    }

    for (final Instant point : new Instant[] {Instant.parse("2020-06-01T00:00:00Z"),
        Instant.parse("2020-12-31T23:59:59Z")}) {
      for (int mode = 0; mode < 4; mode++) {
        clearInvocations(cursor);
        final Sequence inside =
            ValidTimeIntervalIndex.sequence(observed, point, config, (mode & 1) != 0, (mode & 2) != 0);
        assertNotNull(inside);
        final WorkReport positive = INDEX_WORK.run(() -> {
          if (count == 64) {
            assertEquals(count, inside.size().intValue());
            verify(cursor, atLeast(count)).moveTo(anyLong());
            assertTimestampReads(cursor, count, Long.MAX_VALUE);
          } else {
            assertNotNull(inside.get(Int32.ONE));
            verify(cursor, atLeast(1)).moveTo(anyLong());
            assertTimestampReads(cursor, 1, Long.MAX_VALUE);
            verify(cursor, atLeast(1)).getFirstChildKey();
          }
        });
        assertPositiveIndexWork(positive, count);
        INDEX_WORK.run(() -> assertNotNull(inside.get(Int32.ONE)))
                  .assertZero(EngineWorkCounters.VALID_TIME_INTERVAL_REFS, "repeat demand must reuse the candidate set")
                  .assertZero(EngineWorkCounters.VALID_TIME_POSTING_REFS, "repeat demand must reuse posting evidence");
      }
    }

  }

  private static void assertBitemporalStabs(final SirixCompileChain observedChain,
      final SirixQueryContext observedContext, final JsonNodeReadOnlyTrx cursor, final int count,
      final Instant[] outsidePoints) throws Exception {
    for (final Instant point : outsidePoints) {
      for (int mode = 0; mode < 4; mode++) {
        final String expression = bitemporalExpression(point, mode);
        clearInvocations(cursor);
        final var capture =
            INDEX_WORK.call(() -> ((Numeric) new Query(observedChain, "count(" + expression + ")").evaluate(
                observedContext)).intValue());
        assertEquals(0, capture.result());
        assertZeroIndexWork(capture.work(), count, point, mode, "query-count");
        assertZeroObjectReads(cursor, count, point, mode, "query-count");
        clearInvocations(cursor);
        final WorkReport work = INDEX_WORK.run(() -> {
          final Sequence outside = new Query(observedChain, expression).execute(observedContext);
          if (outside != null) {
            try (var iterator = outside.iterate()) {
              assertNull(iterator.next());
            }
          }
        });
        assertZeroIndexWork(work, count, point, mode, "query-first");
        assertZeroObjectReads(cursor, count, point, mode, "query-first");
      }
    }
    for (final Instant point : new Instant[] {Instant.parse("2020-06-01T00:00:00Z"),
        Instant.parse("2020-12-31T23:59:59Z")}) {
      for (int mode = 0; mode < 4; mode++) {
        final String expression = bitemporalExpression(point, mode);
        clearInvocations(cursor);
        final WorkReport positive = INDEX_WORK.run(() -> {
          if (count == 64) {
            assertEquals(count,
                ((Numeric) new Query(observedChain, "count(" + expression + ")").evaluate(observedContext)).intValue());
          } else {
            final Sequence inside = new Query(observedChain, expression).execute(observedContext);
            try (var iterator = inside.iterate()) {
              assertNotNull(iterator.next());
            }
          }
        });
        assertPositiveIndexWork(positive, count);
        assertTimestampReads(cursor, 1, Long.MAX_VALUE);
      }
    }
  }

  private static String bitemporalExpression(final Instant point, final int mode) {
    final String dateTime = "xs:dateTime('" + point + "')";
    final String direct = "jn:open-bitemporal('budget','rows',xs:dateTime('2099-01-01T00:00:00Z')," + dateTime + ")";
    return switch (mode) {
      case 0 -> direct;
      case 1 -> "for $x in " + direct + " where xs:dateTime($x.vf) lt " + dateTime + " return $x";
      case 2 -> "for $x in " + direct + " where " + dateTime + " lt xs:dateTime($x.vt) return $x";
      default -> "for $x in " + direct + " where xs:dateTime($x.vf) lt " + dateTime + " and " + dateTime
          + " lt xs:dateTime($x.vt) return $x";
    };
  }

  private static void assertZeroIndexWork(final WorkReport work, final int count, final Instant point, final int mode,
      final String route) {
    work.assertZero(EngineWorkCounters.VALID_TIME_INTERVAL_REFS, "an empty closed stab must emit no interval refs")
        .assertZero(EngineWorkCounters.VALID_TIME_POSTING_REFS, "an empty closed stab must not expand posting evidence")
        .assertZero(EngineWorkCounters.VALID_TIME_POSTING_LOOKUPS,
            "an empty closed stab must not probe posting evidence")
        .assertZero(EngineWorkCounters.VALID_TIME_EVIDENCE_VISITS, "an empty closed stab must not read posting chunks");
    System.out.printf("valid-time empty stab records=%d point=%s mode=%d route=%s intervalRefs=%d postingRefs=%d%n",
        count, point, mode, route, work.of(EngineWorkCounters.VALID_TIME_INTERVAL_REFS),
        work.of(EngineWorkCounters.VALID_TIME_POSTING_REFS));
  }

  private static void assertPositiveIndexWork(final WorkReport work, final int count) {
    work.assertAtLeast(EngineWorkCounters.VALID_TIME_INTERVAL_REFS, count,
        "a nonempty stab must enumerate its candidates")
        .assertZero(EngineWorkCounters.VALID_TIME_POSTING_REFS,
            "posting checks must not enumerate membership or verification references")
        .assertAtLeast(EngineWorkCounters.VALID_TIME_POSTING_LOOKUPS, 2,
            "nonempty candidates must probe both membership and verification postings")
        .assertAtLeast(EngineWorkCounters.VALID_TIME_EVIDENCE_VISITS, 2,
            "inexact candidates must read both compressed posting chunks");
  }

  private static void assertZeroObjectReads(final JsonNodeReadOnlyTrx cursor, final int count, final Instant point,
      final int mode, final String route) {
    verify(cursor, never()).moveTo(anyLong());
    assertTimestampReads(cursor, 0, 0);
    verify(cursor, never()).getFirstChildKey();
    for (final String method : new String[] {"moveTo", "getFirstChildKey", "getValue"}) {
      final long calls = mockingDetails(cursor).getInvocations()
                                               .stream()
                                               .filter(invocation -> method.equals(invocation.getMethod().getName()))
                                               .count();
      System.out.printf("valid-time empty stab records=%d point=%s mode=%d route=%s %s=%d%n", count, point, mode, route,
          method, calls);
      assertEquals(0, calls);
    }
  }

  private void shredRows(final String json) {
    shredRows(json, VersioningType.SLIDING_SNAPSHOT);
  }

  private void shredRows(final String json, final VersioningType versioning) {
    final Path databasePath = directory.resolve("budget");
    Databases.createJsonDatabase(new DatabaseConfiguration(databasePath));
    try (var database = Databases.openJsonDatabase(databasePath)) {
      database.createResource(ResourceConfiguration.newBuilder("rows")
                                                   .storageType(StorageType.FILE_CHANNEL)
                                                   .validTimePaths("vf", "vt")
                                                   .versioningApproach(versioning)
                                                   .build());
      try (var session = database.beginResourceSession("rows"); var writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json), JsonNodeTrx.Commit.NO);
        writer.commit();
      }
    }
  }

  private static void assertBitemporalBoundaryBudgets(final SirixCompileChain observedChain,
      final SirixQueryContext observedContext, final JsonNodeReadOnlyTrx cursor, final String direct, final int count) {
    for (final String boundary : new String[] {"2020-01-01T00:00:00Z", "2030-01-01T00:00:00Z"}) {
      final int expected = boundary.equals("2020-01-01T00:00:00Z")
          ? count
          : 0;
      final String source = direct.replace("2024-01-01T00:00:00Z", boundary);
      clearInvocations(cursor);
      final Sequence rows = new Query(observedChain, source).execute(observedContext);
      assertNotNull(rows);
      verify(cursor, never()).moveTo(anyLong());
      verify(cursor, never()).getFirstChildKey();
      assertEquals(expected, rows.size().intValue());
      assertEquals(expected,
          ((Numeric) new Query(observedChain, "count(" + source + ")").evaluate(observedContext)).intValue());
      verify(cursor, never()).moveTo(anyLong());
      verify(cursor, never()).getFirstChildKey();
      assertTimestampReads(cursor, 0, 0);
      clearInvocations(cursor);
      try (final var iterator = rows.iterate()) {
        if (expected == 0) {
          assertNull(iterator.next());
          verify(cursor, never()).moveTo(anyLong());
          verify(cursor, never()).getFirstChildKey();
        } else {
          assertNotNull(iterator.next());
          verify(cursor, times(1)).moveTo(anyLong());
          verify(cursor, times(1)).getFirstChildKey();
        }
        assertTimestampReads(cursor, 0, 0);
      }
    }
  }

  private void assertSliceBudget(final int count, final boolean includeUserFunction) {
    final StringBuilder json = new StringBuilder("[");
    for (int i = 0; i < count; i++) {
      if (i != 0) {
        json.append(',');
      }
      json.append("{\"id\":").append(i).append(",\"vf\":\"2020-01-01T00:00:00Z\",\"vt\":\"2030-01-01T00:00:00Z\"}");
    }
    json.append(']');
    shredRows(json.toString());
    try (var store = BasicJsonDBStore.newBuilder().location(directory).storageType(StorageType.FILE_CHANNEL).build();
        var context = SirixQueryContext.createWithJsonStore(store);
        var chain = SirixCompileChain.createWithJsonStore(store)) {
      new Query(chain,
          "let $d := jn:doc('budget','rows') let $i := jn:create-valid-time-index($d) return sdb:commit($d)").evaluate(
              context);
      final JsonDBItem document = store.lookup("budget").getDocument("rows");
      final JsonNodeReadOnlyTrx cursor = mock(JsonNodeReadOnlyTrx.class, delegatesTo(document.getTrx()));
      final JsonDBItem observed =
          mock(JsonDBItem.class, withSettings().extraInterfaces(Array.class).defaultAnswer(delegatesTo(document)));
      doReturn(cursor).when(observed).getTrx();
      doReturn(cursor).when(observed).getTrxUnpositioned();
      final Sequence sequence = ValidTimeIntervalIndex.sequence(observed, Instant.parse("2024-01-01T00:00:00Z"),
          document.getResourceSession().getResourceConfig().getValidTimeConfig(), false, true);
      assertNotNull(sequence);
      try (var iterator = sequence.iterate()) {
        verify(cursor, never()).moveTo(anyLong());
        assertTimestampReads(cursor, 0, 0);
        verify(cursor, never()).isObject();
        verify(cursor, never()).getFirstChildKey();
        assertEquals(count, sequence.size().intValue());
        verify(cursor, never()).moveTo(anyLong()); // parent membership is answered by index postings
        assertTimestampReads(cursor, 0, 0);
        verify(cursor, never()).isObject();
        verify(cursor, never()).getFirstChildKey();
        clearInvocations(cursor);
        assertNotNull(iterator.next());
        verify(cursor, times(1)).moveTo(anyLong());
        verify(cursor, times(1)).getFirstChildKey();
        assertTimestampReads(cursor, 0, 0);
        // A second iteration is independent and early-close never closes the borrowed transaction.
        try (var second = sequence.iterate()) {
          assertEquals(((JsonDBItem) sequence.get(Int32.ONE)).getNodeKey(), ((JsonDBItem) second.next()).getNodeKey());
        }
      }
      assertEquals(count, sequence.size().intValue());
      assertNull(sequence.get(new Int32(count + 1)));
      // Non-vacuity: the same decorated cursor observes a real field read on consumer demand.
      clearInvocations(cursor);
      cursor.moveToFirstChild();
      cursor.moveToRightSibling();
      cursor.getValue();
      assertTimestampReads(cursor, 1, 1);
      clearInvocations(cursor);
      cursor.getValueBytes();
      assertTimestampReads(cursor, 1, 1);
      final JsonDBCollection collection = mock(JsonDBCollection.class, delegatesTo(store.lookup("budget")));
      doReturn(observed).when(collection).getDocument(eq("rows"), any(Instant.class));
      doReturn(observed).when(collection).getDocument(eq("rows"), anyInt());
      final JsonDBStore observedStore = mock(JsonDBStore.class, delegatesTo(store));
      doReturn(collection).when(observedStore).lookup("budget");
      try (var observedContext = SirixQueryContext.createWithJsonStore(observedStore);
          var observedChain = SirixCompileChain.createWithJsonStore(observedStore)) {
        final String direct = "jn:open-bitemporal('budget','rows',xs:dateTime('2099-01-01T00:00:00Z'),"
            + "xs:dateTime('2024-01-01T00:00:00Z'))";
        clearInvocations(cursor);
        assertEquals(count,
            ((Numeric) new Query(observedChain, "count(" + direct + ")").evaluate(observedContext)).intValue());
        verify(cursor, never()).moveTo(anyLong());
        verify(cursor, never()).getFirstChildKey();
        assertTimestampReads(cursor, 0, 0);
        assertBitemporalBoundaryBudgets(observedChain, observedContext, cursor, direct, count);
        clearInvocations(cursor);
        assertEquals(count, ((Numeric) new Query(observedChain, "count(for $x in " + direct + " return $x)").evaluate(
            observedContext)).intValue());
        verify(cursor, never()).moveTo(anyLong());
        verify(cursor, never()).getFirstChildKey();
        assertTimestampReads(cursor, 0, 0);
        final String directSlice =
            "count(for $x in " + direct + " where xs:dateTime('2024-01-01T00:00:00Z') lt xs:dateTime($x.vt) return $x)";
        clearInvocations(cursor);
        assertEquals(count, ((Numeric) new Query(observedChain, directSlice).evaluate(observedContext)).intValue());
        verify(cursor, never()).getFirstChildKey();
        assertTimestampReads(cursor, 0, 0);
        final String plainSlice = "for $x in jn:doc('budget','rows')[] where "
            + "xs:dateTime($x.vf) le xs:dateTime('2024-01-01T00:00:00Z') and "
            + "xs:dateTime('2024-01-01T00:00:00Z') lt xs:dateTime($x.vt) return $x";
        clearInvocations(cursor);
        assertEquals(count,
            ((Numeric) new Query(observedChain, "count(" + plainSlice + ")").evaluate(observedContext)).intValue());
        verify(cursor, never()).getFirstChildKey();
        assertTimestampReads(cursor, 0, 0);
        clearInvocations(cursor);
        final Sequence demanded = new Query(observedChain, plainSlice).execute(observedContext);
        try (var iterator = demanded.iterate()) {
          assertNotNull(iterator.next());
        }
        verify(cursor, atLeast(1)).getFirstChildKey();
        assertTimestampReads(cursor, 0, 0);
        if (!includeUserFunction) {
          return;
        }
        final String[] declarations = new String[130];
        declarations[0] = """
            declare function local:slice($p as xs:dateTime) {
              for $x in jn:open-bitemporal('budget','rows',xs:dateTime('2099-01-01T00:00:00Z'),$p)
              where $p lt xs:dateTime($x.vt) return $x
            };
            """;
        declarations[1] = "declare function local:slice($p as xs:dateTime) { " + plainSlice + " }; ";
        for (int mode = 0; mode < 128; mode++) {
          final String from = comparison("vf", true, (mode & 1) != 0, (mode & 8) != 0, (mode & 32) != 0);
          final String to = comparison("vt", false, (mode & 2) != 0, (mode & 16) != 0, (mode & 64) != 0);
          final String predicate = (mode & 4) == 0
              ? from + " and " + to
              : to + " and " + from;
          declarations[mode + 2] = "declare function local:slice($p as xs:dateTime) { "
              + "for $x in jn:doc('budget','rows')[] where " + predicate + " return $x }; ";
        }
        final String call = "local:slice(xs:dateTime('2024-01-01T00:00:00Z'))";
        for (final String declaration : declarations) {
          clearInvocations(cursor);
          assertEquals(count, ((Numeric) new Query(observedChain, declaration + "count(" + call + ")").evaluate(
              observedContext)).intValue());
          verify(cursor, never()).getFirstChildKey();
          assertTimestampReads(cursor, 0, 0);
          final Sequence wrapped = new Query(observedChain, declaration + call).execute(observedContext);
          final long firstKey;
          try (var iterator = wrapped.iterate()) {
            verify(cursor, never()).getFirstChildKey();
            firstKey = ((JsonDBItem) Objects.requireNonNull(iterator.next())).getNodeKey();
            verify(cursor, times(1)).getFirstChildKey();
          }
          // Closing one reader must not consume the UDF result for another reader or a later count.
          try (var iterator = wrapped.iterate()) {
            assertEquals(firstKey, ((JsonDBItem) Objects.requireNonNull(iterator.next())).getNodeKey());
            verify(cursor, times(2)).getFirstChildKey();
          }
          assertEquals(count, wrapped.size().intValue());
          verify(cursor, times(2)).getFirstChildKey();
          assertTimestampReads(cursor, 0, 0);
          final String typed = declaration + """
              declare function local:typed($p as xs:dateTime) as xs:string* { local:slice($p) };
              count(local:typed(xs:dateTime('2024-01-01T00:00:00Z')))
              """;
          assertEquals(ErrorCode.ERR_ITEM_HAS_NO_TYPED_VALUE, assertThrows(QueryException.class,
              () -> new Query(observedChain, typed).evaluate(observedContext)).getCode());
        }
      }
    }
  }

  private static String comparison(final String field, final boolean start, final boolean strict, final boolean general,
      final boolean mirror) {
    final String operator = general
        ? (strict
            ? "<"
            : "<=")
        : (strict
            ? "lt"
            : "le");
    final String swapped = general
        ? (strict
            ? ">"
            : ">=")
        : (strict
            ? "gt"
            : "ge");
    final String bound = "xs:dateTime($x." + field + ")";
    if (mirror) {
      return start
          ? "$p " + swapped + " " + bound
          : bound + " " + swapped + " $p";
    }
    return start
        ? bound + " " + operator + " $p"
        : "$p " + operator + " " + bound;
  }
}
