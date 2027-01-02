package io.sirix.query.budget;

import static java.util.Objects.requireNonNull;

import io.brackit.query.Query;
import io.brackit.query.jdm.json.Array;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.budget.EngineWorkCounters;
import io.sirix.budget.WorkCapture;
import io.sirix.budget.WorkReport;
import io.sirix.index.projection.ProjectionIndexCatalog;
import io.sirix.index.projection.ProjectionColumnStore;
import io.sirix.index.projection.NumericLane;
import io.sirix.index.projection.ProjectionColumnStore.ColumnSlice;
import io.sirix.index.projection.ProjectionColumnStore.ColumnSegmentFetcher;
import io.sirix.index.projection.ProjectionColumnStore.FillBudgetExceededException;
import io.sirix.index.projection.ProjectionIndexColumnSegmentCodec;
import io.sirix.index.projection.ProjectionIndexHOTStorage;
import io.sirix.index.projection.ProjectionIndexMetadata;
import io.sirix.index.projection.ProjectionSlotLayout;
import io.sirix.index.projection.RowGroupDescriptor;
import io.sirix.index.projection.ProjectionIndexRowGroupPage;
import io.sirix.index.projection.ProjectionIndexRegistry;
import io.sirix.index.projection.ProjectionIndexScan.ColumnPredicate;
import io.sirix.index.projection.ProjectionRecordKeySet.Masks;
import io.sirix.io.StorageType;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.StringBoundProjection;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.SirixStringSerializer;
import io.sirix.query.bench.bitemporal.BitemporalSchema;
import io.sirix.query.function.jn.temporal.ValidTimeIntervalIndex;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.json.JsonDBCollection;
import io.sirix.query.json.JsonDBArray;
import io.sirix.query.json.JsonDBItem;
import io.sirix.query.json.JsonDBStore;
import io.sirix.query.json.ValidTimeIndexes;
import io.sirix.query.scan.SirixVectorizedExecutor;
import io.sirix.query.scan.SirixVectorizedExecutor.ComputedLane;
import io.sirix.query.scan.SirixVectorizedExecutor.GroupRouting;
import io.sirix.query.scan.SirixVectorizedExecutor.GroupMembership;
import it.unimi.dsi.fastutil.longs.LongOpenHashSet;
import io.sirix.query.scan.SirixVectorizedExecutor.ServedGroups;
import io.sirix.index.projection.ProjectionIndexByteScan;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.VersioningType;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.jspecify.annotations.Nullable;

import java.io.ByteArrayOutputStream;
import java.io.PrintWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Arrays;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.Executors;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.withSettings;
import static org.mockito.Mockito.CALLS_REAL_METHODS;

/**
 * The regression this guards: an index-routed grouped aggregate — a grouped FLWOR over
 * {@code jn:open-bitemporal} served from the projection under the valid-time index's row mask —
 * must materialise ZERO record objects (the generic route builds one {@code JsonDBObject} per valid
 * row and reads its fields), and must read ONLY the projection leaves that hold an admitted key
 * (the row source prunes the rest before any column segment is fetched).
 *
 * <p>
 * Fixture: 2,600 segments in three projection leaves; at the queried valid instant only the first
 * leaf's rows are valid, so two of the three leaves must be pruned. The document cursor the opener
 * would navigate is a decorated real transaction: the routed query makes no cursor move and reads
 * no child pointer through it, while the generic reference over the same decorated cursor is the
 * positive control that moves it once per valid row.
 * </p>
 *
 */
@Isolated
final class IndexRoutedGroupWorkBudgetTest {

  private static final String DB = "budgetrt";
  private static final String RES = BitemporalSchema.CONTRACTS;
  private static final int VALID_ROWS = 1_000; // fits within the first 1,024-row projection leaf
  private static final int ROWS = 2_600;

  @TempDir
  Path directory;

  @Test
  void routedGroupReadsOnlyMaskedLeavesAndMaterialisesNoObjects() throws Exception {
    // BoundDocumentHint is a thread-local that no compile clears: a fresh thread is this test's
    // no-binding precondition.
    try (var worker = Executors.newSingleThreadExecutor()) {
      worker.submit(() -> {
        build(false);
        final AtomicInteger implicitReads = new AtomicInteger();
        try (var store = BasicJsonDBStore.newBuilder()
                                         .location(directory)
                                         .storageType(StorageType.FILE_CHANNEL)
                                         .implicitRevisions(session -> {
                                           implicitReads.incrementAndGet();
                                           return 0;
                                         })
                                         .build()) {
          final JsonDBCollection realCollection = store.lookup(DB);
          final JsonDBCollection collection = mock(JsonDBCollection.class, delegatesTo(realCollection));
          final JsonDBStore observedStore = mock(JsonDBStore.class, delegatesTo(store));
          doReturn(collection).when(observedStore).lookup(DB);
          final JsonDBItem document = realCollection.getDocument(RES, 1);
          final JsonNodeReadOnlyTrx cursor = mock(JsonNodeReadOnlyTrx.class, delegatesTo(document.getTrx()));
          final JsonDBItem observed =
              mock(JsonDBItem.class, withSettings().extraInterfaces(Array.class).defaultAnswer(delegatesTo(document)));
          doReturn(cursor).when(observed).getTrx();
          doReturn(cursor).when(observed).getTrxUnpositioned();
          // A collection opens a reader per lookup and the routed source closes it (QRY-804); this
          // double returns one document for every lookup, so the close is only recorded.
          doNothing().when(cursor).close();
          doReturn(observed).when(collection).getDocument(eq(RES), any(Instant.class));
          try (var ctx = SirixQueryContext.createWithJsonStore(observedStore);
              var referenceChain = SirixCompileChain.createWithJsonStoreWithoutAutoWiring(observedStore);
              var chain = SirixCompileChain.createWithJsonStore(observedStore)) {
            final String prolog = """
                declare variable $T := xs:dateTime('2024-02-01T00:00:00Z');
                declare variable $P := xs:dateTime('2024-06-01T00:00:00Z');
                """;
            final String body = """
                for $c in SRC
                let $grade := $c.grade, $qty := $c.qty, $value := $c.cost * $c.qty
                group by $grade
                let $n := count($qty), $exposure := sum($value)
                order by $grade
                return {"grade":$grade,"n":$n,"exposure":$exposure}
                """;
            final String source = "jn:open-bitemporal('" + DB + "','" + RES + "',$T,$P)";
            // Positive control: the generic pipeline over the SAME decorated cursor materialises the
            // valid rows, one cursor move each.
            final WorkCapture.Captured<String> generic =
                WorkCapture.of(QueryWorkCounters.ROUTES)
                           .call(() -> run(referenceChain, ctx, prolog + body.replace("SRC", source)));
            verify(cursor, atLeast(VALID_ROWS)).moveTo(anyLong());
            generic.work()
                   .assertExactly(QueryWorkCounters.GROUP_AGGREGATES, 0, "the reference takes the generic route");
            clearInvocations(cursor);

            final WorkCapture.Captured<String> routed =
                WorkCapture.of(QueryWorkCounters.ROUTES)
                           .and(EngineWorkCounters.PROJECTION_LEAVES_PRUNED)
                           .and(EngineWorkCounters.PROJECTION_BODY_SEGMENTS)
                           .call(() -> run(chain, ctx, prolog + body.replace("SRC", source)));
            assertEquals(generic.result(), routed.result(), "the routed answer must equal the generic one");
            routed.work()
                  .assertExactly(QueryWorkCounters.GROUP_AGGREGATES, 1, "the grouped aggregate must be served")
                  .assertExactly(EngineWorkCounters.PROJECTION_LEAVES_PRUNED, 2,
                      "one mask excludes the two leaves without valid rows")
                  .assertExactly(EngineWorkCounters.PROJECTION_BODY_SEGMENTS, 4,
                      "only the kept leaf supplies grade, qty, cost and the derived qty operand");
            final WorkCapture.Captured<String> empty =
                WorkCapture.of(EngineWorkCounters.PROJECTION_BODY_SEGMENTS)
                           .and(QueryWorkCounters.GROUP_AGGREGATES)
                           .call(() -> run(chain, ctx,
                               prolog.replace("2024-06-01", "2025-01-01") + body.replace("SRC", source)));
            assertEquals("", empty.result());
            empty.work()
                 .assertExactly(EngineWorkCounters.PROJECTION_BODY_SEGMENTS, 0,
                     "an empty source fills no key or operand columns")
                 .assertExactly(QueryWorkCounters.GROUP_AGGREGATES, 1, "the empty source is served");
            // Zero objects: no cursor move and no child-pointer read on the document the opener returns.
            verify(cursor, never()).moveTo(anyLong());
            verify(cursor, never()).getFirstChildKey();
            verify(cursor, atLeastOnce()).close();
            assertEquals(0, implicitReads.get(), "explicit bitemporal serving must not pin its bootstrap hint");
          }
        }
        return null;
      }).get();
    }
  }

  @Test
  void timestampSourceKeepsHistoricalProjectionServingWithoutBootstrapPins() throws Exception {
    // BoundDocumentHint is a thread-local that no compile clears: a fresh thread is this test's
    // no-binding precondition.
    try (var worker = Executors.newSingleThreadExecutor()) {
      worker.submit(() -> {
        build(true);
        final AtomicInteger implicitReads = new AtomicInteger();
        try (var store = BasicJsonDBStore.newBuilder()
                                         .location(directory)
                                         .storageType(StorageType.FILE_CHANNEL)
                                         .implicitRevisions(session -> {
                                           implicitReads.incrementAndGet();
                                           return 0;
                                         })
                                         .build()) {
          final JsonDBCollection realCollection = store.lookup(DB);
          final JsonDBCollection collection = mock(JsonDBCollection.class, delegatesTo(realCollection));
          final JsonDBStore observedStore = mock(JsonDBStore.class, delegatesTo(store));
          doReturn(collection).when(observedStore).lookup(DB);
          final JsonDBItem document = realCollection.getDocument(RES, 1);
          final JsonNodeReadOnlyTrx cursor = mock(JsonNodeReadOnlyTrx.class, delegatesTo(document.getTrx()));
          final JsonDBItem observed = new JsonDBArray(cursor, realCollection);
          doReturn(observed).when(collection).getDocument(eq(RES), any(Instant.class));
          try (var ctx = SirixQueryContext.createWithJsonStore(observedStore);
              var referenceChain = SirixCompileChain.createWithJsonStoreWithoutAutoWiring(observedStore);
              var chain = SirixCompileChain.createWithJsonStore(observedStore)) {
            final String source = "jn:scan-valid-time-index(jn:open('" + DB + "','" + RES
                + "',xs:dateTime('2024-01-15T12:00:00Z')),xs:dateTime('2024-01-20T00:00:00Z'))";
            final String query = "for $c in " + source + " let $grade := $c.grade, $id := $c.id "
                + "group by $grade let $n := count($id) order by $grade return {\"grade\":$grade,\"n\":$n}";
            assertEquals("2600", run(referenceChain, ctx, "count(" + source + ")"));
            final String expected = run(referenceChain, ctx, query);
            verify(cursor, atLeast(ROWS)).moveTo(anyLong());
            clearInvocations(cursor);
            final WorkCapture.Captured<String> served =
                WorkCapture.of(QueryWorkCounters.ROUTES).call(() -> run(chain, ctx, query));
            assertEquals(expected, served.result());
            served.work().assertExactly(QueryWorkCounters.GROUP_AGGREGATES, 1, "the historical group is served");
            verify(cursor, never()).moveTo(anyLong());
            verify(cursor, never()).getFirstChildKey();
            assertEquals(0, implicitReads.get(), "explicit timestamp serving must not pin its bootstrap hint");
          }
        }
        return null;
      }).get();
    }
  }

  @ParameterizedTest
  @CsvSource({"id, true", "id, false", "grade, true", "grade, false"})
  void allKeptMembershipRetainsColdFillsForGroupingAndRepeatedExecutions(final String groupField, final boolean anti)
      throws Exception {
    build(false, 2, VersioningType.FULL);
    try (var store = BasicJsonDBStore.newBuilder().location(directory).storageType(StorageType.FILE_CHANNEL).build();
        var ctx = SirixQueryContext.createWithJsonStore(store)) {
      final var document = store.lookup(DB).getDocument(RES);
      final var session = document.getResourceSession();
      final int revision = document.getTrx().getRevisionNumber();
      final long[] keys = membershipSourceKeys(document);
      assertEquals(2, keys.length);
      Arrays.sort(keys);
      final var handle =
          ProjectionIndexCatalog.lookupCovering(session, session.getResourceConfig().getResource().toString(), revision,
              new String[] {"[]"}, new String[] {"id", groupField, "cost"}, true);
      assertNotNull(handle);
      final var columns = requireNonNull(handle.columnStoreOrNull());
      assertEquals(1, columns.leafCount());
      final int membershipColumn = handle.columnOf("id");
      assertFalse(columns.columnFilled(membershipColumn), "membership starts without decoded resident slices");
      final LongOpenHashSet values = new LongOpenHashSet(anti
          ? new long[] {99}
          : new long[] {1, 2});
      final GroupRouting routing = new GroupRouting(keys, null, new GroupMembership("id", values, anti));
      final String expected = groupField.equals("id")
          ? "{\"key\":1,\"total\":1000} {\"key\":2,\"total\":1037}"
          : "{\"key\":0,\"total\":1000} {\"key\":1,\"total\":1037}";
      final var fetcher = ProjectionIndexCatalog.columnSegmentFetcher(session, revision);
      final var executor = new SirixVectorizedExecutor(session, revision, 1);
      try {
        NumericLane residentLane = null;
        for (int repeat = 0; repeat < 3; repeat++) {
          final WorkCapture.Captured<ServedGroups> served =
              WorkCapture.of(EngineWorkCounters.PROJECTION_BODY_SEGMENTS)
                         .and(EngineWorkCounters.PROJECTION_KEY_SEGMENTS)
                         .and(QueryWorkCounters.GROUP_AGGREGATES)
                         .call(() -> sumCostGroup(executor, ctx, groupField, "key", routing));
          assertGroups(expected, served.result());
          served.work()
                .assertExactly(EngineWorkCounters.PROJECTION_BODY_SEGMENTS, repeat == 0
                    ? groupField.equals("id")
                        ? 2
                        : 3
                    : 0, "cold columns fill once; later membership and grouping reuse resident fills")
                .assertExactly(EngineWorkCounters.PROJECTION_KEY_SEGMENTS, repeat == 0
                    ? 1
                    : 0, "membership and grouping share the resident record keys")
                .assertExactly(QueryWorkCounters.GROUP_AGGREGATES, 1, "membership remains in the grouped route");
          assertTrue(columns.columnFilled(membershipColumn), "membership retains its decoded column");
          final ColumnSlice decoded = columns.column(membershipColumn, fetcher)[0];
          assertNull(decoded.numericValues(), "the resident lane exposes no heap value array");
          assertNotNull(decoded.lane());
          if (repeat == 0) {
            residentLane = decoded.lane();
          } else {
            assertSame(residentLane, decoded.lane(), "repeated membership reuses the decoded value lane");
          }
        }
      } finally {
        executor.close();
      }
    }
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void denseSelectiveMembershipReusesBoundedSnapshots(final VersioningType versioning) throws Exception {
    final int selectedRows = 3 * ProjectionIndexRowGroupPage.MAX_ROWS;
    final int totalRows = 4 * ProjectionIndexRowGroupPage.MAX_ROWS;
    build(false, totalRows, versioning, selectedRows);
    for (final boolean anti : new boolean[] {false, true}) {
      verifyDenseSelectiveMembership(selectedRows, totalRows, anti);
    }
  }

  private void verifyDenseSelectiveMembership(final int selectedRows, final int totalRows, final boolean anti)
      throws Exception {
    clearColdProjectionState();
    try (var store = BasicJsonDBStore.newBuilder().location(directory).storageType(StorageType.FILE_CHANNEL).build();
        var ctx = SirixQueryContext.createWithJsonStore(store);
        var generic = SirixCompileChain.createWithJsonStoreWithoutAutoWiring(store)) {
      final var document = store.lookup(DB).getDocument(RES);
      final var session = document.getResourceSession();
      final int revision = document.getTrx().getRevisionNumber();
      final long[] keys = membershipSourceKeys(document);
      Arrays.sort(keys);
      assertEquals(selectedRows, keys.length);
      final var handle =
          ProjectionIndexCatalog.lookupCovering(session, session.getResourceConfig().getResource().toString(), revision,
              new String[] {"[]"}, new String[] {"id", "grade", "cost"}, true);
      assertNotNull(handle);
      final var columns = requireNonNull(handle.columnStoreOrNull());
      assertEquals(4, columns.leafCount());
      final int membershipColumn = handle.columnOf("id");
      assertFalse(columns.columnFilled(membershipColumn));
      final var executor = new SirixVectorizedExecutor(session, revision, 1);
      try {
        for (int repeat = 0; repeat < 4; repeat++) {
          final boolean narrowed = repeat == 2;
          final LongOpenHashSet values = selectiveMembershipValues(narrowed, anti, selectedRows);
          final String condition = narrowed
              ? (anti
                  ? "not($c.id = (1,1025,2049,4096))"
                  : "$c.id = (1,1025,2049,4096)")
              : (anti
                  ? "$c.id ne 999999"
                  : "$c.id le " + selectedRows);
          final String expected = run(generic, ctx,
              "for $c in jn:open-bitemporal('budgetrt','contracts',xs:dateTime('2024-02-01T00:00:00Z'),"
                  + "xs:dateTime('2024-06-01T00:00:00Z')) where " + condition
                  + " let $grade := $c.grade, $cost := $c.cost group by $grade let $total := sum($cost)"
                  + " order by $grade return {'grade':$grade,'total':$total}");
          final GroupRouting routing = new GroupRouting(keys, null, new GroupMembership("id", values, anti));
          final WorkCapture.Captured<ServedGroups> served =
              WorkCapture.of(EngineWorkCounters.PROJECTION_BODY_SEGMENTS)
                         .and(EngineWorkCounters.PROJECTION_DENSE_ROWS)
                         .and(QueryWorkCounters.GROUP_AGGREGATES)
                         .call(() -> sumCostGroup(executor, ctx, "grade", "grade", routing));
          assertGroups(expected, served.result());
          served.work()
                .assertExactly(EngineWorkCounters.PROJECTION_BODY_SEGMENTS, repeat == 0
                    ? 9
                    : 6, "three selected leaves fill membership once and group/aggregate columns on each execution")
                .assertExactly(EngineWorkCounters.PROJECTION_DENSE_ROWS, repeat == 0
                    ? totalRows
                    : 0, "cached source masks never remap selected keys")
                .assertExactly(QueryWorkCounters.GROUP_AGGREGATES, 1, "selective membership stays fused");
          assertFalse(columns.columnFilled(membershipColumn), "selective reuse never fills the excluded leaf");
        }
      } finally {
        executor.close();
      }
    }
  }

  private static LongOpenHashSet selectiveMembershipValues(final boolean narrowed, final boolean anti,
      final int selectedRows) {
    final LongOpenHashSet values = new LongOpenHashSet();
    if (narrowed) {
      values.add(1);
      values.add(1025);
      values.add(2049);
      values.add(4096);
    } else if (anti) {
      values.add(999999);
    } else {
      for (int value = 1; value <= selectedRows; value++) {
        values.add(value);
      }
    }
    return values;
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void refusedMembershipReusesEvaluationColumnsAndSkipsEmptyAntiReads(final VersioningType versioning)
      throws Exception {
    build(false, ROWS, versioning);
    buildMembershipInner(versioning);
    for (final boolean lateRefusal : new boolean[] {false, true}) {
      for (int mode = 0; mode < 3; mode++) {
        verifyRefusedMembership(lateRefusal, mode);
      }
    }
  }

  private void verifyRefusedMembership(final boolean lateRefusal, final int mode) throws Exception {
    final boolean empty = mode == 2;
    final boolean anti = mode != 1;
    clearColdProjectionState();
    try (var store = BasicJsonDBStore.newBuilder().location(directory).storageType(StorageType.FILE_CHANNEL).build();
        var ctx = SirixQueryContext.createWithJsonStore(store);
        var generic = SirixCompileChain.createWithJsonStoreWithoutAutoWiring(store);
        var chain = SirixCompileChain.createWithJsonStore(store)) {
      final String inner = tailSource("suppliers", empty
          ? "2030-01-01T00:00:00Z"
          : "2024-06-01T00:00:00Z");
      final String query = "let $new := " + inner + " for $a in " + tailSource(RES, "2024-06-01T00:00:00Z") + " where "
          + (anti
              ? "empty"
              : "exists")
          + "(for $b in $new where $b." + (anti
              ? "id"
              : "tier")
          + " eq $a.id return $b)"
          + " let $grade := $a.grade, $cost := $a.cost group by $grade let $total := sum($cost)"
          + " order by $grade return {'grade':$grade,'total':$total}";
      final String expected = run(generic, ctx, query);
      assertFalse(expected.isEmpty());
      final var innerDocument = store.lookup(DB).getDocument("suppliers");
      final long[] innerKeys = ValidTimeIntervalIndex.keys(innerDocument, Instant.parse("2024-06-01T00:00:00Z"), true);
      Arrays.sort(innerKeys);
      assertEquals(1, innerKeys.length);
      final var innerExecutor = new SirixVectorizedExecutor(innerDocument.getResourceSession(),
          innerDocument.getTrx().getRevisionNumber(), 1);
      try {
        assertNotNull(innerExecutor.maskedColumns(new String[] {"[]"}, innerKeys, new String[] {"id", "tier"}));
      } finally {
        innerExecutor.close();
      }
      final var document = store.lookup(DB).getDocument(RES);
      final var session = document.getResourceSession();
      final int revision = document.getTrx().getRevisionNumber();
      final String resourceKey = session.getResourceConfig().getResource().toString();
      final var handle = ProjectionIndexCatalog.lookupCovering(session, resourceKey, revision, new String[] {"[]"},
          new String[] {"id", "grade", "cost"}, true);
      assertNotNull(handle);
      final var columns = requireNonNull(handle.columnStoreOrNull());
      assertEquals(3, columns.leafCount());
      final int id = handle.columnOf("id");
      final int grade = handle.columnOf("grade");
      final int cost = handle.columnOf("cost");
      assertFalse(columns.columnFilled(id));
      final var observedColumns = spy(columns);
      final var observedHandle = mock(handle.getClass(), delegatesTo(handle));
      doReturn(observedColumns).when(observedHandle).columnStoreOrNull();
      if (lateRefusal) {
        // The group routes resolve a long-lane column through the LaneTarget overload (the masked
        // lanes decode into the route's own slab), so that is the call the fill refusal arrives on.
        doThrow(mock(FillBudgetExceededException.class)).when(observedColumns)
                                                        .columnMaskedView(eq(grade), any(), any(), any());
      }
      final long budget = columns.retainedFillBytes() + (columns.recordKeysFilled()
          ? 0L
          : columns.projectedRecordKeysFillBytes()) + columns.projectedColumnFillBytes(id)
          + (lateRefusal
              ? columns.projectedColumnFillBytes(grade) + columns.projectedColumnFillBytes(cost)
              : 0L);
      final long previousBudget = ProjectionColumnStore.setColumnFillBudgetBytesForTesting(budget);
      try (var catalog = mockStatic(ProjectionIndexCatalog.class, CALLS_REAL_METHODS)) {
        catalog.when(() -> ProjectionIndexCatalog.lookupCovering(any(), eq(resourceKey), eq(revision), any(), any()))
               .thenReturn(observedHandle);
        catalog.when(
            () -> ProjectionIndexCatalog.lookupCovering(any(), eq(resourceKey), eq(revision), any(), any(), eq(true)))
               .thenReturn(observedHandle);
        assertTrue(observedColumns.columnsFitWithinBudget(new int[] {id, ProjectionColumnStore.KEYS_COLUMN}, -1));
        assertEquals(lateRefusal,
            observedColumns.columnsFitWithinBudget(new int[] {grade, cost, ProjectionColumnStore.KEYS_COLUMN}, -1));
        final WorkCapture.Captured<String> actual = WorkCapture.of(EngineWorkCounters.PROJECTION_BODY_SEGMENTS)
                                                               .and(QueryWorkCounters.GROUP_AGGREGATES_DECLINED)
                                                               .and(QueryWorkCounters.GROUP_AGGREGATES_FAILED)
                                                               .call(() -> run(chain, ctx, query));
        assertEquals(expected, actual.result());
        actual.work()
              .assertExactly(EngineWorkCounters.PROJECTION_BODY_SEGMENTS, empty
                  ? 0
                  : 1, "a sparse membership column loads once across refusal and fallback, or never for empty anti")
              .assertExactly(QueryWorkCounters.GROUP_AGGREGATES_DECLINED, empty
                  ? 1
                  : 2, "normalized empty anti skips membership fallback; nonempty membership tries both routed stages")
              .assertExactly(QueryWorkCounters.GROUP_AGGREGATES_FAILED, 0, "budget refusal is an ordinary decline");
        verify(observedColumns, empty
            ? never()
            : times(1)).columnMaskedView(eq(id), any(), any(), any());
        assertFalse(observedColumns.columnFilled(id), "the sparse source never fills excluded membership leaves");
      } finally {
        ProjectionColumnStore.setColumnFillBudgetBytesForTesting(previousBudget);
      }
    }
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void membershipMapsTheOuterSourceOnce(final VersioningType versioning) throws Exception {
    build(false, ROWS, versioning);
    try (var store = BasicJsonDBStore.newBuilder().location(directory).storageType(StorageType.FILE_CHANNEL).build();
        var ctx = SirixQueryContext.createWithJsonStore(store);
        var generic = SirixCompileChain.createWithJsonStoreWithoutAutoWiring(store)) {
      final var document = store.lookup(DB).getDocument(RES);
      final var session = document.getResourceSession();
      final int revision = document.getTrx().getRevisionNumber();
      final long[] keys = membershipSourceKeys(document);
      assertEquals(VALID_ROWS, keys.length, "route exactly the reference query's valid-time slice");
      Arrays.sort(keys);
      final LongOpenHashSet values = new LongOpenHashSet(1);
      values.add(1L);
      final GroupRouting routing = new GroupRouting(keys, null, new GroupMembership("id", values, true));
      final String query =
          """
              for $c in jn:open-bitemporal('budgetrt','contracts',xs:dateTime('2024-02-01T00:00:00Z'),xs:dateTime('2024-06-01T00:00:00Z'))
              where $c.id ne 1
              let $grade := $c.grade, $qty := $c.qty, $cost := $c.cost
              group by $grade
              let $n := count($qty), $total := sum($cost)
              order by $grade
              return {"grade":$grade,"n":$n,"total":$total}
              """;
      final String expected = run(generic, ctx, query);
      final var executor = new SirixVectorizedExecutor(session, revision, 1);
      try {
        final WorkCapture.Captured<ServedGroups> served =
            WorkCapture.of(EngineWorkCounters.PROJECTION_DENSE_ROWS)
                       .and(EngineWorkCounters.PROJECTION_BODY_SEGMENTS)
                       .and(QueryWorkCounters.GROUP_AGGREGATES)
                       .call(() -> executor.executeGroupByAggregate(ctx, new String[] {"[]"}, null,
                           new String[] {"grade"}, new String[] {"grade"}, new String[] {"count", "sum"},
                           new String[] {"qty", "cost"}, new String[] {"n", "total"}, new int[] {0},
                           new boolean[] {true}, new boolean[] {true}, -1L, null, null, null, null, null, null, null,
                           null, null, null, routing));
        assertGroups(expected, served.result());
        served.work()
              .assertExactly(EngineWorkCounters.PROJECTION_DENSE_ROWS, ROWS,
                  "membership reuses one outer source mapping, without mapping a selected-key array")
              .assertExactly(EngineWorkCounters.PROJECTION_BODY_SEGMENTS, 4,
                  "only the source leaf supplies membership, group and aggregate columns")
              .assertExactly(QueryWorkCounters.GROUP_AGGREGATES, 1, "membership is served in the grouped route");
      } finally {
        executor.close();
      }
    }
  }

  @Test
  void persistedOrderExceptionPrunesLeavesWithoutSelectedRows() throws Exception {
    build(true);
    try (var store = BasicJsonDBStore.newBuilder().location(directory).storageType(StorageType.FILE_CHANNEL).build();
        var ctx = SirixQueryContext.createWithJsonStore(store);
        var referenceChain = SirixCompileChain.createWithJsonStoreWithoutAutoWiring(store);
        var chain = SirixCompileChain.createWithJsonStore(store)) {
      final String query =
          """
              for $c in jn:open-bitemporal('budgetrt','contracts',xs:dateTime('2024-02-01T00:00:00Z'),xs:dateTime('2024-06-01T00:00:00Z'))
              let $grade := $c.grade, $qty := $c.qty, $value := $c.cost * $c.qty
              group by $grade
              let $n := count($qty), $exposure := sum($value)
              order by $grade
              return {"grade":$grade,"n":$n,"exposure":$exposure}
              """;
      final WorkCapture.Captured<String> routed = WorkCapture.of(EngineWorkCounters.PROJECTION_BODY_SEGMENTS)
                                                             .and(QueryWorkCounters.GROUP_AGGREGATES)
                                                             .call(() -> run(chain, ctx, query));
      assertEquals("{\"grade\":0,\"n\":1,\"exposure\":13200}", routed.result());
      routed.work()
            .assertExactly(QueryWorkCounters.GROUP_AGGREGATES, 1, "the reordered source is served")
            .assertExactly(EngineWorkCounters.PROJECTION_BODY_SEGMENTS, 4,
                "only the leaf with the selected row supplies key and operand bodies");
      assertEquals(run(referenceChain, ctx, query), routed.result());
    }
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void sparseColdAndWarmSelectionsUsePersistedLookup(final VersioningType versioning) throws Exception {
    final int rows = 32_000;
    build(true, rows, versioning);
    try (var store = BasicJsonDBStore.newBuilder().location(directory).storageType(StorageType.FILE_CHANNEL).build();
        var ctx = SirixQueryContext.createWithJsonStore(store);
        var referenceChain = SirixCompileChain.createWithJsonStoreWithoutAutoWiring(store);
        var chain = SirixCompileChain.createWithJsonStore(store)) {
      final String source = "jn:open-bitemporal('budgetrt','contracts',xs:dateTime('2024-02-01T00:00:00Z'),"
          + "xs:dateTime('2024-06-01T00:00:00Z'))";
      final String query =
          "for $c in " + source + " let $grade := $c.grade, $qty := $c.qty, $value := $c.cost * $c.qty group by $grade"
              + " order by $grade return {'grade':$grade,'n':count($qty),'exposure':sum($value)}";
      for (int repeat = 0; repeat < 4; repeat++) {
        final WorkCapture.Captured<String> result = WorkCapture.of(EngineWorkCounters.PROJECTION_LOOKUP_DESCRIPTORS)
                                                               .and(EngineWorkCounters.PROJECTION_LOOKUP_KEYS)
                                                               .and(EngineWorkCounters.PROJECTION_KEY_SEGMENTS)
                                                               .and(EngineWorkCounters.PROJECTION_DENSE_ROWS)
                                                               .and(EngineWorkCounters.PROJECTION_BODY_SEGMENTS)
                                                               .and(QueryWorkCounters.GROUP_AGGREGATES)
                                                               .call(() -> run(chain, ctx, query));
        assertEquals("{\"grade\":0,\"n\":1,\"exposure\":13200}", result.result());
        result.work()
              .assertExactly(QueryWorkCounters.GROUP_AGGREGATES, 1, "the one-key grouping is served")
              .assertExactly(EngineWorkCounters.PROJECTION_LOOKUP_DESCRIPTORS, 1, "only the selected leaf is located")
              .assertExactly(EngineWorkCounters.PROJECTION_LOOKUP_KEYS, 1, "lookup reads one KEYS segment")
              .assertBetween(EngineWorkCounters.PROJECTION_KEY_SEGMENTS, 1, 1,
                  "predicate KEYS are confined to that leaf")
              .assertExactly(EngineWorkCounters.PROJECTION_DENSE_ROWS, 0,
                  "neither cold nor warm selection walks all rows")
              .assertExactly(EngineWorkCounters.PROJECTION_BODY_SEGMENTS, 4,
                  "repeated masked requests fetch only the selected key and operands");
      }
      assertEquals(run(referenceChain, ctx, query), run(chain, ctx, query));
      final var document = store.lookup(DB).getDocument(RES);
      final var session = document.getTrx().getResourceSession();
      final int revision = document.getTrx().getRevisionNumber();
      final var handle = ProjectionIndexCatalog.lookupCovering(session,
          session.getResourceConfig().getResource().toString(), revision, new String[] {"[]"}, new String[] {"cost"});
      assertNotNull(handle);
      assertEquals(0, handle.slicedRouteTick(), "masked requests never enter whole-projection promotion");
      assertFalse(handle.payloadsMaterialized());
      final var columns = handle.columnStoreOrNull();
      assertNotNull(columns);
      assertTrue(columns.leafCount() >= 32);
      final var fetcher = ProjectionIndexCatalog.columnSegmentFetcher(session, revision);
      final LongArrayList all = new LongArrayList(rows + 1);
      for (final long[] leaf : columns.recordKeys(fetcher)) {
        all.addElements(all.size(), leaf);
      }
      final long[] keys = all.toLongArray();
      Arrays.sort(keys);
      final WorkCapture.Captured<ColumnPredicate> dense =
          WorkCapture.of(EngineWorkCounters.PROJECTION_DENSE_ROWS)
                     .and(EngineWorkCounters.PROJECTION_KEY_SET_ADVANCES)
                     .call(() -> ColumnPredicate.recordKeysIn(keys, columns, fetcher));
      dense.work()
           .assertExactly(EngineWorkCounters.PROJECTION_DENSE_ROWS, rows + 1, "dense construction visits each row once")
           .assertAtMost(EngineWorkCounters.PROJECTION_KEY_SET_ADVANCES, rows + 1 + columns.leafCount(),
               "dense advances remain linear");
      final Masks sparse = fetcher.recordKeyMasks(handle.defId(), keys);
      final Masks denseMasks =
          requireNonNull(dense.result().keyMasks, "the dense fixture predicate must carry prepared masks");
      assertEquals(sparse.physicalSlots(), denseMasks.physicalSlots());
      assertEquals(sparse.byFirstKey().size(), denseMasks.byFirstKey().size());
      for (final var entry : sparse.byFirstKey().long2ObjectEntrySet()) {
        assertArrayEquals(entry.getValue(), denseMasks.byFirstKey().get(entry.getLongKey()));
      }
    }
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void correlatedGlobalKeyKeepsItsMaskOnDenseGrouping(final VersioningType versioning) throws Exception {
    final String previous = System.getProperty("sirix.projection.globalDict");
    System.setProperty("sirix.projection.globalDict", "always");
    try {
      build(true, ROWS, versioning);
      try (var store = BasicJsonDBStore.newBuilder().location(directory).storageType(StorageType.FILE_CHANNEL).build();
          var ctx = SirixQueryContext.createWithJsonStore(store);
          var referenceChain = SirixCompileChain.createWithJsonStoreWithoutAutoWiring(store);
          var chain = SirixCompileChain.createWithJsonStore(store)) {
        final String source =
            "jn:open-bitemporal('budgetrt','contracts',xs:dateTime($e.ts)," + "xs:dateTime('2024-06-01T00:00:00Z'))";
        final String query = "for $e in [{\"epoch\":0,\"ts\":\"2024-02-01T00:00:00Z\"}][] for $c in " + source
            + " let $epoch := $e.epoch, $until := $c.vt, $cost := $c.cost group by $epoch, $until"
            + " let $total := sum($cost) order by $epoch, $until return {'epoch':$epoch,'until':$until,'total':$total}";
        final String expected = run(referenceChain, ctx, query);
        assertEquals("{\"epoch\":0,\"until\":\"2025-01-01T00:00:00Z\",\"total\":1100}", expected);
        for (int repeat = 0; repeat < 4; repeat++) {
          final WorkCapture.Captured<String> result = WorkCapture.of(EngineWorkCounters.PROJECTION_BODY_SEGMENTS)
                                                                 .and(QueryWorkCounters.GROUP_DENSE)
                                                                 .call(() -> run(chain, ctx, query));
          assertEquals(expected, result.result());
          result.work()
                .assertExactly(QueryWorkCounters.GROUP_DENSE, 1, "the correlated inner grouping takes the dense arm")
                .assertExactly(EngineWorkCounters.PROJECTION_BODY_SEGMENTS, 2,
                    "only the selected leaf supplies the global key and cost");
        }
      }
    } finally {
      restoreProperty("sirix.projection.globalDict", previous);
    }
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void cappedCompositeMasksDeclineBeforeWholeLeafMaterialization(final VersioningType versioning) throws Exception {
    final String previous = System.getProperty("sirix.projection.globalDict");
    System.setProperty("sirix.projection.globalDict", "never");
    try {
      build(true, ROWS, versioning);
      try (var store = BasicJsonDBStore.newBuilder().location(directory).storageType(StorageType.FILE_CHANNEL).build();
          var ctx = SirixQueryContext.createWithJsonStore(store);
          var referenceChain = SirixCompileChain.createWithJsonStoreWithoutAutoWiring(store);
          var chain = SirixCompileChain.createWithJsonStore(store)) {
        final var document = store.lookup(DB).getDocument(RES);
        final var session = document.getTrx().getResourceSession();
        final int revision = document.getTrx().getRevisionNumber();
        final var handle = ProjectionIndexCatalog.lookupCovering(session,
            session.getResourceConfig().getResource().toString(), revision, new String[] {"[]"}, new String[] {"cost"});
        assertNotNull(handle);
        final var columns = handle.columnStoreOrNull();
        assertNotNull(columns);
        final var fetcher = ProjectionIndexCatalog.columnSegmentFetcher(session, revision);
        final long[] keys = {columns.recordKeysMasked(fetcher, new long[] {2L})[1][0]};
        final var executor = new SirixVectorizedExecutor(session, revision, 1);
        try {
          for (final String[] fields : new String[][] {{"grade", "sid"}, {"vf", "vt"}}) {
            final boolean dictionary = fields[0].equals("vf");
            if (dictionary) {
              assertEquals(ProjectionIndexRowGroupPage.COLUMN_KIND_STRING_DICT,
                  handle.columnKindOf(handle.columnOf(fields[0])));
              assertEquals(ProjectionIndexRowGroupPage.COLUMN_KIND_STRING_DICT,
                  handle.columnKindOf(handle.columnOf(fields[1])));
            }
            final String source = "jn:open-bitemporal('budgetrt','contracts',xs:dateTime('2024-02-01T00:00:00Z'),"
                + "xs:dateTime('2024-06-01T00:00:00Z'))";
            final String body = "for $c in " + source + " let $k1 := $c." + fields[0] + ", $k2 := $c." + fields[1]
                + ", $cost := $c.cost group by $k1,$k2 let $total := sum($cost) order by $k1,$k2"
                + " return {'k1':$k1,'k2':$k2,'total':$total}";
            final String query = "subsequence(" + body + ",1,10)";
            final String expected = run(referenceChain, ctx, query);
            assertEquals(dictionary
                ? "{\"k1\":\"2024-01-01T00:00:00Z\",\"k2\":\"2025-01-01T00:00:00Z\",\"total\":1100}"
                : "{\"k1\":0,\"k2\":6,\"total\":1100}", expected);
            final @Nullable ServedGroups[] directResult = new ServedGroups[1];
            for (int repeat = 0; repeat < 4; repeat++) {
              final WorkReport direct =
                  WorkCapture.of(EngineWorkCounters.PROJECTION_BODY_SEGMENTS)
                             .and(QueryWorkCounters.GROUP_AGGREGATES_DECLINED)
                             .and(QueryWorkCounters.GROUP_AGGREGATES_FAILED)
                             .run(() -> directResult[0] = executor.executeGroupByAggregate(ctx, new String[] {"[]"},
                                 null, fields, new String[] {"k1", "k2"}, new String[] {"sum"}, new String[] {"cost"},
                                 new String[] {"total"}, new int[] {0, 1}, new boolean[] {true, true},
                                 new boolean[] {true, true}, 10L, null, null, null, null, null, null, null, null, null,
                                 null, new GroupRouting(keys, null)));
              assertNull(directResult[0]);
              direct.assertExactly(EngineWorkCounters.PROJECTION_BODY_SEGMENTS, 0,
                  "decline precedes whole-leaf fetches")
                    .assertExactly(QueryWorkCounters.GROUP_AGGREGATES_DECLINED, 1, "capped composite mask declines")
                    .assertExactly(QueryWorkCounters.GROUP_AGGREGATES_FAILED, 0,
                        "decline is an ordinary route decision");
              final WorkCapture.Captured<String> fallback = WorkCapture.of(EngineWorkCounters.PROJECTION_BODY_SEGMENTS)
                                                                       .and(QueryWorkCounters.GROUP_AGGREGATES_DECLINED)
                                                                       .and(QueryWorkCounters.GROUP_AGGREGATES)
                                                                       .call(() -> run(chain, ctx, query));
              assertEquals(expected, fallback.result());
              fallback.work()
                      .assertExactly(EngineWorkCounters.PROJECTION_BODY_SEGMENTS, 0,
                          "fallback fetches no projection bodies")
                      .assertExactly(QueryWorkCounters.GROUP_AGGREGATES_DECLINED, 1, "compiled capped mask declines")
                      .assertExactly(QueryWorkCounters.GROUP_AGGREGATES, 0, "generic fallback supplies the result");
              assertFalse(handle.payloadsMaterialized());
            }
          }
        } finally {
          executor.close();
        }
      }
    } finally {
      restoreProperty("sirix.projection.globalDict", previous);
    }
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void maskedDictionaryDistinctDeclinesBeforeWholeLeafFallback(final VersioningType versioning) throws Exception {
    final String previous = System.getProperty("sirix.projection.globalDict");
    System.setProperty("sirix.projection.globalDict", "never");
    try {
      build(true, ROWS, versioning);
      try (var store = BasicJsonDBStore.newBuilder().location(directory).storageType(StorageType.FILE_CHANNEL).build();
          var ctx = SirixQueryContext.createWithJsonStore(store)) {
        final var document = store.lookup(DB).getDocument(RES);
        final var session = document.getTrx().getResourceSession();
        final int revision = document.getTrx().getRevisionNumber();
        final var handle = ProjectionIndexCatalog.lookupCovering(session,
            session.getResourceConfig().getResource().toString(), revision, new String[] {"[]"}, new String[] {"vf"});
        assertNotNull(handle);
        assertEquals(ProjectionIndexRowGroupPage.COLUMN_KIND_STRING_DICT, handle.columnKindOf(handle.columnOf("vf")));
        final var fetcher = ProjectionIndexCatalog.columnSegmentFetcher(session, revision);
        final long[] keys = {handle.columnStoreOrNull().recordKeysMasked(fetcher, new long[] {2L})[1][0]};
        final var executor = new SirixVectorizedExecutor(session, revision, 1);
        final long previousBudget = ProjectionColumnStore.setColumnFillBudgetBytesForTesting(1L);
        try {
          final @Nullable ServedGroups[] result = new ServedGroups[1];
          for (int repeat = 0; repeat < 4; repeat++) {
            final WorkReport work =
                WorkCapture.of(EngineWorkCounters.PROJECTION_BODY_SEGMENTS)
                           .and(QueryWorkCounters.GROUP_AGGREGATES_DECLINED)
                           .and(QueryWorkCounters.GROUP_AGGREGATES_FAILED)
                           .run(() -> result[0] =
                               group(executor, ctx, "count-distinct", "vf", new GroupRouting(keys, null)));
            assertNull(result[0]);
            work.assertExactly(EngineWorkCounters.PROJECTION_BODY_SEGMENTS, 0, "no column body is fetched")
                .assertExactly(QueryWorkCounters.GROUP_AGGREGATES_DECLINED, 1, "the unsupported masked arm declines")
                .assertExactly(QueryWorkCounters.GROUP_AGGREGATES_FAILED, 0, "a budget refusal is an ordinary decline");
          }
          assertFalse(handle.payloadsMaterialized());
          assertEquals(0, handle.slicedRouteTick());
        } finally {
          ProjectionColumnStore.setColumnFillBudgetBytesForTesting(previousBudget);
          executor.close();
        }
      }
    } finally {
      restoreProperty("sirix.projection.globalDict", previous);
    }
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void maskedWindowBudgetDeclinesBeforeActualBodyRequests(final VersioningType versioning) throws Exception {
    build(true, 32_000, versioning);
    ProjectionIndexRegistry.clear();
    ProjectionIndexCatalog.clearCache();
    Databases.clearGlobalCaches();
    try (var store = BasicJsonDBStore.newBuilder().location(directory).storageType(StorageType.FILE_CHANNEL).build();
        var ctx = SirixQueryContext.createWithJsonStore(store);
        var referenceChain = SirixCompileChain.createWithJsonStoreWithoutAutoWiring(store);
        var chain = SirixCompileChain.createWithJsonStore(store)) {
      final var document = store.lookup(DB).getDocument(RES);
      final var session = document.getTrx().getResourceSession();
      final int revision = document.getTrx().getRevisionNumber();
      final var handle = ProjectionIndexCatalog.lookupCovering(session,
          session.getResourceConfig().getResource().toString(), revision, new String[] {"[]"}, new String[] {"cost"});
      assertNotNull(handle);
      final var columns = handle.columnStoreOrNull();
      assertNotNull(columns);
      assertTrue(columns.leafCount() >= 32);
      final var realFetcher = ProjectionIndexCatalog.columnSegmentFetcher(session, revision);
      final long[] keys = {columns.recordKeysMasked(realFetcher, new long[] {2L})[1][0]};
      final AtomicInteger bodyRequests = new AtomicInteger();
      final ColumnSegmentFetcher observedFetcher = mock(ColumnSegmentFetcher.class, delegatesTo(realFetcher));
      doAnswer(invocation -> {
        final int from = invocation.getArgument(2);
        final int to = invocation.getArgument(3);
        final byte[][] out = invocation.getArgument(4);
        realFetcher.fetchSlotRange(invocation.getArgument(0), invocation.getArgument(1), from, to, out);
        countBodyRequests(out, from, to, bodyRequests);
        return null;
      }).when(observedFetcher).fetchSlotRange(anyInt(), any(), anyInt(), anyInt(), any());
      doAnswer(invocation -> {
        final int from = invocation.getArgument(1);
        final int to = invocation.getArgument(2);
        final byte[][] out = invocation.getArgument(3);
        realFetcher.fetchRange(invocation.getArgument(0), from, to, out);
        countBodyRequests(out, from, to, bodyRequests);
        return null;
      }).when(observedFetcher).fetchRange(any(), anyInt(), anyInt(), any());
      doAnswer(invocation -> {
        final byte[][] out = requireNonNull(realFetcher.fetchAll(invocation.getArgument(0)),
            "the observed fixture fetch must return its segments");
        countBodyRequests(out, 0, out.length, bodyRequests);
        return out;
      }).when(observedFetcher).fetchAll(any());
      // Positive control: a real BODY fetch is visible even when the work counter misses it.
      try (var access = columns.windowedLeafAccess(observedFetcher, null, 1)) {
        access.slice(handle.columnOf("cost"), 1);
      }
      assertEquals(1, bodyRequests.get());
      final var observedColumns = spy(columns);
      final var observedHandle = mock(handle.getClass(), delegatesTo(handle));
      doReturn(observedColumns).when(observedHandle).columnStoreOrNull();
      // Static mocks are caller-thread scoped; bind the probe to worker accesses as well.
      doAnswer(invocation -> columns.windowedLeafAccess(observedFetcher, invocation.getArgument(1),
          invocation.getArgument(2), invocation.getArgument(3))).when(observedColumns)
                                                                .windowedLeafAccess(any(), any(), anyInt(), anyInt());
      final String source = "jn:open-bitemporal('budgetrt','contracts',xs:dateTime('2024-02-01T00:00:00Z'),"
          + "xs:dateTime('2024-06-01T00:00:00Z'))";
      final String query = "for $c in " + source + " let $grade := $c.grade group by $grade"
          + " order by $grade return {'grade':$grade,'n':sum($c.cost)}";
      final String expected = run(referenceChain, ctx, query);
      assertEquals("{\"grade\":0,\"n\":1100}", expected);
      final var executor = new SirixVectorizedExecutor(session, revision, 1);
      final long previousBudget = ProjectionColumnStore.setColumnFillBudgetBytesForTesting(1L);
      try (var catalog = mockStatic(ProjectionIndexCatalog.class, CALLS_REAL_METHODS)) {
        catalog.when(() -> ProjectionIndexCatalog.lookupCovering(eq(session), anyString(), eq(revision), any(), any()))
               .thenReturn(observedHandle);
        catalog.when(
            () -> ProjectionIndexCatalog.lookupCovering(eq(session), anyString(), eq(revision), any(), any(), eq(true)))
               .thenReturn(observedHandle);
        catalog.when(() -> ProjectionIndexCatalog.columnSegmentFetcher(session, revision)).thenReturn(observedFetcher);
        final @Nullable ServedGroups[] result = new ServedGroups[1];
        for (int repeat = 0; repeat < 4; repeat++) {
          bodyRequests.set(0);
          final WorkReport work =
              WorkCapture.of(QueryWorkCounters.GROUP_AGGREGATES_DECLINED)
                         .and(QueryWorkCounters.GROUP_AGGREGATES_FAILED)
                         .run(() -> result[0] = group(executor, ctx, "sum", "cost", new GroupRouting(keys, null)));
          assertAll(() -> assertNull(result[0], "a masked request must decline the unmasked window decoder"),
              () -> assertEquals(0, bodyRequests.get(), "decline must precede actual BODY requests"));
          work.assertExactly(QueryWorkCounters.GROUP_AGGREGATES_DECLINED, 1, "the unsupported masked arm declines")
              .assertExactly(QueryWorkCounters.GROUP_AGGREGATES_FAILED, 0, "a budget refusal is an ordinary decline");
          final WorkCapture.Captured<String> fallback = WorkCapture.of(QueryWorkCounters.GROUP_AGGREGATES_DECLINED)
                                                                   .and(QueryWorkCounters.GROUP_AGGREGATES)
                                                                   .call(() -> run(chain, ctx, query));
          assertEquals(expected, fallback.result(), "generic fallback preserves the query result");
          fallback.work()
                  .assertExactly(QueryWorkCounters.GROUP_AGGREGATES_DECLINED, 1, "the compiled request declines")
                  .assertExactly(QueryWorkCounters.GROUP_AGGREGATES, 0, "the generic fallback supplies the result");
          assertEquals(0, bodyRequests.get(), "fallback fetches no projection BODY segments");
        }
        assertFalse(handle.payloadsMaterialized());
        assertEquals(0, handle.slicedRouteTick());
      } finally {
        ProjectionColumnStore.setColumnFillBudgetBytesForTesting(previousBudget);
        executor.close();
      }
    }
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void maskedBudgetReentryStopsBeforeWholeLeafFetch(final VersioningType versioning) throws Exception {
    build(true, ROWS, versioning);
    try (var store = BasicJsonDBStore.newBuilder().location(directory).storageType(StorageType.FILE_CHANNEL).build();
        var ctx = SirixQueryContext.createWithJsonStore(store)) {
      final var document = store.lookup(DB).getDocument(RES);
      final var session = document.getTrx().getResourceSession();
      final int revision = document.getTrx().getRevisionNumber();
      final var handle = ProjectionIndexCatalog.lookupCovering(session,
          session.getResourceConfig().getResource().toString(), revision, new String[] {"[]"}, new String[] {"cost"});
      assertNotNull(handle);
      final var realFetcher = ProjectionIndexCatalog.columnSegmentFetcher(session, revision);
      final var columns = handle.columnStoreOrNull();
      final long[] keys = {columns.recordKeysMasked(realFetcher, new long[] {2L})[1][0]};
      final var refusing = spy(columns);
      final var observedHandle = mock(handle.getClass(), delegatesTo(handle));
      doReturn(refusing).when(observedHandle).columnStoreOrNull();
      doThrow(mock(FillBudgetExceededException.class)).when(refusing).columnMaskedView(anyInt(), any(), any(), any());
      final var executor = new SirixVectorizedExecutor(session, revision, 1);
      try (var catalog = mockStatic(ProjectionIndexCatalog.class, CALLS_REAL_METHODS)) {
        catalog.when(() -> ProjectionIndexCatalog.lookupCovering(eq(session), anyString(), eq(revision), any(), any()))
               .thenReturn(observedHandle);
        catalog.when(
            () -> ProjectionIndexCatalog.lookupCovering(eq(session), anyString(), eq(revision), any(), any(), eq(true)))
               .thenReturn(observedHandle);
        final @Nullable ServedGroups[] result = new ServedGroups[1];
        for (int repeat = 0; repeat < 4; repeat++) {
          clearInvocations(refusing);
          final WorkReport work =
              WorkCapture.of(EngineWorkCounters.PROJECTION_BODY_SEGMENTS)
                         .and(QueryWorkCounters.GROUP_AGGREGATES_DECLINED)
                         .and(QueryWorkCounters.GROUP_AGGREGATES_FAILED)
                         .run(() -> result[0] = group(executor, ctx, "sum", "cost", new GroupRouting(keys, null)));
          assertNull(result[0]);
          work.assertExactly(QueryWorkCounters.GROUP_AGGREGATES_DECLINED, 1, "the resident fill refusal declines once")
              .assertExactly(QueryWorkCounters.GROUP_AGGREGATES_FAILED, 0, "budget refusals do not count as defects")
              .assertExactly(EngineWorkCounters.PROJECTION_BODY_SEGMENTS, 0, "neither retry reads a body");
          verify(refusing).columnMaskedView(anyInt(), any(), any(), any());
          verify(refusing, never()).windowedLeafAccess(any(), any(), anyInt(), anyInt());
        }
        assertFalse(handle.payloadsMaterialized());
        assertEquals(0, handle.slicedRouteTick());
      } finally {
        executor.close();
      }
    }
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void computedResidencyPricesEveryOperandAndDerivedBuffer(final VersioningType versioning) throws Exception {
    build(true, ROWS, versioning);
    try (var store = BasicJsonDBStore.newBuilder().location(directory).storageType(StorageType.FILE_CHANNEL).build();
        var ctx = SirixQueryContext.createWithJsonStore(store)) {
      final var document = store.lookup(DB).getDocument(RES);
      final var session = document.getTrx().getResourceSession();
      final int revision = document.getTrx().getRevisionNumber();
      final var handle =
          ProjectionIndexCatalog.lookupCovering(session, session.getResourceConfig().getResource().toString(), revision,
              new String[] {"[]"}, new String[] {"cost", "qty"});
      assertNotNull(handle);
      final var columns = handle.columnStoreOrNull();
      final var fetcher = ProjectionIndexCatalog.columnSegmentFetcher(session, revision);
      columns.column(handle.columnOf("grade"), fetcher);
      columns.column(handle.columnOf("cost"), fetcher);
      final long qtyBytes = columns.projectedColumnFillBytes(handle.columnOf("qty"));
      long derivedBytes = 0L;
      for (int leaf = 0; leaf < columns.rowGroupCount(); leaf++) {
        final long rows = columns.rowCount(leaf);
        derivedBytes += (rows + ((rows + 63L) >>> 6)) * Long.BYTES;
      }
      final var observedColumns = spy(columns);
      final var observedHandle = mock(handle.getClass(), delegatesTo(handle));
      doReturn(observedColumns).when(observedHandle).columnStoreOrNull();
      final ComputedLane lane = new ComputedLane(new String[] {"cost", "qty"},
          new int[] {0, 1, ProjectionIndexByteScan.COMPUTED_OP_MUL}, new long[0]);
      final long retained = columns.retainedFillBytes();
      final var executor = new SirixVectorizedExecutor(session, revision, 1);
      final long previousBudget = ProjectionColumnStore.setColumnFillBudgetBytesForTesting(retained + qtyBytes - 1);
      try (var catalog = mockStatic(ProjectionIndexCatalog.class, CALLS_REAL_METHODS)) {
        catalog.when(() -> ProjectionIndexCatalog.lookupCovering(eq(session), anyString(), eq(revision), any(), any()))
               .thenReturn(observedHandle);
        catalog.when(
            () -> ProjectionIndexCatalog.lookupCovering(eq(session), anyString(), eq(revision), any(), any(), anyBoolean()))
               .thenReturn(observedHandle);
        final @Nullable ServedGroups[] result = new ServedGroups[1];
        for (final long remainder : new long[] {qtyBytes - 1, qtyBytes + derivedBytes - 1}) {
          ProjectionColumnStore.setColumnFillBudgetBytesForTesting(retained + remainder);
          clearInvocations(observedColumns);
          final WorkReport work =
              WorkCapture.of(EngineWorkCounters.PROJECTION_BODY_SEGMENTS)
                         .and(QueryWorkCounters.GROUP_AGGREGATES_DECLINED)
                         .run(() -> result[0] =
                             group(executor, ctx, "sum", "prog:0", new GroupRouting(null, new ComputedLane[] {lane})));
          assertNull(result[0]);
          work.assertExactly(QueryWorkCounters.GROUP_AGGREGATES_DECLINED, 1, "one decision declines the resident route")
              .assertExactly(EngineWorkCounters.PROJECTION_BODY_SEGMENTS, 0, "decline precedes any operand fill");
          verify(observedColumns).columnsFitWithinBudget(any(), eq(-1), eq(derivedBytes));
          verify(observedColumns, never()).columnMaskedView(anyInt(), any(), any());
          verify(observedColumns, never()).columnMaskedView(anyInt(), any(), any(), any());
          assertFalse(columns.columnFilled(handle.columnOf("qty")));
        }
        ProjectionColumnStore.setColumnFillBudgetBytesForTesting(retained + qtyBytes + derivedBytes);
        final WorkReport accepted =
            WorkCapture.of(QueryWorkCounters.GROUP_AGGREGATES)
                       .run(() -> result[0] =
                           group(executor, ctx, "sum", "prog:0", new GroupRouting(null, new ComputedLane[] {lane})));
        assertNotNull(result[0]);
        accepted.assertExactly(QueryWorkCounters.GROUP_AGGREGATES, 1, "the complete computed footprint fits");
      } finally {
        ProjectionColumnStore.setColumnFillBudgetBytesForTesting(previousBudget);
        executor.close();
      }
    }
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void coldOpenTailPrunesBeforeExcludedBodyReads(final VersioningType versioning) throws Exception {
    final long tailKey = buildOpenTail(versioning);
    final String main = tailSource(RES, "2024-06-01T00:00:00Z");
    final String partner = tailSource("suppliers", "2024-06-01T00:00:00Z");
    final String empty = tailSource(RES, "2030-01-01T00:00:00Z");
    final String group =
        " let $grade := $a.grade, $qty := $a.qty, $cost := $a.cost group by $grade let $n := count($qty), $total := sum($cost)"
            + " order by $grade return {'grade':$grade,'n':$n,'total':$total}";
    final String[] queries = {"for $a in " + main + group,
        "for $e in [{'epoch':1,'ts':'2024-02-01T00:00:00Z'}][] for $a in "
            + main.replace("xs:dateTime('2024-02-01T00:00:00Z')", "xs:dateTime($e.ts)")
            + " let $epoch := $e.epoch, $grade := $a.grade, $qty := $a.qty, $cost := $a.cost group by $epoch,$grade"
            + " let $n := count($qty), $total := sum($cost) order by $epoch,$grade"
            + " return {'epoch':$epoch,'grade':$grade,'n':$n,'total':$total}",
        "for $a in " + main + " for $b in " + partner + " where $a.id eq $b.id" + group,
        "for $b in " + partner + " for $a in " + main + " where $a.id eq $b.id" + group,
        "let $new := " + main + " for $a in " + partner + " where exists(for $b in $new where $b.id eq $a.id return $b)"
            + " let $region := $a.region, $tier := $a.tier group by $region order by $region return {'region':$region,'n':count($tier)}",
        "let $new := " + partner + " for $a in " + main + " where exists(for $b in $new where $b.id eq $a.id return $b)"
            + group,
        "let $new := " + partner + " for $a in " + main
            + " where empty(for $b in $new where $b.tier eq $a.id return $b)" + group,
        "let $new := " + empty + " for $a in " + main + " where empty(for $b in $new where $b.id eq $a.id return $b)"
            + group};
    for (final String query : queries) {
      clearColdProjectionState();
      try (var store = BasicJsonDBStore.newBuilder().location(directory).storageType(StorageType.FILE_CHANNEL).build();
          var ctx = SirixQueryContext.createWithJsonStore(store);
          var generic = SirixCompileChain.createWithJsonStoreWithoutAutoWiring(store);
          var chain = SirixCompileChain.createWithJsonStore(store)) {
        final String expected = run(generic, ctx, query);
        final long joins = SirixVectorizedExecutor.joinGroupServedCount();
        final WorkCapture.Captured<String> actual = WorkCapture.of(EngineWorkCounters.PROJECTION_MASKED_TAIL_DEFERRALS)
                                                               .and(EngineWorkCounters.PROJECTION_TAIL_BODY_READS)
                                                               .and(QueryWorkCounters.GROUP_AGGREGATES)
                                                               .and(QueryWorkCounters.GROUP_AGGREGATES_FAILED)
                                                               .call(() -> run(chain, ctx, query));
        assertEquals(expected, actual.result(), query);
        assertEquals(1, (SirixVectorizedExecutor.joinGroupServedCount() - joins)
            + actual.work().of(QueryWorkCounters.GROUP_AGGREGATES), query);
        actual.work()
              .assertExactly(EngineWorkCounters.PROJECTION_MASKED_TAIL_DEFERRALS, 1,
                  query + " reaches the open-tail directory boundary")
              .assertExactly(EngineWorkCounters.PROJECTION_TAIL_BODY_READS, 0,
                  "the excluded tail's base BODY segments are never read")
              .assertExactly(QueryWorkCounters.GROUP_AGGREGATES_FAILED, 0, "admission declines without an arm failure");
      }
    }
    clearColdProjectionState();
    try (var store = BasicJsonDBStore.newBuilder().location(directory).storageType(StorageType.FILE_CHANNEL).build()) {
      final var document = store.lookup(DB).getDocument(RES);
      final var session = document.getResourceSession();
      final int revision = document.getTrx().getRevisionNumber();
      final int index = session.getRtxIndexController(revision)
                               .getIndexes()
                               .getIndexDefs()
                               .stream()
                               .filter(def -> def.isProjectionIndex())
                               .findFirst()
                               .orElseThrow()
                               .getID();
      final var reader = document.getTrx().getStorageEngineReader();
      final var metadata = ProjectionIndexMetadata.parse(ProjectionIndexHOTStorage.readMetadataBlob(reader, index));
      assertNotNull(metadata);
      assertEquals(ProjectionSlotLayout.ROW_GROUP_MAJOR, metadata.slotLayout());
      assertEquals(3, metadata.rowGroupCount());
      final byte[] descriptor = requireNonNull(ProjectionIndexHOTStorage.readBlob(reader, index, 3L << 16),
          "the reopened fixture tail descriptor must exist");
      assertTrue(RowGroupDescriptor.isTailed(descriptor), "the reopened last leaf has an appended row tail");
      final var fetcher = ProjectionIndexCatalog.columnSegmentFetcher(session, revision);
      final var keys = WorkCapture.of(EngineWorkCounters.PROJECTION_TAIL_BODY_READS)
                                  .and(EngineWorkCounters.PROJECTION_LOOKUP_KEYS)
                                  .call(() -> fetcher.recordKeyMasks(index, new long[] {tailKey}));
      assertTrue(keys.result().physicalSlots().contains(3));
      keys.work()
          .assertExactly(EngineWorkCounters.PROJECTION_LOOKUP_KEYS, 1,
              "persisted KEYS lookup resolves the appended tail identity")
          .assertExactly(EngineWorkCounters.PROJECTION_TAIL_BODY_READS, 0, "KEYS lookup reads no BODY segments");
      final var positive =
          WorkCapture.of(EngineWorkCounters.PROJECTION_TAIL_BODY_READS)
                     .call(() -> requireNonNull(
                         ProjectionIndexHOTStorage.readRowGroupFromColumnSegmentSlots(reader, index, 3),
                         "the positive-control fixture leaf must exist"));
      assertNotNull(positive.result());
      assertEquals(ROWS - 2 * ProjectionIndexRowGroupPage.MAX_ROWS + 1,
          ProjectionIndexRowGroupPage.deserialize(positive.result()).getRowCount());
      positive.work()
              .assertBetween(EngineWorkCounters.PROJECTION_TAIL_BODY_READS, 1, 8,
                  "an authorized whole-tail read is visible at the storage source");
      assertNotNull(ProjectionIndexCatalog.lookupCovering(session, session.getResourceConfig().getResource().toString(),
          revision, new String[] {"[]"}, new String[] {"cost"}));
      final var masked =
          WorkCapture.of(EngineWorkCounters.PROJECTION_TAIL_BODY_READS)
                     .and(EngineWorkCounters.PROJECTION_MASKED_TAIL_DEFERRALS)
                     .call(() -> requireNonNull(ProjectionIndexCatalog.lookupCovering(session,
                         session.getResourceConfig().getResource().toString(), revision, new String[] {"[]"},
                         new String[] {"cost"}, true), "the masked fixture projection must be admitted"));
      assertNotNull(masked.result(), "masked admission retains lazy tail payloads despite an unmasked cache entry");
      masked.work()
            .assertExactly(EngineWorkCounters.PROJECTION_MASKED_TAIL_DEFERRALS, 1,
                "masked admission still defers the tail")
            .assertExactly(EngineWorkCounters.PROJECTION_TAIL_BODY_READS, 0, "masked admission reads no tail body");
    }
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void emptyMasksSkipEveryOpenTailLookup(final VersioningType versioning) throws Exception {
    buildOpenTail(versioning);
    final String main = tailSource(RES, "2024-06-01T00:00:00Z");
    final String empty = tailSource(RES, "2030-01-01T00:00:00Z");
    final String group = " let $grade := $a.grade, $qty := $a.qty group by $grade let $n := count($qty) order by $grade"
        + " return {'grade':$grade,'n':$n}";
    final String[] queries = {"for $a in " + empty + group,
        "for $e in [{'epoch':1,'ts':'2024-02-01T00:00:00Z'}][] for $a in "
            + empty.replace("xs:dateTime('2024-02-01T00:00:00Z')", "xs:dateTime($e.ts)")
            + " let $epoch := $e.epoch, $grade := $a.grade, $qty := $a.qty group by $epoch,$grade"
            + " let $n := count($qty) order by $epoch,$grade return {'epoch':$epoch,'grade':$grade,'n':$n}",
        "for $a in " + empty + " for $b in " + main + " where $a.id eq $b.id" + group,
        "for $a in " + main + " for $b in " + empty + " where $a.id eq $b.id" + group,
        "let $new := " + main + " for $a in " + empty + " where exists(for $b in $new where $b.id eq $a.id return $b)"
            + group,
        "let $new := " + empty + " for $a in " + main + " where exists(for $b in $new where $b.id eq $a.id return $b)"
            + group};
    for (final String query : queries) {
      clearColdProjectionState();
      try (var store = BasicJsonDBStore.newBuilder().location(directory).storageType(StorageType.FILE_CHANNEL).build();
          var ctx = SirixQueryContext.createWithJsonStore(store);
          var generic = SirixCompileChain.createWithJsonStoreWithoutAutoWiring(store);
          var chain = SirixCompileChain.createWithJsonStore(store)) {
        final String expected = run(generic, ctx, query);
        assertEquals("", expected);
        final long catalog = ProjectionIndexCatalog.servedCount();
        final long joins = SirixVectorizedExecutor.joinGroupServedCount();
        final var actual = WorkCapture.of(EngineWorkCounters.PROJECTION_TAIL_BODY_READS)
                                      .and(EngineWorkCounters.PROJECTION_MASKED_TAIL_DEFERRALS)
                                      .and(EngineWorkCounters.PROJECTION_BODY_SEGMENTS)
                                      .and(QueryWorkCounters.GROUP_AGGREGATES)
                                      .call(() -> run(chain, ctx, query));
        assertEquals(expected, actual.result());
        assertEquals(catalog, ProjectionIndexCatalog.servedCount(), "empty masks make no handle lookup");
        assertEquals(1, (SirixVectorizedExecutor.joinGroupServedCount() - joins)
            + actual.work().of(QueryWorkCounters.GROUP_AGGREGATES), "the empty result stays routed: " + query);
        actual.work()
              .assertExactly(EngineWorkCounters.PROJECTION_MASKED_TAIL_DEFERRALS, 0, "no tail admission is attempted")
              .assertExactly(EngineWorkCounters.PROJECTION_TAIL_BODY_READS, 0, "no tail body is read")
              .assertExactly(EngineWorkCounters.PROJECTION_BODY_SEGMENTS, 0, "no column fill is attempted");
      }
    }
    clearColdProjectionState();
    try (var store = BasicJsonDBStore.newBuilder().location(directory).storageType(StorageType.FILE_CHANNEL).build()) {
      final var document = store.lookup(DB).getDocument(RES);
      final var executor =
          new SirixVectorizedExecutor(document.getResourceSession(), document.getTrx().getRevisionNumber(), 1);
      try (var catalog = mockStatic(ProjectionIndexCatalog.class, CALLS_REAL_METHODS)) {
        assertNull(executor.maskedColumns(new String[] {"[]"}, new long[0], new String[] {"cost"}));
        catalog.verify(() -> ProjectionIndexCatalog.lookupCovering(any(), anyString(), anyInt(), any(), any()),
            never());
        catalog.verify(
            () -> ProjectionIndexCatalog.lookupCovering(any(), anyString(), anyInt(), any(), any(), anyBoolean()),
            never());
      } finally {
        executor.close();
      }
    }
  }

  private static String tailSource(final String resource, final String valid) {
    return "jn:open-bitemporal('" + DB + "','" + resource + "',xs:dateTime('2024-02-01T00:00:00Z'),xs:dateTime('"
        + valid + "'))";
  }

  private static void clearColdProjectionState() {
    ProjectionIndexCatalog.clearCache();
    ProjectionIndexRegistry.clear();
    Databases.clearGlobalCaches();
  }

  private void buildMembershipInner(final VersioningType versioning) {
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(directory.resolve(DB))) {
      database.createResource(ResourceConfiguration.newBuilder("suppliers")
                                                   .storageType(StorageType.FILE_CHANNEL)
                                                   .validTimePaths("vf", "vt")
                                                   .customCommitTimestamps(true)
                                                   .buildPathSummary(true)
                                                   .versioningApproach(versioning)
                                                   .storeDiffs(false)
                                                   .build());
      try (JsonResourceSession session = database.beginResourceSession("suppliers");
          JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("""
            [{"id":999999,"region":0,"tier":1,
              "vf":"2024-01-01T00:00:00Z","vt":"2025-01-01T00:00:00Z"}]
            """), JsonNodeTrx.Commit.NO);
        writer.moveToDocumentRoot();
        writer.moveToFirstChild();
        ValidTimeIndexes.createValidTimeIndexesIfConfigured(session, writer, DB);
        StringBoundProjection.declare(session, writer, "suppliers");
        writer.commit("membership", Instant.parse("2024-01-15T00:00:00Z"));
      }
    }
  }

  private long buildOpenTail(final VersioningType versioning) {
    final String previousLayout = System.setProperty("sirix.projection.columnMajorSlots", "false");
    final String previousDictionary = System.setProperty("sirix.projection.globalDict", "never");
    final Path databasePath = directory.resolve(DB);
    Databases.createJsonDatabase(new DatabaseConfiguration(databasePath));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(databasePath)) {
      for (final String resource : new String[] {RES, "suppliers"}) {
        database.createResource(ResourceConfiguration.newBuilder(resource)
                                                     .validTimePaths("vf", "vt")
                                                     .customCommitTimestamps(true)
                                                     .buildPathSummary(true)
                                                     .versioningApproach(versioning)
                                                     .storeDiffs(false)
                                                     .build());
        try (var session = database.beginResourceSession(resource); var wtx = session.beginNodeTrx()) {
          final String input = resource.equals(RES)
              ? rows(true, ROWS)
              : """
                  [{"id":1001,"region":0,"tier":1,
                    "vf":"2024-01-01T00:00:00Z","vt":"2025-01-01T00:00:00Z"}]
                  """;
          wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader(input), JsonNodeTrx.Commit.NO);
          wtx.moveToDocumentRoot();
          wtx.moveToFirstChild();
          ValidTimeIndexes.createValidTimeIndexesIfConfigured(session, wtx, DB);
          StringBoundProjection.declare(session, wtx, resource);
          wtx.commit("E0", Instant.parse("2024-01-15T00:00:00Z"));
        }
      }
      try (var session = database.beginResourceSession(RES); var wtx = session.beginNodeTrx()) {
        wtx.moveToDocumentRoot();
        wtx.moveToFirstChild();
        wtx.insertSubtreeAsLastChild(JsonShredder.createStringReader("""
            {"id":2601,"sid":0,"cost":1,"qty":1,"grade":0,
             "vf":"2024-01-01T00:00:00Z","vt":"2024-02-01T00:00:00Z"}
            """), JsonNodeTrx.Commit.NO);
        wtx.moveToDocumentRoot();
        wtx.moveToFirstChild();
        wtx.moveToLastChild();
        final long key = wtx.getNodeKey();
        wtx.commit("E1", Instant.parse("2024-01-16T00:00:00Z"));
        return key;
      }
    } finally {
      restoreProperty("sirix.projection.columnMajorSlots", previousLayout);
      restoreProperty("sirix.projection.globalDict", previousDictionary);
    }
  }

  private static long[] membershipSourceKeys(final JsonDBItem document) {
    return ValidTimeIntervalIndex.keys(document, Instant.parse("2024-06-01T00:00:00Z"), true);
  }

  private static @Nullable ServedGroups sumCostGroup(final SirixVectorizedExecutor executor,
      final SirixQueryContext ctx, final String groupField, final String keyName, final GroupRouting routing) {
    return executor.executeGroupByAggregate(ctx, new String[] {"[]"}, null, new String[] {groupField},
        new String[] {keyName}, new String[] {"sum"}, new String[] {"cost"}, new String[] {"total"}, new int[] {0},
        new boolean[] {true}, new boolean[] {true}, -1L, null, null, null, null, null, null, null, null, null, null,
        routing);
  }

  private static @Nullable ServedGroups group(final SirixVectorizedExecutor executor, final SirixQueryContext ctx,
      final String func, final String field, final GroupRouting routing) {
    return executor.executeGroupByAggregate(ctx, new String[] {"[]"}, null, new String[] {"grade"},
        new String[] {"grade"}, new String[] {func}, new String[] {field}, new String[] {"n"}, null, null, null, -1L,
        null, null, null, null, null, null, null, null, null, null, routing);
  }

  private static void countBodyRequests(final byte[][] segments, final int from, final int to,
      final AtomicInteger requests) {
    for (int i = from; i < to; i++) {
      final byte[] segment = segments[i];
      if (segment != null && segment[ProjectionIndexColumnSegmentCodec.SEGMENT_HEADER_BYTES
          - 1] == ProjectionIndexColumnSegmentCodec.SEG_KIND_BODY) {
        requests.incrementAndGet();
      }
    }
  }

  private static void restoreProperty(final String name, final String previous) {
    if (previous == null) {
      System.clearProperty(name);
    } else {
      System.setProperty(name, previous);
    }
  }

  private static void assertGroups(final String expected, final @Nullable ServedGroups served) {
    assertNotNull(served);
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    try (final var serializer = new SirixStringSerializer(new PrintWriter(out, false, StandardCharsets.UTF_8))) {
      serializer.serialize(served.groups());
    }
    assertEquals(expected, out.toString(StandardCharsets.UTF_8).trim());
  }

  private static String run(final SirixCompileChain chain, final SirixQueryContext ctx, final String query)
      throws Exception {
    try (final ByteArrayOutputStream out = new ByteArrayOutputStream();
        final PrintWriter pw = new PrintWriter(out, false, StandardCharsets.UTF_8)) {
      new Query(chain, query).serialize(ctx, pw);
      pw.flush();
      return out.toString(StandardCharsets.UTF_8).trim();
    }
  }

  private void build(final boolean orderException) {
    build(orderException, ROWS, VersioningType.SLIDING_SNAPSHOT);
  }

  private void build(final boolean orderException, final int rowCount, final VersioningType versioning) {
    build(orderException, rowCount, versioning, VALID_ROWS);
  }

  private void build(final boolean orderException, final int rowCount, final VersioningType versioning,
      final int validRows) {
    final Path databasePath = directory.resolve(DB);
    Databases.createJsonDatabase(new DatabaseConfiguration(databasePath));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(databasePath)) {
      database.createResource(ResourceConfiguration.newBuilder(RES)
                                                   .storageType(StorageType.FILE_CHANNEL)
                                                   .validTimePaths("vf", "vt")
                                                   .customCommitTimestamps(true)
                                                   .buildPathSummary(true)
                                                   .versioningApproach(versioning)
                                                   .storeDiffs(false)
                                                   .build());
      try (JsonResourceSession session = database.beginResourceSession(RES); JsonNodeTrx wtx = session.beginNodeTrx()) {
        wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader(rows(orderException, rowCount, validRows)),
            JsonNodeTrx.Commit.NO);
        wtx.moveToDocumentRoot();
        wtx.moveToFirstChild();
        ValidTimeIndexes.createValidTimeIndexesIfConfigured(session, wtx, DB);
        StringBoundProjection.declare(session, wtx, RES);
        wtx.commit("E0", Instant.parse("2024-01-15T00:00:00Z"));
        if (orderException) {
          wtx.moveToDocumentRoot();
          wtx.moveToFirstChild();
          wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader("""
              {"id":%d,"sid":0,"cost":1,"qty":1,"grade":0,
               "vf":"2024-01-01T00:00:00Z","vt":"2024-02-01T00:00:00Z"}
              """.formatted(rowCount + 1)), JsonNodeTrx.Commit.NO);
          wtx.commit("E1", Instant.parse("2024-01-16T00:00:00Z"));
        }
      }
    }
  }

  private static String rows(final boolean orderException, final int rowCount) {
    return rows(orderException, rowCount, VALID_ROWS);
  }

  private static String rows(final boolean orderException, final int rowCount, final int validRows) {
    final StringBuilder json = new StringBuilder(rowCount * 110).append('[');
    for (int i = 0; i < rowCount; i++) {
      if (i > 0) {
        json.append(',');
      }
      final String vt = (orderException
          ? i == validRows
          : i < validRows)
              ? "2025-01-01T00:00:00Z"
              : "2024-02-01T00:00:00Z";
      json.append("{\"id\":")
          .append(i + 1)
          .append(",\"sid\":")
          .append(i % 7)
          .append(",\"cost\":")
          .append(1_000 + (i * 37) % 900);
      if (i % 97 != 0) {
        json.append(",\"qty\":").append(1 + i % 23);
      }
      json.append(",\"grade\":")
          .append(i % 4)
          .append(",\"vf\":\"2024-01-01T00:00:00Z\",\"vt\":\"")
          .append(vt)
          .append("\"}");
    }
    return json.append(']').toString();
  }
}
