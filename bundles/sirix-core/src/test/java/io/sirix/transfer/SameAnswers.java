package io.sirix.transfer;

import io.sirix.api.RevisionInfo;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.axis.DescendantAxis;
import io.sirix.axis.IncludeSelf;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexType;
import io.sirix.index.SearchMode;
import io.sirix.index.interval.IntervalDomain;
import io.sirix.index.interval.ValidTimeIntervalIndexFactory;
import io.sirix.index.path.json.JsonPCRCollector;
import io.sirix.index.path.summary.PathStats;
import io.sirix.index.projection.ProjectionIndexCatalog;
import io.sirix.index.projection.ProjectionIndexRowGroupPage;
import io.sirix.index.redblacktree.keyvalue.NodeReferences;
import io.sirix.node.NodeKind;
import io.sirix.service.json.BasicJsonDiff;
import io.sirix.service.json.replay.JsonReplayRecord;
import io.sirix.service.json.serialize.JsonSerializer;
import it.unimi.dsi.fastutil.longs.Long2LongOpenHashMap;
import it.unimi.dsi.fastutil.longs.Long2ObjectOpenHashMap;
import it.unimi.dsi.fastutil.longs.LongOpenHashSet;
import it.unimi.dsi.fastutil.longs.LongSet;

import java.io.IOException;
import java.io.StringWriter;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Asks two resources the same questions about every revision (FMT-703). */
final class SameAnswers {

  private SameAnswers() {}

  static void assertSame(final JsonResourceSession source, final JsonResourceSession copy) throws IOException {
    final var pathsOfStrings = new LongOpenHashSet();
    final var pathsOfOthers = new LongOpenHashSet();
    final int newest = source.getMostRecentRevisionNumber();
    assertEquals(newest, copy.getMostRecentRevisionNumber());
    assertHistory(source, copy);
    for (int revision = 0; revision <= newest; revision++) {
      try (var expected = source.beginNodeReadOnlyTrx(revision); var actual = copy.beginNodeReadOnlyTrx(revision)) {
        assertRevision(expected, actual);
        assertIndexes(expected, actual);
      }
      assertEquals(text(source, revision, true), text(copy, revision, true), "metadata of revision " + revision);
      if (source.getResourceConfig().withPathSummary && revision > 0) {
        collectValuePaths(source, revision, pathsOfStrings, pathsOfOthers);
        final var mixed = new LongOpenHashSet(pathsOfStrings);
        mixed.retainAll(pathsOfOthers);
        assertPaths(source, copy, revision);
        assertStatistics(copy, revision, mixed);
      }
      for (int other = 1; other < revision; other++) {
        assertEquals(difference(source, other, revision), difference(copy, other, revision),
            "difference of " + other + " and " + revision);
      }
    }
  }

  static void assertSameIndexes(final JsonResourceSession source, final JsonResourceSession copy, final int revision) {
    try (var expected = source.beginNodeReadOnlyTrx(revision); var actual = copy.beginNodeReadOnlyTrx(revision)) {
      assertIndexes(expected, actual);
    }
  }

  private static String difference(final JsonResourceSession session, final int from, final int to) {
    return new BasicJsonDiff("database").generateDiff(session, from, to);
  }

  static String text(final JsonResourceSession session, final int revision, final boolean metadata) throws IOException {
    try (var out = new StringWriter()) {
      final var builder = JsonSerializer.newBuilder(session, out, revision);
      if (metadata) {
        builder.withMetaData(true);
      }
      builder.build().call();
      return out.toString();
    }
  }

  private static void assertHistory(final JsonResourceSession source, final JsonResourceSession copy) {
    final List<RevisionInfo> expected = source.getHistory();
    final List<RevisionInfo> actual = copy.getHistory();
    assertEquals(expected.size(), actual.size());
    for (int i = 0; i < expected.size(); i++) {
      final RevisionInfo info = expected.get(i);
      final Instant committed = info.getRevisionTimestamp();
      assertEquals(info.getRevision(), actual.get(i).getRevision());
      assertEquals(committed, actual.get(i).getRevisionTimestamp());
      assertEquals(info.getCommitMessage(), actual.get(i).getCommitMessage());
      assertEquals(info.getUser().getName(), actual.get(i).getUser().getName());
      assertEquals(info.getUser().getId(), actual.get(i).getUser().getId());
      assertEquals(source.getRevisionNumber(committed), copy.getRevisionNumber(committed));
      assertEquals(source.getRevisionNumber(committed.plusNanos(1000)),
          copy.getRevisionNumber(committed.plusNanos(1000)));
      if (info.getRevision() > 1) {
        assertEquals(source.getRevisionNumber(committed.minusNanos(1000)),
            copy.getRevisionNumber(committed.minusNanos(1000)));
      }
    }
  }

  private static void assertRevision(final JsonNodeReadOnlyTrx source, final JsonNodeReadOnlyTrx copy) {
    assertEquals(source.getMaxNodeKey(), copy.getMaxNodeKey());
    assertEquals(source.getRevisionTimestamp(), copy.getRevisionTimestamp());
    final var sourceStorage = source.getStorageEngineReader();
    final var copyStorage = copy.getStorageEngineReader();
    assertEquals(sourceStorage.getActualRevisionRootPage().getLastRevertRevision(),
        copyStorage.getActualRevisionRootPage().getLastRevertRevision());
    assertEquals(sourceStorage.getActualRevisionRootPage().getMaxNodeKeyInRecordToRevisionsIndex(),
        copyStorage.getActualRevisionRootPage().getMaxNodeKeyInRecordToRevisionsIndex());
    for (final String name : List.of("Aa", "BB", "a", "b", "c", "q\"\\", "日")) {
      assertEquals(sourceStorage.keyForName(name, NodeKind.OBJECT_NAMED_NUMBER),
          copyStorage.keyForName(name, NodeKind.OBJECT_NAMED_NUMBER), "key of " + name);
    }
    source.moveToDocumentRoot();
    copy.moveToDocumentRoot();
    final var expected = new DescendantAxis(source, IncludeSelf.YES);
    final var actual = new DescendantAxis(copy, IncludeSelf.YES);
    while (expected.hasNext()) {
      final long key = expected.nextLong();
      assertTrue(actual.hasNext());
      assertEquals(key, actual.nextLong());
      assertEquals(JsonReplayRecord.capture(source), JsonReplayRecord.capture(copy));
      if (source.getKind().playsObjectKeyRole()) {
        assertEquals(sourceStorage.getNameCount(source.getNameKey(), source.getKind()),
            copyStorage.getNameCount(copy.getNameKey(), copy.getKind()), "count of " + source.getName());
      }
      assertArrayEquals(source.getResourceSession().getRecordChangeRevisions(key),
          copy.getResourceSession().getRecordChangeRevisions(key), "history of node " + key);
    }
    assertFalse(actual.hasNext());
  }

  /** Receives a value and the class it counts under. */
  private interface ValueVisitor {
    void visit(JsonNodeReadOnlyTrx value, long path);
  }

  private static void visitValues(final JsonResourceSession session, final int revision, final ValueVisitor visitor) {
    try (var rtx = session.beginNodeReadOnlyTrx(revision)) {
      final var axis = new DescendantAxis(rtx);
      while (axis.hasNext()) {
        final long key = axis.nextLong();
        switch (rtx.getKind()) {
          case OBJECT_NAMED_STRING, OBJECT_NAMED_NUMBER, OBJECT_NAMED_BOOLEAN, OBJECT_NAMED_NULL ->
            visitor.visit(rtx, rtx.getPathNodeKey());
          case STRING_VALUE, NUMBER_VALUE, BOOLEAN_VALUE, NULL_VALUE -> {
            rtx.moveToParent();
            final long path = rtx.getPathNodeKey();
            rtx.moveTo(key);
            visitor.visit(rtx, path);
          }
          default -> {
            // Not a value.
          }
        }
      }
    }
  }

  /** Collect the classes that hold strings, and those that hold numbers or booleans. */
  private static void collectValuePaths(final JsonResourceSession source, final int revision, final LongSet strings,
      final LongSet others) {
    visitValues(source, revision, (rtx, path) -> {
      final NodeKind kind = rtx.getKind();
      if (kind == NodeKind.STRING_VALUE || kind == NodeKind.OBJECT_NAMED_STRING) {
        strings.add(path);
      } else if (kind != NodeKind.NULL_VALUE && kind != NodeKind.OBJECT_NAMED_NULL) {
        others.add(path);
      }
    });
  }

  /**
   * A statistic of the copy answers exactly or not at all. The oracle is the document, because the
   * source is no better than what its transactions happened to write out together.
   *
   * @param mixed the classes that held strings and other values: their sums and bounds are not kept
   */
  private static void assertStatistics(final JsonResourceSession copy, final int revision, final LongSet mixed) {
    if (!copy.getResourceConfig().withPathStatistics) {
      return;
    }
    final var nulls = new Long2LongOpenHashMap();
    final var values = new Long2ObjectOpenHashMap<List<Object>>();
    visitValues(copy, revision, (rtx, path) -> {
      if (rtx.getKind() == NodeKind.NULL_VALUE || rtx.getKind() == NodeKind.OBJECT_NAMED_NULL) {
        nulls.addTo(path, 1);
      } else {
        values.computeIfAbsent(path, _ -> new ArrayList<>()).add(value(rtx));
      }
    });
    try (var summary = copy.openPathSummary(revision)) {
      final var axis = new DescendantAxis(summary);
      while (axis.hasNext()) {
        final long path = axis.nextLong();
        final String what = "statistics of " + summary.getPath() + " in revision " + revision;
        final List<Object> held = values.getOrDefault(path, List.of());
        assertFalse(summary.getPathNode().isStatsCountDirty(), what);
        assertEquals(held.size(), summary.getPathNode().getStatsValueCount(), what);
        assertEquals(nulls.get(path), summary.getPathNode().getStatsNullCount(), what);
        final PathStats statistics = summary.getPathNode().getStats();
        if (statistics != null && !mixed.contains(path) && !held.isEmpty()) {
          assertBounds(statistics, held, what);
        }
      }
    }
  }

  private static Object value(final JsonNodeReadOnlyTrx rtx) {
    return switch (rtx.getKind()) {
      case STRING_VALUE, OBJECT_NAMED_STRING -> rtx.getValue();
      case NUMBER_VALUE, OBJECT_NAMED_NUMBER -> new BigDecimal(rtx.getNumberValue().toString());
      default -> rtx.getBooleanValue()
          ? BigDecimal.ONE
          : BigDecimal.ZERO;
    };
  }

  private static void assertBounds(final PathStats statistics, final List<Object> held, final String what) {
    if (held.getFirst() instanceof String) {
      final List<byte[]> sorted = held.stream()
                                      .map(value -> ((String) value).getBytes(StandardCharsets.UTF_8))
                                      .sorted(Arrays::compareUnsigned)
                                      .toList();
      if (!statistics.minDirty) {
        assertArrayEquals(sorted.getFirst(), statistics.minBytes, what);
      }
      if (!statistics.maxDirty) {
        assertArrayEquals(sorted.getLast(), statistics.maxBytes, what);
      }
      return;
    }
    if (statistics.doubleTyped) {
      return;
    }
    final List<BigDecimal> sorted = held.stream().map(BigDecimal.class::cast).sorted().toList();
    if (!statistics.sumDirty && statistics.sumFitsLong()) {
      assertEquals(0,
          sorted.stream().reduce(BigDecimal.ZERO, BigDecimal::add).compareTo(BigDecimal.valueOf(statistics.sum)), what);
    }
    if (!statistics.minDirty) {
      assertEquals(0, sorted.getFirst().compareTo(BigDecimal.valueOf(statistics.min)), what);
    }
    if (!statistics.maxDirty) {
      assertEquals(0, sorted.getLast().compareTo(BigDecimal.valueOf(statistics.max)), what);
    }
  }

  private static void assertPaths(final JsonResourceSession source, final JsonResourceSession copy,
      final int revision) {
    try (var expected = source.openPathSummary(revision); var actual = copy.openPathSummary(revision)) {
      assertEquals(expected.getMaxNodeKey(), actual.getMaxNodeKey());
      final var expectedAxis = new DescendantAxis(expected);
      final var actualAxis = new DescendantAxis(actual);
      while (expectedAxis.hasNext()) {
        assertTrue(actualAxis.hasNext());
        assertEquals(expectedAxis.nextLong(), actualAxis.nextLong());
        assertEquals(expected.getPath(), actual.getPath());
        assertEquals(expected.getName(), actual.getName());
        assertEquals(expected.getPathKind(), actual.getPathKind());
        assertEquals(expected.getPathNode().getReferences(), actual.getPathNode().getReferences());
        assertEquals(expected.getPathNode().isNameRepeated(), actual.getPathNode().isNameRepeated());
      }
      assertFalse(actualAxis.hasNext());
    }
  }

  private static void assertIndexes(final JsonNodeReadOnlyTrx source, final JsonNodeReadOnlyTrx copy) {
    final var expected = source.getResourceSession().getRtxIndexController(source.getRevisionNumber());
    final var actual = copy.getResourceSession().getRtxIndexController(copy.getRevisionNumber());
    for (final IndexDef definition : expected.getIndexes().getIndexDefs()) {
      final IndexDef copied = actual.getIndexes().getIndexDef(definition.getID(), definition.getType());
      final String what =
          definition.getType() + " " + definition.getID() + " in revision " + source.getRevisionNumber();
      assertTrue(copied != null, what);
      assertEquals(definition.hasCompleteNumericCoverage(), copied.hasCompleteNumericCoverage(), what);
      assertEquals(definition.hasNumericValuesOnly(), copied.hasNumericValuesOnly(), what);
      assertEquals(entries(source, definition), entries(copy, copied), what);
    }
    assertEquals(expected.getIndexes().getIndexDefs().size(), actual.getIndexes().getIndexDefs().size());
  }

  /** The nodes of every index entry, in the order of the index. */
  private static List<List<Long>> entries(final JsonNodeReadOnlyTrx rtx, final IndexDef definition) {
    final var controller = rtx.getResourceSession().getRtxIndexController(rtx.getRevisionNumber());
    final var storage = rtx.getStorageEngineReader();
    if (definition.getType() == IndexType.PATH) {
      return collect(controller.openPathIndex(storage, definition, controller.createPathFilter(Set.of(), rtx)));
    }
    if (definition.getType() == IndexType.NAME) {
      return collect(controller.openNameIndex(storage, definition, controller.createNameFilter(Set.of())));
    }
    if (definition.getType() == IndexType.CAS) {
      return collect(controller.openCASIndex(storage, definition,
          controller.createCASFilter(Set.of(), null, SearchMode.EQUAL, new JsonPCRCollector(rtx))));
    }
    if (definition.getType() == IndexType.VALIDTIME) {
      return validAtEveryBound(rtx, definition);
    }
    if (definition.getType() == IndexType.PROJECTION) {
      return List.of(projectedRecords(rtx, definition));
    }
    // A temporal aggregate has no entries here: its data is a resource of its own.
    return List.of();
  }

  /** The records that are valid at the start and the end of every record. */
  private static List<List<Long>> validAtEveryBound(final JsonNodeReadOnlyTrx rtx, final IndexDef definition) {
    final var domain = new IntervalDomain();
    final var intervals =
        ValidTimeIntervalIndexFactory.createReaderTree(rtx.getStorageEngineReader(), definition.getID(), domain);
    final List<List<Long>> entries = new ArrayList<>();
    rtx.moveToDocumentRoot();
    final var axis = new DescendantAxis(rtx);
    while (axis.hasNext()) {
      axis.nextLong();
      if (rtx.getKind() == NodeKind.OBJECT_NAMED_STRING && rtx.getValue().endsWith("Z")) {
        final List<Long> keys = new ArrayList<>();
        intervals.stab(domain.point(Instant.parse(rtx.getValue())), keys::add);
        keys.sort(null);
        entries.add(keys);
      }
    }
    return entries;
  }

  private static List<Long> projectedRecords(final JsonNodeReadOnlyTrx rtx, final IndexDef definition) {
    final var session = rtx.getResourceSession();
    final int revision = rtx.getRevisionNumber();
    final var handle = ProjectionIndexCatalog.load(session, revision, definition);
    assertTrue(handle != null, "projection " + definition.getID() + " in revision " + revision);
    final List<Long> rows = new ArrayList<>();
    for (final byte[] payload : handle.rowGroupPayloads(
        ProjectionIndexCatalog.rowGroupMaterializer(session, revision, definition.getID(), handle.rowGroupCount()))) {
      final var page = ProjectionIndexRowGroupPage.deserialize(payload);
      for (int row = 0; row < page.getRowCount(); row++) {
        rows.add(page.recordKeys()[row]);
        for (int column = 0; column < page.getColumnCount(); column++) {
          if (ProjectionIndexRowGroupPage.isLongLaneKind(page.columnKind(column))) {
            rows.add(page.numericColumn(column)[row]);
          }
        }
      }
    }
    return rows;
  }

  private static List<List<Long>> collect(final Iterator<NodeReferences> references) {
    final List<List<Long>> entries = new ArrayList<>();
    while (references.hasNext()) {
      final List<Long> keys = new ArrayList<>();
      final var iterator = references.next().getNodeKeys().getLongIterator();
      while (iterator.hasNext()) {
        keys.add(iterator.next());
      }
      if (!keys.isEmpty()) {
        entries.add(keys);
      }
    }
    return entries;
  }
}
