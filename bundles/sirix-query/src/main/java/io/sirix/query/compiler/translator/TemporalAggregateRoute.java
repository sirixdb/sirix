package io.sirix.query.compiler.translator;

import io.brackit.query.QueryContext;
import io.brackit.query.Tuple;
import io.brackit.query.atomic.Bool;
import io.brackit.query.atomic.DateTime;
import io.brackit.query.atomic.Int;
import io.brackit.query.atomic.Int64;
import io.brackit.query.atomic.QNm;
import io.brackit.query.atomic.Str;
import io.brackit.query.jdm.Item;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jsonitem.object.ArrayObject;
import io.brackit.query.sequence.ItemSequence;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.StorageEngineWriter;
import io.sirix.index.changelog.ChangeLogGroupKey;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexType;
import io.sirix.index.path.json.JsonPCRCollector;
import io.sirix.index.Indexes;
import io.sirix.index.aggregate.AggregateSummary;
import io.sirix.index.aggregate.AggregateSummary.Table;
import io.sirix.index.aggregate.DerivedIndexMaintainer;
import io.sirix.index.aggregate.TemporalAggregateIndexes;
import io.sirix.index.aggregate.TemporalAggregateSpec;
import io.sirix.index.aggregate.TemporalAggregateSpec.Lane;
import io.sirix.index.aggregate.TemporalAggregateStorage;
import io.sirix.index.aggregate.TemporalAggregateParts;
import io.sirix.index.aggregate.TemporalAggregateParts.PointReader;
import io.sirix.index.aggregate.TemporalAggregateDomain;
import io.sirix.index.projection.ProjectionIndexByteScan;
import io.sirix.index.projection.ProjectionIndexHOTStorage;
import io.sirix.index.projection.ProjectionIndexMetadata;
import io.sirix.node.json.ArrayNode;
import io.sirix.query.function.DateTimeToInstant;
import io.sirix.query.json.JsonDBCollection;
import io.sirix.query.json.JsonDBArray;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.DerivedAggregateCatchUp;
import io.sirix.query.ColumnarRecordSequence;
import io.sirix.index.projection.ProjectionIndexRowGroupPage;
import io.sirix.query.json.JsonDBItem;
import io.sirix.query.json.ThreadSafeJsonReadOnlyTrx;
import io.sirix.query.scan.SirixVectorizedExecutor;
import org.jspecify.annotations.Nullable;

import java.math.BigDecimal;
import java.time.Instant;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import it.unimi.dsi.fastutil.objects.Object2IntLinkedOpenHashMap;
import it.unimi.dsi.fastutil.objects.Object2IntMap.Entry;
import it.unimi.dsi.fastutil.objects.ObjectBidirectionalIterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.LongAdder;

/** Exact point admission before the valid-time stab and masked grouped kernel. */
public final class TemporalAggregateRoute {
  private static final Logger LOGGER = LoggerFactory.getLogger(TemporalAggregateRoute.class);

  private static final class DomainHolder {
    private static final TemporalAggregateDomain DOMAIN = new TemporalAggregateDomain();
  }

  private static final DateTimeToInstant INSTANT = new DateTimeToInstant();
  private static final LongAdder SERVED = new LongAdder();

  private TemporalAggregateRoute() {}

  public static long servedCount() {
    return SERVED.sum();
  }

  /** An admitted point over a document; whoever receives it closes the document's reader. */
  record Point(JsonDBItem document, Instant instant) {
  }

  static SirixVectorizedExecutor.@Nullable ServedGroups serve(final QueryContext ctx, final Tuple tuple,
      final @Nullable Point point, final RoutedGroupRequest request) {
    return serve(ctx, tuple, point, request, null);
  }

  static final class OutputOrder {
    private final int[] indexes;
    private final boolean[] ascending;
    private final boolean[] emptyLeast;

    OutputOrder(final int[] indexes, final boolean[] ascending, final boolean[] emptyLeast) {
      this.indexes = indexes;
      this.ascending = ascending;
      this.emptyLeast = emptyLeast;
    }
  }

  static SirixVectorizedExecutor.@Nullable ServedGroups serve(final QueryContext ctx, final Tuple tuple,
      final @Nullable Point point, final RoutedGroupRequest request, final @Nullable OutputOrder order) {
    if (request.predicate() != null || request.sourcePath().length != 1 || !"[]".equals(request.sourcePath()[0])) {
      return null;
    }
    if (point == null) {
      return null;
    }
    final JsonDBItem document = point.document();
    final StorageEngineReader reader = document.getTrxUnpositioned().getStorageEngineReader();
    if (reader instanceof StorageEngineWriter || reader.hasTrxIntentLog()) {
      return null;
    }
    final Indexes indexes =
        document.getResourceSession().getRtxIndexController(reader.getRevisionNumber()).getIndexes();
    if (indexes.getNrOfIndexDefsWithType(IndexType.TEMPORAL_AGGREGATE) == 0) {
      return null;
    }
    if (!(document instanceof JsonDBArray)
        || !(reader.getRecord(document.getNodeKey(), IndexType.DOCUMENT, -1) instanceof ArrayNode array)
        || array.getParentKey() != 0) {
      return null;
    }
    if (!DomainHolder.DOMAIN.isExact(point.instant())) {
      return null;
    }
    if (usesRepeatedName(document, indexes)) {
      return null;
    }
    if (!DerivedIndexMaintainer.enabled(reader.getResourceSession().getResourceConfig())) {
      return serveSnapshot(reader, reader, indexes, array, point, request, order, null);
    }
    return serveDerived(ctx, reader, indexes, array, point, request, order);
  }

  /**
   * Whether an object may have the name of a projected field twice, so that the aggregates have a
   * member that a query does not see (QRY-940).
   */
  private static boolean usesRepeatedName(final JsonDBItem document, final Indexes indexes) {
    final JsonPCRCollector collector = new JsonPCRCollector(document.getTrxUnpositioned());
    for (final IndexDef definition : indexes.getIndexDefs()) {
      if (definition.isTemporalAggregateIndex()) {
        final IndexDef projection =
            indexes.getIndexDef(definition.getTemporalAggregateSpec().projectionId(), IndexType.PROJECTION);
        if (projection != null && collector.getPCRsForPaths(projection.getProjectionFieldSet()).isNameRepeated()) {
          return true;
        }
      }
    }
    return false;
  }

  private static SirixVectorizedExecutor.@Nullable ServedGroups serveDerived(final QueryContext ctx,
      final StorageEngineReader reader, final Indexes indexes, final ArrayNode array, final Point point,
      final RoutedGroupRequest request, final @Nullable OutputOrder order) {
    try {
      final StorageEngineReader derived = ctx instanceof SirixQueryContext context
          ? context.borrowDerivedAggregateReader(reader)
          : reader.getDerivedIndexReader();
      if (derived != null) {
        return serveSnapshot(reader, derived, indexes, array, point, request, order, null);
      }
      if (ctx instanceof SirixQueryContext context) {
        final DerivedAggregateCatchUp catchUp = context.borrowDerivedAggregateCatchUp(reader);
        return catchUp == null
            ? null
            : serveSnapshot(reader, catchUp.reader(), indexes, array, point, request, order, catchUp);
      }
      try (DerivedAggregateCatchUp catchUp = DerivedAggregateCatchUp.open(reader)) {
        return catchUp == null
            ? null
            : serveSnapshot(reader, catchUp.reader(), indexes, array, point, request, order, catchUp);
      }
    } catch (final RuntimeException unavailable) {
      LOGGER.warn("Derived aggregate snapshot unavailable at source revision {}; using exact fallback",
          reader.getRevisionNumber(), unavailable);
      return null;
    }
  }

  private static SirixVectorizedExecutor.@Nullable ServedGroups serveSnapshot(final StorageEngineReader reader,
      final StorageEngineReader aggregateReader, final Indexes indexes, final ArrayNode array, final Point point,
      final RoutedGroupRequest request, final @Nullable OutputOrder order,
      final @Nullable DerivedAggregateCatchUp catchUp) {
    final List<IndexDef> candidates = new ArrayList<>();
    for (final IndexDef definition : indexes.getIndexDefs()) {
      if (definition.isTemporalAggregateIndex()) {
        candidates.add(definition);
      }
    }
    candidates.sort(Comparator.comparingInt(definition -> definition.getTemporalAggregateSpec().groupColumns().size()));
    for (final IndexDef definition : candidates) {
      final TemporalAggregateSpec spec = definition.getTemporalAggregateSpec();
      final ProjectionIndexMetadata metadata = projectionMetadata(reader, indexes, spec);
      if (metadata == null) {
        continue;
      }
      final String[] columns = metadata.fieldChains();
      final int[] groups = groupMapping(request.groupFields(), spec, columns);
      final int[] lanes = laneMapping(request, spec, columns);
      if (groups == null || lanes == null) {
        continue;
      }
      final SirixVectorizedExecutor.ServedGroups served = catchUp == null
          ? serveGroups(aggregateReader, definition, array, point, request, groups, lanes,
              primitiveGroups(metadata, spec, groups, request)
                  ? order
                  : null)
          : serveCatchUpGroups(reader, aggregateReader, definition,
              indexes.getIndexDef(spec.projectionId(), IndexType.PROJECTION), array, point, request, groups, lanes,
              catchUp);
      if (served != null) {
        return served;
      }
    }
    return null;
  }

  private static @Nullable ProjectionIndexMetadata projectionMetadata(final StorageEngineReader reader,
      final Indexes indexes, final TemporalAggregateSpec spec) {
    final IndexDef projection = indexes.getIndexDef(spec.projectionId(), IndexType.PROJECTION);
    if (projection == null || !"/[]".equals(projection.getProjectionRootPath().toString())) {
      return null;
    }
    final ProjectionIndexMetadata metadata =
        ProjectionIndexMetadata.parse(ProjectionIndexHOTStorage.readMetadataBlob(reader, spec.projectionId()));
    if (metadata == null || metadata.isStale()) {
      return null;
    }
    return metadata;
  }

  private static SirixVectorizedExecutor.@Nullable ServedGroups serveGroups(final StorageEngineReader aggregateReader,
      final IndexDef definition, final ArrayNode array, final Point point, final RoutedGroupRequest request,
      final int[] groups, final int[] lanes, final @Nullable OutputOrder order) {
    final TemporalAggregateSpec spec = definition.getTemporalAggregateSpec();
    try (TemporalAggregateStorage.Reader storage =
        new TemporalAggregateStorage.Reader(aggregateReader, definition.getID())) {
      final byte[] header = storage.get(TemporalAggregateIndexes.headerKey());
      if (header == null || TemporalAggregateIndexes.header(header).unsupportedRows() != 0) {
        return null;
      }
      final long sourceRows = point.document().getResourceSession().getResourceConfig().storeChildCount()
          ? array.getChildCount()
          : ((JsonDBArray) point.document()).length().longValue();
      return order != null
          ? primitiveGroups(storage, spec, sourceRows, point, request, groups, lanes, order)
          : objectGroups(storage, spec, sourceRows, point, request, groups, lanes);
    }
  }

  private static SirixVectorizedExecutor.@Nullable ServedGroups objectGroups(
      final TemporalAggregateStorage.Reader storage, final TemporalAggregateSpec spec, final long sourceRows,
      final Point point, final RoutedGroupRequest request, final int[] groups, final int[] lanes) {
    final Object2IntLinkedOpenHashMap<List<Sequence>> results = new Object2IntLinkedOpenHashMap<>();
    results.defaultReturnValue(-1);
    final Table summaries = new Table(spec.lanes().size(), 16);
    final long coordinate = DomainHolder.DOMAIN.point(point.instant());
    final TemporalAggregateParts parts = new TemporalAggregateParts(spec, DomainHolder.DOMAIN.height());
    final PointReader points = parts.reader(storage.parts());
    final Asked asked = Asked.of(request, lanes);
    final boolean admitted = storage.groupsWithParts(sourceRows, (key, group) -> {
      if (group.rows() == 0) {
        return;
      }
      final AggregateSummary summary =
          points.point(group.parts(), coordinate, null, asked.counted, asked.added, asked.extremes);
      if (summary.count() == 0) {
        return;
      }
      final Sequence[] allKeys = groupValues(key, spec.groupColumns().size());
      final Sequence[] selected = new Sequence[groups.length];
      for (int i = 0; i < groups.length; i++) {
        selected[i] = allKeys[groups[i]];
      }
      final List<Sequence> groupKey = Arrays.asList(selected);
      final int previous = results.getInt(groupKey);
      if (previous < 0) {
        results.put(groupKey, summaries.append(summary));
      } else {
        summaries.add(previous, summary);
      }
    });
    if (!admitted) {
      return null;
    }
    return servedGroups(request, groups, lanes, results, summaries);
  }

  /** A full permutation of integral maintained keys needs neither key objects nor coalescing. */
  private static boolean primitiveGroups(final ProjectionIndexMetadata metadata, final TemporalAggregateSpec spec,
      final int[] groups, final RoutedGroupRequest request) {
    for (final String function : request.funcs()) {
      if (!"count".equals(function) && !"min".equals(function) && !"max".equals(function)) {
        return false;
      }
    }
    if (groups.length != spec.groupColumns().size()) {
      return false;
    }
    final boolean[] seen = new boolean[groups.length];
    final byte[] kinds = metadata.columnKinds();
    for (final int group : groups) {
      if (seen[group]
          || kinds[spec.groupColumns().get(group)] != ProjectionIndexRowGroupPage.COLUMN_KIND_NUMERIC_LONG) {
        return false;
      }
      seen[group] = true;
    }
    return true;
  }

  private static SirixVectorizedExecutor.@Nullable ServedGroups primitiveGroups(
      final TemporalAggregateStorage.Reader storage, final TemporalAggregateSpec spec, final long sourceRows,
      final Point point, final RoutedGroupRequest request, final int[] groups, final int[] lanes,
      final OutputOrder order) {
    final QNm[] names = outputNames(request);
    final ColumnarRecordSequence.Builder columns =
        new ColumnarRecordSequence.Builder(names, new boolean[names.length], 256);
    final long coordinate = DomainHolder.DOMAIN.point(point.instant());
    final TemporalAggregateParts parts = new TemporalAggregateParts(spec, DomainHolder.DOMAIN.height());
    final PointReader points = parts.reader(storage.parts());
    final long[] keys = new long[groups.length];
    final boolean[] present = new boolean[groups.length];
    final boolean[] supported = {true};
    final Asked asked = Asked.of(request, lanes);
    final boolean admitted = storage.groupsWithParts(sourceRows, (key, group) -> {
      if (!supported[0] || group.rows() == 0) {
        return;
      }
      final AggregateSummary summary =
          points.point(group.parts(), coordinate, null, asked.counted, asked.added, asked.extremes);
      if (summary.count() == 0) {
        return;
      }
      if (!readIntegralGroupKeys(key, keys, present)) {
        supported[0] = false;
        return;
      }
      final int row = columns.addRow();
      for (int index = 0; index < groups.length; index++) {
        if (present[groups[index]]) {
          columns.setLong(index, row, keys[groups[index]]);
        }
      }
      for (int index = 0; index < lanes.length; index++) {
        final int lane = lanes[index];
        final String function = request.funcs()[index];
        if (("min".equals(function) || "max".equals(function)) && summary.present(lane) == 0) {
          continue;
        }
        final long value = switch (function) {
          case "count" -> lane < 0
              ? summary.count()
              : summary.present(lane);
          case "min" -> summary.min(lane);
          case "max" -> summary.max(lane);
          default -> throw new IllegalStateException("Unadmitted aggregate function");
        };
        columns.setLong(groups.length + index, row, value);
      }
    });
    if (!admitted) {
      return null;
    }
    if (!supported[0]) {
      return objectGroups(storage, spec, sourceRows, point, request, groups, lanes);
    }
    final int[] rows = columns.orderByLongs(order.indexes, order.ascending, order.emptyLeast);
    SERVED.increment();
    return new SirixVectorizedExecutor.ServedGroups(columns.build(rows), true);
  }

  private static boolean readIntegralGroupKeys(final byte[] key, final long[] keys, final boolean[] present) {
    int offset = ChangeLogGroupKey.first(key);
    for (int index = 0; index < keys.length; index++) {
      final int kind = ChangeLogGroupKey.kind(key, offset);
      if (kind != ChangeLogGroupKey.MISSING && kind != ChangeLogGroupKey.INTEGER) {
        return false;
      }
      present[index] = kind == ChangeLogGroupKey.INTEGER;
      keys[index] = present[index]
          ? ChangeLogGroupKey.longAt(key, offset)
          : 0;
      offset = ChangeLogGroupKey.end(key, offset);
    }
    if (offset != key.length) {
      throw new IllegalStateException("Trailing temporal group key bytes");
    }
    return true;
  }

  private static QNm[] outputNames(final RoutedGroupRequest request) {
    final QNm[] names = new QNm[request.keyNames().length + request.outNames().length];
    for (int i = 0; i < request.keyNames().length; i++) {
      names[i] = new QNm(request.keyNames()[i]);
    }
    for (int i = 0; i < request.outNames().length; i++) {
      names[request.keyNames().length + i] = new QNm(request.outNames()[i]);
    }
    return names;
  }

  private static SirixVectorizedExecutor.@Nullable ServedGroups serveCatchUpGroups(final StorageEngineReader source,
      final StorageEngineReader aggregateReader, final IndexDef definition, final IndexDef projection,
      final ArrayNode array, final Point point, final RoutedGroupRequest request, final int[] groups, final int[] lanes,
      final DerivedAggregateCatchUp catchUp) {
    final TemporalAggregateSpec spec = definition.getTemporalAggregateSpec();
    try (TemporalAggregateStorage.Reader storage =
        new TemporalAggregateStorage.Reader(aggregateReader, definition.getID())) {
      final byte[] header = storage.get(TemporalAggregateIndexes.headerKey());
      if (header == null || TemporalAggregateIndexes.header(header).unsupportedRows() != 0) {
        return null;
      }
      final TemporalAggregateIndexes.CatchUp tail = catchUp.tail(source, definition, projection);
      if (tail == null) {
        return null;
      }
      final Map<List<Sequence>, AggregateSummary> results = new LinkedHashMap<>();
      final long coordinate = DomainHolder.DOMAIN.point(point.instant());
      final long sourceRows = point.document().getResourceSession().getResourceConfig().storeChildCount()
          ? array.getChildCount()
          : ((JsonDBArray) point.document()).length().longValue();
      final Asked asked = Asked.of(request, lanes);
      final boolean admitted = storage.groupsWithParts(sourceRows, (key, group) -> {
        if (group.rows() == 0 && !tail.contains(key)) {
          return;
        }
        final AggregateSummary summary =
            tail.point(storage.parts(), group.parts(), key, coordinate, asked.counted, asked.added, asked.extremes);
        collectGroup(results, summary, key, spec, groups);
      });
      if (!admitted) {
        return null;
      }
      for (final byte[] key : tail.keys()) {
        if (storage.get(key) == null) {
          collectGroup(results,
              tail.point(storage.parts(), new long[0], key, coordinate, asked.counted, asked.added, asked.extremes),
              key, spec, groups);
        }
      }
      return servedGroups(request, groups, lanes, results);
    }
  }

  /**
   * What a request asks of the lanes, one bit for each lane: the stored parts are read for nothing
   * else (FMT-605).
   *
   * @param counted the lanes whose number of present values is returned
   * @param added the lanes whose sum is returned
   * @param extremes the lanes whose minimum or maximum is returned
   */
  private record Asked(long counted, long added, long extremes) {
    private static Asked of(final RoutedGroupRequest request, final int[] lanes) {
      long counted = 0;
      long added = 0;
      long extremes = 0;
      for (int index = 0; index < lanes.length; index++) {
        final int lane = lanes[index];
        if (lane < 0) {
          // The number of records, which every answer has.
          continue;
        }
        final long bit = 1L << lane;
        switch (request.funcs()[index]) {
          case "count" -> counted |= bit;
          case "sum" -> added |= bit;
          case "min", "max" -> extremes |= bit;
          default -> throw new IllegalStateException("Unadmitted aggregate function");
        }
      }
      return new Asked(counted, added, extremes);
    }
  }

  private static void collectGroup(final Map<List<Sequence>, AggregateSummary> results, final AggregateSummary summary,
      final byte[] key, final TemporalAggregateSpec spec, final int[] groups) {
    if (summary.count() == 0) {
      return;
    }
    final Sequence[] allKeys = groupValues(key, spec.groupColumns().size());
    final Sequence[] selected = new Sequence[groups.length];
    for (int i = 0; i < groups.length; i++) {
      selected[i] = allKeys[groups[i]];
    }
    final AggregateSummary previous = results.putIfAbsent(Arrays.asList(selected), summary);
    if (previous != null) {
      previous.add(summary);
    }
  }

  private static SirixVectorizedExecutor.ServedGroups servedGroups(final RoutedGroupRequest request, final int[] groups,
      final int[] lanes, final Object2IntLinkedOpenHashMap<List<Sequence>> results, final Table summaries) {
    final QNm[] names = outputNames(request);
    final List<Item> items = new ArrayList<>(results.size());
    final AggregateSummary summary = new AggregateSummary(summaries.lanes());
    final ObjectBidirectionalIterator<Entry<List<Sequence>>> entries = results.object2IntEntrySet().fastIterator();
    while (entries.hasNext()) {
      final Entry<List<Sequence>> entry = entries.next();
      summaries.read(entry.getIntValue(), summary);
      final Sequence[] values = new Sequence[names.length];
      for (int i = 0; i < groups.length; i++) {
        values[i] = entry.getKey().get(i);
      }
      for (int i = 0; i < lanes.length; i++) {
        values[groups.length + i] = aggregate(summary, request.funcs()[i], lanes[i]);
      }
      items.add(new ArrayObject(names, values));
    }
    SERVED.increment();
    return new SirixVectorizedExecutor.ServedGroups(new ItemSequence(items.toArray(Item[]::new)), false);
  }

  private static SirixVectorizedExecutor.ServedGroups servedGroups(final RoutedGroupRequest request, final int[] groups,
      final int[] lanes, final Map<List<Sequence>, AggregateSummary> results) {
    final QNm[] names = outputNames(request);
    final List<Item> items = new ArrayList<>(results.size());
    for (final var entry : results.entrySet()) {
      final Sequence[] values = new Sequence[names.length];
      for (int i = 0; i < groups.length; i++) {
        values[i] = entry.getKey().get(i);
      }
      for (int i = 0; i < lanes.length; i++) {
        values[groups.length + i] = aggregate(entry.getValue(), request.funcs()[i], lanes[i]);
      }
      items.add(new ArrayObject(names, values));
    }
    SERVED.increment();
    return new SirixVectorizedExecutor.ServedGroups(new ItemSequence(items.toArray(Item[]::new)), false);
  }

  static @Nullable Point point(final QueryContext ctx, final Tuple tuple,
      final SirixGroupAggregateExpr.RoutedSource routed) {
    final Item tx = Objects.requireNonNull(routed.txTime()).evaluateToItem(ctx, tuple);
    final Item valid = routed.validTime().evaluateToItem(ctx, tuple);
    if (!(tx instanceof DateTime txTime) || !(valid instanceof DateTime validTime) || txTime.getTimezone() == null
        || validTime.getTimezone() == null) {
      return null;
    }
    try {
      final Instant transaction = INSTANT.convert(txTime);
      if (!DomainHolder.DOMAIN.isExact(transaction)
          || !(ctx.getJsonItemStore().lookup(routed.database()) instanceof JsonDBCollection collection)) {
        return null;
      }
      final Instant instant = INSTANT.convert(validTime);
      final JsonDBItem document = collection.getDocument(routed.resource(), transaction);
      if (document == null) {
        return null;
      }
      if (document.getResourceSession().getResourceConfig().getValidTimeConfig() == null) {
        // QRY-804: no point is handed to the caller, so nobody else closes the reader.
        ThreadSafeJsonReadOnlyTrx.releaseOwner(document.getTrxUnpositioned());
        return null;
      }
      return new Point(document, instant);
    } catch (final RuntimeException unservable) {
      // Preserve the routed opener's normal fallback and error semantics.
      return null;
    }
  }

  private static int @Nullable [] groupMapping(final String[] fields, final TemporalAggregateSpec spec,
      final String[] columns) {
    final int[] result = new int[fields.length];
    for (int i = 0; i < fields.length; i++) {
      result[i] = -1;
      for (int j = 0; j < spec.groupColumns().size(); j++) {
        if (fields[i].equals(columns[spec.groupColumns().get(j)])) {
          result[i] = j;
          break;
        }
      }
      if (result[i] < 0) {
        return null;
      }
    }
    return result;
  }

  private static int @Nullable [] laneMapping(final RoutedGroupRequest request, final TemporalAggregateSpec spec,
      final String[] columns) {
    final int[] result = new int[request.funcs().length];
    for (int i = 0; i < result.length; i++) {
      final String function = request.funcs()[i];
      if (!"count".equals(function) && !"sum".equals(function) && !"min".equals(function) && !"max".equals(function)) {
        return null;
      }
      final String field = request.aggFields()[i];
      if (field == null) {
        if (!"count".equals(function)) {
          return null;
        }
        result[i] = -1;
        continue;
      }
      final Lane lane = requestedLane(field, request.computedLanes(), columns);
      result[i] = -1;
      if (lane != null) {
        for (int j = 0; j < spec.lanes().size(); j++) {
          final Lane declared = spec.lanes().get(j);
          if (declared.sameOperand(lane) && (declared.operations() & TemporalAggregateSpec.operation(function)) != 0) {
            result[i] = j;
            break;
          }
        }
      }
      if (result[i] < 0) {
        return null;
      }
    }
    return result;
  }

  private static @Nullable Lane requestedLane(final String field,
      final SirixVectorizedExecutor.ComputedLane @Nullable [] computed, final String[] columns) {
    if (!field.startsWith(SirixVectorizedExecutor.COMPUTED_LANE_PREFIX)) {
      final int column = Arrays.asList(columns).indexOf(field);
      return column < 0
          ? null
          : new Lane(column);
    }
    final int id = Integer.parseInt(field.substring(SirixVectorizedExecutor.COMPUTED_LANE_PREFIX.length()));
    if (computed == null || id < 0 || id >= computed.length) {
      return null;
    }
    final SirixVectorizedExecutor.ComputedLane lane = computed[id];
    final int[] code = lane.code();
    if (code.length != 3 || code[2] != ProjectionIndexByteScan.COMPUTED_OP_MUL || code[0] < 0
        || code[0] >= lane.fields().length || code[1] < 0 || code[1] >= lane.fields().length) {
      return null;
    }
    final int left = Arrays.asList(columns).indexOf(lane.fields()[code[0]]);
    final int right = Arrays.asList(columns).indexOf(lane.fields()[code[1]]);
    return left < 0 || right < 0
        ? null
        : new Lane(left, right);
  }

  private static @Nullable Sequence aggregate(final AggregateSummary summary, final String function, final int lane) {
    return switch (function) {
      case "count" -> new Int64(lane < 0
          ? summary.count()
          : summary.present(lane));
      case "sum" -> summary.sumFitsLong(lane)
          ? new Int64(summary.sumLongExact(lane))
          : new Int(new BigDecimal(summary.sum(lane)));
      case "min" -> summary.present(lane) == 0
          ? null
          : new Int64(summary.min(lane));
      case "max" -> summary.present(lane) == 0
          ? null
          : new Int64(summary.max(lane));
      default -> throw new IllegalStateException("Unadmitted aggregate function");
    };
  }

  private static Sequence[] groupValues(final byte[] key, final int columns) {
    final Sequence[] values = new Sequence[columns];
    int offset = ChangeLogGroupKey.first(key);
    for (int i = 0; i < columns; i++) {
      values[i] = switch (ChangeLogGroupKey.kind(key, offset)) {
        case ChangeLogGroupKey.MISSING -> null;
        case ChangeLogGroupKey.INTEGER -> new Int64(ChangeLogGroupKey.longAt(key, offset));
        case ChangeLogGroupKey.STRING -> new Str(ChangeLogGroupKey.stringAt(key, offset));
        default -> ChangeLogGroupKey.booleanAt(key, offset)
            ? Bool.TRUE
            : Bool.FALSE;
      };
      offset = ChangeLogGroupKey.end(key, offset);
    }
    if (offset != key.length) {
      throw new IllegalStateException("Trailing temporal group key bytes");
    }
    return values;
  }
}
