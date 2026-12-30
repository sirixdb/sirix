package io.sirix.durability;

import io.brackit.query.atomic.Atomic;
import io.brackit.query.atomic.Dec;
import io.brackit.query.atomic.Int64;
import io.brackit.query.atomic.QNm;
import io.brackit.query.atomic.Str;
import io.sirix.access.Databases;
import io.sirix.access.trx.node.json.JsonIndexController;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.axis.DescendantAxis;
import io.sirix.axis.temporal.RecordRevisionsLookup;
import io.sirix.durability.JsonModel.Kind;
import io.sirix.durability.JsonModel.Node;
import io.sirix.durability.StoredHistory.State;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexType;
import io.sirix.index.SearchMode;
import io.sirix.index.aggregate.AggregateSummary;
import io.sirix.index.aggregate.TemporalAggregateDomain;
import io.sirix.index.aggregate.TemporalAggregateParts;
import io.sirix.index.aggregate.TemporalAggregateStorage;
import io.sirix.index.cas.CASFilter;
import io.sirix.index.changelog.ChangeLogSlab;
import io.sirix.index.changelog.ChangeLogStorage;
import io.sirix.index.interval.IntervalDomain;
import io.sirix.index.interval.ValidTimeIntervalIndexFactory;
import io.sirix.index.path.json.JsonPCRCollector;
import io.sirix.index.path.summary.PathSummaryReader;
import io.sirix.index.projection.GlobalValueDictionary;
import io.sirix.index.projection.ProjectionDoubleEncoding;
import io.sirix.index.projection.ProjectionIndexHOTStorage;
import io.sirix.index.projection.ProjectionIndexMetadata;
import io.sirix.index.projection.ProjectionIndexRowGroupPage;
import io.sirix.index.projection.ProjectionTemporalCodec;
import io.sirix.index.redblacktree.keyvalue.NodeReferences;
import io.sirix.index.vector.VectorSearchResult;
import io.sirix.node.NodeKind;
import io.sirix.node.SirixDeweyID;
import io.sirix.page.PageConstants;
import org.jspecify.annotations.Nullable;
import org.roaringbitmap.longlong.LongIterator;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.Predicate;

import static java.util.Objects.requireNonNull;

/**
 * Reads every revision of a {@link StoredHistory} completely, through the cursor and through every
 * index, and compares it with the model. The first difference is an {@link AssertionError} that
 * names the history, the revision and the place.
 */
public final class StoredHistoryCheck {

  private final StoredHistory history;
  private final String when;
  private final boolean recovered;
  private String where = "";
  private long compared;

  private StoredHistoryCheck(final StoredHistory history, final String when, final boolean recovered) {
    this.history = history;
    this.when = when;
    this.recovered = recovered;
  }

  /**
   * Opens the store at {@code location} with empty caches and reads revisions 1 to {@code newest}.
   *
   * @return how many values, rows and index answers were compared
   */
  public static long everyRevision(final StoredHistory history, final java.nio.file.Path location, final int newest,
      final String when) {
    return everyRevision(history, location, newest, when, false);
  }

  /**
   * The same for a store that is {@code recovered} from a crash. The derived resource then catches up
   * with the newest revision (TXN-612) and may leave out older ones, whose aggregates a query reads
   * from the document.
   */
  public static long everyRevision(final StoredHistory history, final java.nio.file.Path location, final int newest,
      final String when, final boolean recovered) {
    Databases.clearGlobalCaches();
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(location);
        JsonResourceSession session = database.beginResourceSession(StoredHistory.RESOURCE)) {
      final StoredHistoryCheck check = new StoredHistoryCheck(history, when, recovered);
      check.same(newest, session.getMostRecentRevisionNumber(), "newest revision");
      for (int revision = 1; revision <= newest; revision++) {
        check.revision(session, revision);
      }
      return check.compared;
    }
  }

  private void same(final @Nullable Object expected, final @Nullable Object found, final String what) {
    compared++;
    if (!Objects.equals(expected, found)) {
      throw new AssertionError(history.plan + "\n  " + when + "\n  " + where + ": " + what + "\n  expected "
          + cut(expected) + "\n  found    " + cut(found));
    }
  }

  private static String cut(final @Nullable Object value) {
    final String text = value instanceof String string
        ? '"' + string + '"'
        : String.valueOf(value);
    return text.length() <= 600
        ? text
        : text.substring(0, 600) + "... (" + text.length() + " characters)";
  }

  private void revision(final JsonResourceSession session, final int revision) {
    final State state = history.revisions.get(revision);
    where = "revision " + revision;
    try (JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
      document(reader, state);
      final JsonIndexController controller = session.getRtxIndexController(revision);
      postings(controller, reader, state);
      validTime(reader.getStorageEngineReader(), state);
      projection(reader.getStorageEngineReader(), state);
      nodeHistories(reader, revision);
      changeLog(reader.getStorageEngineReader(), revision);
      aggregates(controller, reader.getStorageEngineReader(), state);
      for (final Map.Entry<Long, float[]> vector : state.vectors.entrySet()) {
        final VectorSearchResult nearest = StoredHistory.VECTORS.searchKnn(reader.getStorageEngineReader(),
            StoredHistory.VECTOR_DEFINITION, vector.getValue(), 1);
        same(1, nearest.count(), "neighbours of vector " + vector.getKey());
        same(vector.getKey(), nearest.nodeKeyAt(0), "nearest vector");
      }
    }
    paths(session, revision, state);
  }

  // ---------------------------------------------------------------------------------------------
  // The document
  // ---------------------------------------------------------------------------------------------

  private void document(final JsonNodeReadOnlyTrx reader, final State state) {
    reader.moveToDocumentRoot();
    same(1L, reader.getChildCount(), "children of the document");
    same(true, reader.moveToFirstChild(), "the document has a node");
    final Node array = state.document.children.getFirst();
    same(size(array) - 1, reader.getDescendantCount(), "descendants of the array");
    final SirixDeweyID[] last = new SirixDeweyID[1];
    node(reader, array, 0, -1, last);
    same(false, reader.moveToRightSibling(), "the document has a second node");
    // By key as well: a cursor that jumps reads other pages in another order.
    final List<Node> nodes = new ArrayList<>();
    collect(array, nodes);
    for (int i = nodes.size() - 1; i >= 0; i -= 3) {
      final Node node = nodes.get(i);
      same(true, reader.moveTo(node.key), "node " + node.key + " exists");
      value(reader, node);
    }
  }

  private void node(final JsonNodeReadOnlyTrx reader, final Node node, final long parent, final long left,
      final SirixDeweyID[] last) {
    final String at = "node " + node.key;
    same(node.key, reader.getNodeKey(), "node key below " + parent + " behind " + left);
    same(parent, reader.getParentKey(), "parent of " + at);
    same(left, reader.hasLeftSibling()
        ? reader.getLeftSiblingKey()
        : -1L, "left sibling of " + at);
    value(reader, node);
    final SirixDeweyID label = reader.getDeweyID();
    if (label != null) {
      same(true, last[0] == null || last[0].compareTo(label) < 0, "Dewey order at " + at);
      last[0] = label;
    }
    if (node.kind == Kind.OBJECT || node.kind == Kind.ARRAY) {
      same((long) node.children.size(), reader.getChildCount(), "children of " + at);
      same(size(node) - 1, reader.getDescendantCount(), "descendants of " + at);
      same(!node.children.isEmpty(), reader.hasFirstChild(), "first child of " + at);
      long before = -1;
      boolean more = reader.moveToFirstChild();
      for (final Node child : node.children) {
        same(true, more, "child " + child.key + " of " + at + " exists");
        node(reader, child, node.key, before, last);
        before = child.key;
        more = reader.moveToRightSibling();
      }
      same(false, more, "more children of " + at);
      reader.moveTo(node.key);
    }
  }

  private void value(final JsonNodeReadOnlyTrx reader, final Node node) {
    final String at = "node " + node.key;
    final NodeKind kind = reader.getKind();
    same(node.name != null || node.kind == Kind.OBJECT || node.kind == Kind.ARRAY
        ? (node.name == null
            ? ""
            : "OBJECT_NAMED_") + node.kind
        : node.kind + "_VALUE", kind.toString(), "kind of " + at);
    same(node.name, reader.getName() == null
        ? null
        : reader.getName().getLocalName(), "name of " + at);
    switch (node.kind) {
      case STRING -> same(node.value, reader.getValue(), "text of " + at);
      case NUMBER -> {
        final Number number = reader.getNumberValue();
        same(0, node.number().compareTo(decimal(number)), "number of " + at + ", written " + node.value + ", read "
            + number + " (" + number.getClass().getSimpleName() + ")");
        same(node.binary, number instanceof Double, "the number of " + at + " is a double");
      }
      case BOOLEAN -> same(node.value, Boolean.toString(reader.getBooleanValue()), "truth value of " + at);
      default -> {
        // The other kinds hold no value of their own.
      }
    }
  }

  private static BigDecimal decimal(final Number number) {
    return new BigDecimal(number.toString());
  }

  private static long size(final Node node) {
    long size = 1;
    for (final Node child : node.children) {
      size += size(child);
    }
    return size;
  }

  private static void collect(final Node node, final List<Node> nodes) {
    nodes.add(node);
    for (final Node child : node.children) {
      collect(child, nodes);
    }
  }

  // ---------------------------------------------------------------------------------------------
  // Indexes that list node keys
  // ---------------------------------------------------------------------------------------------

  private static List<Node> records(final State state) {
    return state.document.children.getFirst().children;
  }

  private static Set<Long> members(final State state, final String member, final Predicate<Node> filter) {
    final Set<Long> keys = new TreeSet<>();
    for (final Node recordNode : records(state)) {
      final Node node = recordNode.member(member);
      if (node != null && filter.test(node)) {
        keys.add(node.key);
      }
    }
    return keys;
  }

  private static Set<Long> collect(final Iterator<NodeReferences> hits) {
    final Set<Long> keys = new TreeSet<>();
    while (hits.hasNext()) {
      final LongIterator postings = hits.next().getNodeKeys().getLongIterator();
      while (postings.hasNext()) {
        if (!keys.add(postings.next())) {
          throw new AssertionError("an index names a node twice");
        }
      }
    }
    return keys;
  }

  private void postings(final JsonIndexController controller, final JsonNodeReadOnlyTrx reader, final State state) {
    final StorageEngineReader storage = reader.getStorageEngineReader();
    final IndexDef names = controller.getIndexes().getIndexDef(PageConstants.JSON_NAME_INDEX_OFFSET, IndexType.NAME);
    final Map<String, Set<Long>> named = new TreeMap<>();
    final List<Node> nodes = new ArrayList<>();
    collect(state.document.children.getFirst(), nodes);
    for (final Node node : nodes) {
      if (node.name != null) {
        named.computeIfAbsent(node.name, ignored -> new TreeSet<>()).add(node.key);
      }
    }
    for (final String name : List.of("id", "zone", "hits", "price", "num", "text", "note", "stamp", "lo", "hi", "tags",
        "absent")) {
      same(named.getOrDefault(name, Set.of()),
          collect(controller.openNameIndex(storage, names, controller.createNameFilter(Set.of(name)))),
          "name index, " + name);
    }

    final IndexDef paths = controller.getIndexes().getIndexDef(0, IndexType.PATH);
    for (final String member : List.of("price", "zone")) {
      same(members(state, member, node -> true),
          collect(
              controller.openPathIndex(storage, paths, controller.createPathFilter(Set.of("/[]/" + member), reader))),
          "path index, " + member);
    }

    final IndexDef prices = controller.getIndexes().getIndexDef(StoredHistory.PRICE_INDEX, IndexType.CAS);
    same(members(state, "price", node -> true), collect(controller.openCASIndex(storage, prices, (CASFilter) null)),
        "all prices");
    for (long price = -41; price <= 41; price += 6) {
      final BigDecimal bound = BigDecimal.valueOf(price);
      same(members(state, "price", node -> node.number().compareTo(bound) == 0),
          cas(controller, reader, prices, "price", new Int64(price), SearchMode.EQUAL), "price = " + price);
      same(members(state, "price", node -> node.number().compareTo(bound) > 0),
          cas(controller, reader, prices, "price", new Int64(price), SearchMode.GREATER), "price > " + price);
      same(members(state, "price", node -> node.number().compareTo(bound) <= 0),
          cas(controller, reader, prices, "price", new Int64(price), SearchMode.LOWER_OR_EQUAL), "price <= " + price);
    }

    final IndexDef texts = controller.getIndexes().getIndexDef(StoredHistory.TEXT_INDEX, IndexType.CAS);
    same(members(state, "text", node -> true), collect(controller.openCASIndex(storage, texts, (CASFilter) null)),
        "all texts");
    final IndexDef numbers = controller.getIndexes().getIndexDef(StoredHistory.NUM_INDEX, IndexType.CAS);
    final Predicate<Node> indexed = indexedDecimals(reader, numbers, state);
    same(members(state, "num", indexed), collect(controller.openCASIndex(storage, numbers, (CASFilter) null)),
        "all numbers");
    final Set<String> asked = new TreeSet<>();
    for (final Node recordNode : records(state)) {
      final String text = recordNode.always("text").text();
      if (asked.add(text)) {
        same(members(state, "text", node -> text.equals(node.value)),
            cas(controller, reader, texts, "text", new Str(text), SearchMode.EQUAL), "text = " + cut(text));
      }
      final Node num = recordNode.always("num");
      if (asked.add("# " + num.value)) {
        same(members(state, "num", node -> node.number().compareTo(num.number()) == 0 && indexed.test(node)),
            cas(controller, reader, numbers, "num", new Dec(num.number()), SearchMode.EQUAL), "num = " + num.value);
      }
    }
  }

  /**
   * An index of decimals does not list a number whose text has an exponent, which xs:decimal does not
   * have. Its definition then says that it is not complete, and a query reads the document instead.
   */
  private Predicate<Node> indexedDecimals(final JsonNodeReadOnlyTrx reader, final IndexDef numbers, final State state) {
    final Set<Long> refused = members(state, "num", node -> {
      reader.moveTo(node.key);
      return reader.getNumberValue().toString().indexOf('E') >= 0;
    });
    same(true, refused.isEmpty() || !numbers.hasCompleteNumericCoverage(),
        "the decimal index says that it does not list " + refused);
    return node -> !refused.contains(node.key);
  }

  private static Set<Long> cas(final JsonIndexController controller, final JsonNodeReadOnlyTrx reader,
      final IndexDef definition, final String member, final Atomic key, final SearchMode mode) {
    return collect(controller.openCASIndex(reader.getStorageEngineReader(), definition,
        controller.createCASFilter(Set.of("/[]/" + member), key, mode, new JsonPCRCollector(reader))));
  }

  private void validTime(final StorageEngineReader storage, final State state) {
    final IntervalDomain domain = new IntervalDomain();
    final var tree = ValidTimeIntervalIndexFactory.createReaderTree(storage, 0, domain);
    final Set<Long> all = new TreeSet<>();
    tree.forEachRef(all::add);
    final Set<Long> records = new TreeSet<>();
    records(state).forEach(recordNode -> records.add(recordNode.key));
    same(records, all, "all records with a valid time");
    for (int point = 0; point < 9; point++) {
      final Instant instant =
          Instant.ofEpochSecond(StoredHistory.START + point * (2 * StoredHistory.VALID_SPAN / 8) + point);
      final Set<Long> expected = new TreeSet<>();
      for (final Node recordNode : records(state)) {
        if (validAt(recordNode, instant)) {
          expected.add(recordNode.key);
        }
      }
      final Set<Long> hits = new TreeSet<>();
      tree.stab(domain.point(instant), hits::add);
      same(expected, hits, "records valid at " + instant);
    }
  }

  private static boolean validAt(final Node recordNode, final Instant instant) {
    return !Instant.parse(recordNode.always("lo").text()).isAfter(instant)
        && Instant.parse(recordNode.always("hi").text()).isAfter(instant);
  }

  private void paths(final JsonResourceSession session, final int revision, final State state) {
    final Map<String, Long> expected = new HashMap<>();
    for (final Node recordNode : records(state)) {
      for (final Node member : recordNode.children) {
        expected.merge(member.name, 1L, Long::sum);
      }
    }
    final Map<String, Long> found = new HashMap<>();
    try (PathSummaryReader summary = session.openPathSummary(revision)) {
      summary.moveToDocumentRoot();
      for (final DescendantAxis axis = new DescendantAxis(summary); axis.hasNext();) {
        axis.nextLong();
        final QNm name = summary.getName();
        if (summary.getLevel() == 2 && name != null) {
          found.merge(name.getLocalName(), (long) summary.getReferences(), Long::sum);
        }
      }
    }
    for (final String member : expected.keySet()) {
      same(expected.get(member), found.get(member), "uses of the path /[]/" + member);
    }
  }

  // ---------------------------------------------------------------------------------------------
  // The projection, the change log and the aggregates
  // ---------------------------------------------------------------------------------------------

  private void projection(final StorageEngineReader storage, final State state) {
    final ProjectionIndexMetadata metadata =
        ProjectionIndexMetadata.parse(ProjectionIndexHOTStorage.readMetadataBlob(storage, 0));
    same(true, metadata != null && !metadata.isStale(), "the projection is usable");
    final Map<Long, Node> records = new HashMap<>();
    records(state).forEach(recordNode -> records.put(recordNode.key, recordNode));
    final List<Long> order = new ArrayList<>();
    boolean ordered = true;
    for (final byte[] payload : ProjectionIndexHOTStorage.readAllRowGroupsFromColumnSegmentSlots(storage, 0,
        metadata.rowGroupCount())) {
      final ProjectionIndexRowGroupPage rows = ProjectionIndexRowGroupPage.deserialize(payload);
      ordered &= !rows.hasOrderExceptions();
      for (int row = 0; row < rows.getRowCount(); row++) {
        final long key = rows.recordKeys()[row];
        order.add(key);
        final Node recordNode = records.get(key);
        same(true, recordNode != null, "projection row of record " + key + " belongs to a record");
        requireNonNull(recordNode);
        for (int column = 0; column < StoredHistory.COLUMNS.size(); column++) {
          projected(storage, metadata, rows, row, column, recordNode);
        }
      }
    }
    if (!ordered) {
      order.sort(null);
    }
    final List<Long> expected = new ArrayList<>(records(state).stream().map(recordNode -> recordNode.key).toList());
    if (!ordered) {
      expected.sort(null);
    }
    same(expected, order, "rows of the projection");
  }

  /**
   * A cell that says it is exact has the value of the record. Otherwise its column says that it does
   * not hold every value, and a query reads the document.
   */
  private void projected(final StorageEngineReader storage, final ProjectionIndexMetadata metadata,
      final ProjectionIndexRowGroupPage rows, final int row, final int column, final Node recordNode) {
    final Node member = recordNode.member(StoredHistory.COLUMNS.get(column));
    final String at = "projection, record " + recordNode.key + ", " + StoredHistory.COLUMNS.get(column);
    final boolean present = (rows.presenceColumnBits(column)[row >> 6] >>> row & 1) != 0;
    final byte kind = rows.columnKind(column);
    if (!present) {
      same(true, member == null || rows.columnUnrepresentable(column), at + " is absent and the column says so");
      return;
    }
    same(true, member != null, at + " is present");
    requireNonNull(member);
    if (rows.columnUnrepresentable(column) || rows.columnNumericNonIntegral(column)) {
      return;
    }
    if (kind == ProjectionIndexRowGroupPage.COLUMN_KIND_STRING_DICT) {
      final byte[] text = rows.stringDictionary(column)[rows.stringDictIdColumn(column)[row]];
      same(Kind.STRING, member.kind, at + " is a text");
      same(member.value, new String(text, StandardCharsets.UTF_8), at);
    } else if (kind == ProjectionIndexRowGroupPage.COLUMN_KIND_STRING_GLOBAL) {
      same(Kind.STRING, member.kind, at + " is a text");
      same(member.value, GlobalValueDictionary.value(metadata.valueDictionaryHeaderKey(column),
          (int) rows.numericColumn(column)[row], storage), at + ", from the dictionary");
    } else {
      cell(kind, rows.numericColumn(column)[row], rows.columnPureUtcTimestamp(column), member, at);
    }
  }

  private void cell(final byte kind, final long cell, final boolean utc, final Node member, final String at) {
    switch (kind) {
      case ProjectionIndexRowGroupPage.COLUMN_KIND_NUMERIC_LONG -> {
        same(Kind.NUMBER, member.kind, at + " is a number");
        same(0, member.number().compareTo(BigDecimal.valueOf(cell)),
            at + ", written " + member.value + ", kept " + cell);
      }
      case ProjectionIndexRowGroupPage.COLUMN_KIND_NUMERIC_DOUBLE -> {
        same(Kind.NUMBER, member.kind, at + " is a number");
        final double kept = ProjectionDoubleEncoding.decode(cell);
        // A double that is not exactly the number must not pass for it, however near it is.
        same(member.binary
            ? new BigDecimal(Double.parseDouble(member.value))
            : member.number().stripTrailingZeros(),
            member.binary
                ? new BigDecimal(kept)
                : new BigDecimal(kept).stripTrailingZeros(),
            at + ", written " + member.value);
      }
      case ProjectionIndexRowGroupPage.COLUMN_KIND_TIMESTAMP -> {
        final String text = ProjectionTemporalCodec.formatToString(ProjectionTemporalCodec.displayOf(kind), cell);
        same(member.value, utc
            ? text + "Z"
            : text, at);
      }
      default -> throw new AssertionError("column kind " + kind + " is not part of this history");
    }
  }

  /** A slab lists every record that differs from its base revision, with both of its rows. */
  private void changeLog(final StorageEngineReader storage, final int revision) {
    final ChangeLogSlab slab = ChangeLogStorage.read(storage, 0, revision);
    if (revision == 1) {
      same(List.of(), slab.entries(), "the revision that declares the log starts it");
      return;
    }
    final Map<Long, Node> before = new TreeMap<>();
    final Map<Long, Node> after = new TreeMap<>();
    if (slab.baseRevision() > 0) {
      records(history.revisions.get(slab.baseRevision())).forEach(recordNode -> before.put(recordNode.key, recordNode));
    }
    records(history.revisions.get(revision)).forEach(recordNode -> after.put(recordNode.key, recordNode));
    final Set<Long> missing = new TreeSet<>(before.keySet());
    missing.addAll(after.keySet());
    missing.removeIf(key -> sameRow(before.get(key), after.get(key)));
    for (final ChangeLogSlab.Entry entry : slab.entries()) {
      missing.remove(entry.record());
      row(slab.kinds(), before.get(entry.record()), entry.before(), "change log before, record " + entry.record());
      row(slab.kinds(), after.get(entry.record()), entry.after(), "change log after, record " + entry.record());
    }
    same(Set.of(), missing, "records missing in the change log on " + slab.baseRevision());
  }

  private static boolean sameRow(final @Nullable Node before, final @Nullable Node after) {
    if (before == null || after == null) {
      return before == after;
    }
    for (final String column : StoredHistory.COLUMNS) {
      final Node old = before.member(column);
      final Node now = after.member(column);
      if (old == null || now == null
          ? old != now
          : old.kind != now.kind || !Objects.equals(old.value, now.value)) {
        return false;
      }
    }
    return true;
  }

  private void row(final byte[] kinds, final @Nullable Node recordNode, final ChangeLogSlab.@Nullable Row row,
      final String at) {
    same(recordNode == null, row == null, at + " exists");
    if (recordNode == null || row == null) {
      return;
    }
    for (int column = 0; column < kinds.length; column++) {
      final String cell = at + ", " + StoredHistory.COLUMNS.get(column);
      final Node member = recordNode.member(StoredHistory.COLUMNS.get(column));
      final boolean exact = (row.flags[column] & (ChangeLogSlab.UNREPRESENTABLE | ChangeLogSlab.NON_INTEGRAL)) == 0;
      if (!row.present(column)) {
        same(true, member == null || !exact, cell + " is absent and the row says so");
      } else if (exact) {
        same(true, member != null, cell + " is present");
        requireNonNull(member);
        if (kinds[column] == ChangeLogSlab.STRING) {
          same(member.value, row.text[column] instanceof byte[] text
              ? new String(text, StandardCharsets.UTF_8)
              : row.text[column], cell);
        } else {
          cell(switch (kinds[column]) {
            case ChangeLogSlab.DOUBLE -> ProjectionIndexRowGroupPage.COLUMN_KIND_NUMERIC_DOUBLE;
            case ChangeLogSlab.TIMESTAMP -> ProjectionIndexRowGroupPage.COLUMN_KIND_TIMESTAMP;
            default -> ProjectionIndexRowGroupPage.COLUMN_KIND_NUMERIC_LONG;
          }, row.numbers[column], false, member, cell);
        }
      }
    }
  }

  private void aggregates(final JsonIndexController controller, final StorageEngineReader source, final State state) {
    final StorageEngineReader derived = source.getDerivedIndexReader();
    final IndexDef definition = controller.getIndexes().getIndexDef(0, IndexType.TEMPORAL_AGGREGATE);
    if (derived == null && recovered && source.getRevisionNumber() < history.newestRevision()) {
      return;
    }
    same(true, derived != null && definition != null, "the derived resource holds the revision");
    final TemporalAggregateDomain domain = new TemporalAggregateDomain();
    final TemporalAggregateParts parts =
        new TemporalAggregateParts(definition.getTemporalAggregateSpec(), domain.height());
    for (int point = 0; point < 5; point++) {
      final Instant instant =
          Instant.ofEpochSecond(StoredHistory.START + point * (2 * StoredHistory.VALID_SPAN / 5) + 9);
      final Map<String, long[]> groups = new TreeMap<>();
      for (final Node recordNode : records(state)) {
        if (validAt(recordNode, instant)) {
          final Node zone = recordNode.member("zone");
          final long[] group = groups.computeIfAbsent(zone == null
              ? ""
              : zone.value, ignored -> new long[] {0, 0, Long.MAX_VALUE, Long.MIN_VALUE});
          final long price = recordNode.always("price").number().longValueExact();
          group[0]++;
          group[1] += price;
          group[2] = Math.min(group[2], price);
          group[3] = Math.max(group[3], price);
        }
      }
      final List<String> expected = new ArrayList<>(groups.values().stream().map(Arrays::toString).toList());
      final List<String> found = new ArrayList<>();
      try (TemporalAggregateStorage.Reader storage = new TemporalAggregateStorage.Reader(derived, 0)) {
        same(true, storage.groups(100, (key, group) -> {
          final AggregateSummary summary = parts.point(storage.parts(), group.parts(), domain.point(instant));
          if (summary.count() > 0) {
            found.add(Arrays.toString(
                new long[] {summary.count(), summary.sum(0).longValueExact(), summary.min(0), summary.max(0)}));
          }
        }), "the groups fit");
      }
      expected.sort(null);
      found.sort(null);
      same(expected, found, "count, sum, least and greatest price by zone at " + instant);
    }
  }

  // ---------------------------------------------------------------------------------------------
  // Node histories
  // ---------------------------------------------------------------------------------------------

  /** VER-207: a node changes in the revisions that create it, remove it or give it another write. */
  private void nodeHistories(final JsonNodeReadOnlyTrx reader, final int revision) {
    final Map<Long, Long> before = new HashMap<>();
    final Map<Long, List<Integer>> changes = new HashMap<>();
    for (int past = 1; past <= revision; past++) {
      final Map<Long, Long> now = new HashMap<>();
      final List<Node> nodes = new ArrayList<>();
      collect(history.revisions.get(past).document.children.getFirst(), nodes);
      for (final Node node : nodes) {
        now.put(node.key, node.write);
        if (!Objects.equals(before.get(node.key), node.write)) {
          changes.computeIfAbsent(node.key, ignored -> new ArrayList<>()).add(past);
        }
      }
      for (final Long gone : before.keySet()) {
        if (!now.containsKey(gone)) {
          requireNonNull(changes.get(gone)).add(past);
        }
      }
      before.clear();
      before.putAll(now);
    }
    final List<Node> nodes = new ArrayList<>();
    collect(history.revisions.get(revision).document.children.getFirst(), nodes);
    for (final Node node : nodes) {
      if (node.children.isEmpty() && node.kind != Kind.OBJECT && node.kind != Kind.ARRAY) {
        final int[] stored = RecordRevisionsLookup.revisionsFor(reader, node.key);
        same(changes.get(node.key), stored == null
            ? null
            : Arrays.stream(stored).boxed().toList(), "revisions of node " + node.key);
      }
    }
  }
}
