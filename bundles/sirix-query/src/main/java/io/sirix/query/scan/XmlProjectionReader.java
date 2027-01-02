package io.sirix.query.scan;

import io.brackit.query.QueryContext;
import io.brackit.query.atomic.Dbl;
import io.brackit.query.atomic.Int32;
import io.brackit.query.atomic.Int64;
import io.brackit.query.atomic.Numeric;
import io.brackit.query.atomic.QNm;
import io.brackit.query.atomic.Una;
import io.brackit.query.compiler.optimizer.PredicateNode;
import io.brackit.query.jdm.Item;
import io.brackit.query.jdm.Iter;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jsonitem.object.ArrayObject;
import io.brackit.query.sequence.ItemSequence;
import io.sirix.api.ResourceSession;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.index.projection.ProjectionDoubleEncoding;
import io.sirix.index.projection.ProjectionIndexCatalog;
import io.sirix.index.projection.ProjectionIndexRegistry;
import io.sirix.index.projection.ProjectionIndexRowGroupPage;
import io.sirix.node.NodeKind;
import io.sirix.query.compiler.optimizer.XmlProjectionPlan;
import io.sirix.query.compiler.optimizer.XmlProjectionPlan.Aggregate;
import io.sirix.query.compiler.optimizer.XmlProjectionPlan.Field;
import io.sirix.query.compiler.optimizer.XmlProjectionPlan.Groups;
import io.sirix.query.compiler.optimizer.XmlProjectionPlan.Records;
import io.sirix.query.compiler.optimizer.XmlProjectionPlan.Route;
import io.sirix.query.compiler.optimizer.XmlProjectionPlan.Rows;
import io.sirix.query.node.XmlDBCollection;
import io.sirix.query.node.XmlDBNode;
import io.sirix.query.node.XmlDBStore;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.LongAdder;

/**
 * Answers the routes of an {@link XmlProjectionPlan} from the projections of an XML resource.
 *
 * <p>
 * The kernels are those of JSON. What is different is here: a cell is a text without a type, so an
 * index is taken only when its column gives that text, or the number of it, as the document would
 * (QRY-912). Everything else is {@code null}, and the caller reads the document.
 */
public final class XmlProjectionReader implements AutoCloseable {

  private static final Logger LOGGER = LoggerFactory.getLogger(XmlProjectionReader.class);
  private static final int MAX_EXECUTORS = 8;
  private static final double LARGEST_EXACT_INTEGER = 0x1p53;
  private static final LongAdder SERVED = new LongAdder();
  private static final LongAdder FAILED = new LongAdder();

  /**
   * The session is part of the key: a resource may be closed and opened again under the same name.
   */
  private record Revision(XmlResourceSession session, int number) {
  }

  /**
   * The answer of one route.
   *
   * @param route its place in the plan
   * @param rows the rows for the rest of the query, or the result when the route has no rest
   */
  public record Answer(int route, @Nullable Sequence rows) {
  }

  private final SirixVectorizedExecutor.ExecutionLifecycle lifecycle;
  private final Map<Revision, SirixVectorizedExecutor> executors = new LinkedHashMap<>(MAX_EXECUTORS * 2, 0.75f, true);
  /**
   * The last revision seen without a projection: an expression in a loop asks for it again and again.
   */
  private volatile @Nullable Revision withoutProjections;
  private boolean closed;

  public XmlProjectionReader(final SirixVectorizedExecutor.ExecutionLifecycle lifecycle) {
    this.lifecycle = Objects.requireNonNull(lifecycle, "lifecycle");
  }

  /** How many expressions were answered from a projection of an XML resource in this process. */
  public static long servedCount() {
    return SERVED.sum();
  }

  /**
   * How many times an index could not be read as expected, so that the document was read in its
   * place.
   */
  public static long failedCount() {
    return FAILED.sum();
  }

  /**
   * Whether a resource has a projection index in a revision, for deciding whether a query over it is
   * worth a plan. A wrong answer changes the work and never the result.
   *
   * @param revision the revision, or -1 for the one that the store reads when a query names none
   * @return {@code false} when there is none; {@code true} also when that cannot be told
   */
  public static boolean mayHaveProjections(final XmlDBStore store, final String database, final String resource,
      final int revision) {
    try {
      // The collection and the session are those the evaluation uses, and stay with the store.
      final XmlDBCollection collection = store.lookup(database);
      if (collection == null) {
        return false;
      }
      final XmlResourceSession session = collection.getDatabase().beginResourceSession(resource);
      return ProjectionIndexCatalog.hasProjections(session, SirixVectorizedExecutor.projectionRegistryKey(session),
          revision == -1
              ? store.implicitRevisions().revision(session)
              : revision);
    } catch (final RuntimeException unreadable) {
      return true; // the evaluation reports it, if it is a fault at all
    }
  }

  /**
   * Answer a plan.
   *
   * @param document the value of the plan's document expression
   * @return the answer of the first route that an index holds, or {@code null}
   */
  public @Nullable Answer answer(final QueryContext context, final @Nullable Sequence document,
      final XmlProjectionPlan plan) {
    if (!(document instanceof XmlDBNode node)) {
      return null;
    }
    final XmlNodeReadOnlyTrx trx = node.getTrx();
    // A writer sees changes that no index of a revision holds.
    if (trx instanceof XmlNodeTrx || trx.isClosed() || trx.getKind() != NodeKind.XML_DOCUMENT) {
      return null;
    }
    final XmlResourceSession session = trx.getResourceSession();
    final int revision = trx.getRevisionNumber();
    final Revision none = withoutProjections;
    if (none != null && none.number == revision && none.session.equals(session)) {
      return null;
    }
    final SirixVectorizedExecutor executor = executor(new Revision(session, revision));
    if (executor == null) {
      return null;
    }
    final SirixExecutorProvider.Lease lease = executor.acquire(context, null);
    if (lease == null) {
      return null;
    }
    try (lease) {
      final List<Route> routes = plan.routes();
      for (int route = 0; route < routes.size(); route++) {
        final Answer answer = answerOrNull(executor, context, node, routes.get(route), route);
        if (answer != null) {
          SERVED.increment();
          return answer;
        }
      }
    }
    return null;
  }

  private @Nullable SirixVectorizedExecutor executor(final Revision revision) {
    final SirixVectorizedExecutor made;
    SirixVectorizedExecutor retired = null;
    synchronized (executors) {
      if (closed) {
        return null;
      }
      final SirixVectorizedExecutor known = executors.get(revision);
      if (known != null) {
        return known;
      }
      if (!ProjectionIndexCatalog.hasProjections(revision.session,
          SirixVectorizedExecutor.projectionRegistryKey(revision.session), revision.number)) {
        withoutProjections = revision;
        return null;
      }
      made = SirixVectorizedExecutor.ofXmlProjections(revision.session, revision.number, lifecycle);
      executors.put(revision, made);
      if (executors.size() > MAX_EXECUTORS) {
        final Iterator<SirixVectorizedExecutor> eldest = executors.values().iterator();
        retired = eldest.next();
        eldest.remove();
      }
    }
    if (retired != null) {
      retired.retireAsync();
    }
    return made;
  }

  @Override
  public void close() {
    final List<SirixVectorizedExecutor> open;
    synchronized (executors) {
      closed = true;
      open = new ArrayList<>(executors.values());
      executors.clear();
    }
    open.forEach(SirixVectorizedExecutor::close);
  }

  // ---------------- the index ----------------

  /**
   * An index only makes a query cheaper, so a fault in reading it leaves the query to the document.
   */
  private static @Nullable Answer answerOrNull(final SirixVectorizedExecutor executor, final QueryContext context,
      final XmlDBNode document, final Route route, final int at) {
    try {
      return answer(executor, context, document, route, at);
    } catch (final RuntimeException fault) {
      FAILED.increment();
      LOGGER.warn("A projection index could not be read; the query reads the document", fault);
      return null;
    }
  }

  private static @Nullable Answer answer(final SirixVectorizedExecutor executor, final QueryContext context,
      final XmlDBNode document, final Route route, final int at) {
    final ResourceSession<?, ?> session = executor.resource();
    for (final IndexDef definition : ProjectionIndexCatalog.xmlDefinitions(session,
        SirixVectorizedExecutor.projectionRegistryKey(session), executor.revision(), route.records())) {
      final String[] source = ProjectionIndexCatalog.xmlSource(definition);
      final String[] columns = route.fields().stream().map(Field::column).toArray(String[]::new);
      final byte[] kinds = kinds(executor, source, route.fields(), columns);
      if (kinds == null) {
        continue;
      }
      final Answer answer = switch (route) {
        case Aggregate aggregate -> aggregate(executor, source, aggregate, kinds, at);
        case Groups groups -> groups(executor, context, source, groups, at);
        case Rows rows -> {
          final Sequence read = executor.xmlRows(source, rows.predicate(), columns, XmlProjectionReader::text);
          yield read == null
              ? null
              : new Answer(at, read);
        }
        case Records records -> records(executor, source, document, records, at);
      };
      if (answer != null) {
        return answer;
      }
    }
    return null;
  }

  /** The kinds of the columns, or {@code null} when one of them cannot give what its uses ask for. */
  private static byte @Nullable [] kinds(final SirixVectorizedExecutor executor, final String[] source,
      final List<Field> fields, final String[] columns) {
    final byte[] kinds = new byte[columns.length];
    if (columns.length == 0) {
      return kinds;
    }
    final ProjectionIndexRegistry.Handle projection = executor.projection(source, columns);
    if (projection == null) {
      return null;
    }
    for (int field = 0; field < columns.length; field++) {
      final int column = projection.columnOf(columns[field]);
      if (column < 0 || !executor.holdsEveryValue(projection, column)) {
        return null;
      }
      kinds[field] = projection.columnKindOf(column);
      if (!gives(executor, projection, column, kinds[field], fields.get(field).use())) {
        return null;
      }
    }
    return kinds;
  }

  private static boolean gives(final SirixVectorizedExecutor executor, final ProjectionIndexRegistry.Handle projection,
      final int column, final byte kind, final int use) {
    final boolean whole = kind == ProjectionIndexRowGroupPage.COLUMN_KIND_NUMERIC_LONG;
    final boolean number = whole || kind == ProjectionIndexRowGroupPage.COLUMN_KIND_NUMERIC_DOUBLE;
    final boolean string = kind == ProjectionIndexRowGroupPage.COLUMN_KIND_STRING_DICT
        || kind == ProjectionIndexRowGroupPage.COLUMN_KIND_STRING_GLOBAL
        || kind == ProjectionIndexRowGroupPage.COLUMN_KIND_STRING_SEGMENT;
    if (!number && !string && kind != ProjectionIndexRowGroupPage.COLUMN_KIND_BOOLEAN) {
      return false;
    }
    if ((use & XmlProjectionPlan.COMPARED_TEXT) != 0 && !string
        || (use & XmlProjectionPlan.COMPARED_NUMBER) != 0 && !number
        || (use & XmlProjectionPlan.WHOLE_NUMBER) != 0 && !whole) {
      return false;
    }
    return (use & XmlProjectionPlan.TEXT) == 0 || !number || executor.holdsPlainNumbers(projection, column);
  }

  /**
   * The cell as the document gives it. A number stands for a text only where its plain form is the
   * text.
   */
  private static Sequence text(final byte kind, final long number, final @Nullable String text) {
    return new Una(switch (kind) {
      case ProjectionIndexRowGroupPage.COLUMN_KIND_STRING_DICT -> Objects.requireNonNull(text, "text");
      case ProjectionIndexRowGroupPage.COLUMN_KIND_BOOLEAN -> number != 0
          ? "true"
          : "false";
      case ProjectionIndexRowGroupPage.COLUMN_KIND_NUMERIC_DOUBLE -> plain(ProjectionDoubleEncoding.decode(number));
      default -> Long.toString(number);
    });
  }

  private static String plain(final double number) {
    return new BigDecimal(Double.toString(number)).stripTrailingZeros().toPlainString();
  }

  // ---------------- the routes ----------------

  private static @Nullable Answer aggregate(final SirixVectorizedExecutor executor, final String[] source,
      final Aggregate aggregate, final byte[] kinds, final int at) {
    final String column = aggregate.column();
    final String function = aggregate.function();
    if (column == null) {
      final long count = executor.projectedCount(source, aggregate.predicate());
      return count < 0
          ? null
          : new Answer(at, new Int64(count));
    }
    final byte kind = kinds[fieldOf(aggregate, column)];
    if (kind == ProjectionIndexRowGroupPage.COLUMN_KIND_NUMERIC_DOUBLE) {
      final Sequence served = executor.projectedDoubles(source, aggregate.predicate(), column, function);
      return served == null
          ? null
          : new Answer(at, emptyAsDocument(served, function));
    }
    if (kind != ProjectionIndexRowGroupPage.COLUMN_KIND_NUMERIC_LONG) {
      return null;
    }
    final boolean adds = adds(function);
    final long[] stats = executor.projectedLongs(source, aggregate.predicate(), column, adds
        ? "all"
        : function);
    if (stats == null) {
      return null;
    }
    final long count = stats[0];
    if ("count".equals(function)) {
      return new Answer(at, new Int64(count));
    }
    if (count == 0) {
      return new Answer(at, nothing(function));
    }
    if (adds && !addsExactly(count, stats[2], stats[3])) {
      return null;
    }
    return new Answer(at, new Dbl(switch (function) {
      case "sum" -> stats[1];
      case "avg" -> (double) stats[1] / count;
      case "min" -> stats[2];
      default -> stats[3];
    }));
  }

  private static boolean adds(final String function) {
    return "sum".equals(function) || "avg".equals(function);
  }

  /** The document adds doubles one after the other. Every one of those sums is exact up to 2^53. */
  private static boolean addsExactly(final long count, final long least, final long greatest) {
    return count * Math.max(Math.abs((double) least), Math.abs((double) greatest)) <= LARGEST_EXACT_INTEGER;
  }

  private static int fieldOf(final Route route, final String column) {
    final List<Field> fields = route.fields();
    int at = 0;
    while (!fields.get(at).column().equals(column)) {
      at++;
    }
    return at;
  }

  /** The value of an aggregate over nothing: the integer 0 for a sum, and nothing for the others. */
  private static @Nullable Sequence nothing(final String function) {
    return "sum".equals(function)
        ? Int32.ZERO
        : null;
  }

  private static @Nullable Sequence emptyAsDocument(final Sequence served, final String function) {
    return served instanceof Dbl || "count".equals(function)
        ? served
        : nothing(function);
  }

  /** The groups, with each key as the text it has in the document and each sum as a double. */
  private static @Nullable Answer groups(final SirixVectorizedExecutor executor, final QueryContext context,
      final String[] source, final Groups groups, final int at) {
    final int keys = groups.keys().length;
    final int aggregates = groups.functions().length;
    // The values that an addition is made of show whether it is exact, and whether there are any.
    final List<String> functions = new ArrayList<>();
    final List<String> columns = new ArrayList<>();
    final List<String> names = new ArrayList<>();
    functions.add("count");
    columns.add(null);
    names.add("p0");
    final int[] first = new int[aggregates];
    for (int aggregate = 0; aggregate < aggregates; aggregate++) {
      final String function = groups.functions()[aggregate];
      if ("count".equals(function)) {
        continue; // of the rows, which is the first
      }
      first[aggregate] = functions.size();
      for (final String part : List.of(function, "min", "max")) {
        names.add("p" + functions.size());
        functions.add(part);
        columns.add(groups.columns()[aggregate]);
      }
    }
    final SirixVectorizedExecutor.ServedGroups served;
    try {
      served = executor.executeGroupByAggregate(context, source, groups.predicate(), groups.keys(), groups.keyNames(),
          functions.toArray(String[]::new), columns.toArray(String[]::new), names.toArray(String[]::new), null, null,
          null, -1L, null, null, null, null, null, null, null, null, null, null);
    } catch (final ArithmeticException tooLarge) {
      return null;
    }
    if (served == null) {
      return null;
    }
    final QNm[] rowNames = new QNm[keys + aggregates];
    for (int name = 0; name < rowNames.length; name++) {
      rowNames[name] = new QNm(name < keys
          ? groups.keyNames()[name]
          : groups.names()[name - keys]);
    }
    final List<Item> rows = new ArrayList<>();
    try (Iter each = served.groups().iterate()) {
      for (Item item = each.next(); item != null; item = each.next()) {
        final ArrayObject group = (ArrayObject) item;
        final Sequence[] values = new Sequence[rowNames.length];
        for (int key = 0; key < keys; key++) {
          values[key] = untyped(group.value(key));
        }
        final long size = ((Int64) group.value(keys)).longValue();
        for (int aggregate = 0; aggregate < aggregates; aggregate++) {
          final String function = groups.functions()[aggregate];
          final int part = keys + first[aggregate];
          if (first[aggregate] == 0) {
            values[keys + aggregate] = new Int64(size);
          } else if (!(group.value(part + 1) instanceof Int64 least)
              || !(group.value(part + 2) instanceof Int64 greatest)) {
            values[keys + aggregate] = nothing(function);
          } else if (adds(function) && !addsExactly(size, least.longValue(), greatest.longValue())
              || !(group.value(part) instanceof Numeric value)) {
            return null;
          } else {
            values[keys + aggregate] = new Dbl(value.doubleValue());
          }
        }
        rows.add(new ArrayObject(rowNames, values));
      }
    }
    return new Answer(at, new ItemSequence(rows.toArray(Item[]::new)));
  }

  /** A grouping key as text; the group of the records without the field has none. */
  private static @Nullable Sequence untyped(final @Nullable Sequence key) {
    return switch (key) {
      case null -> null;
      case Dbl number -> new Una(plain(number.doubleValue()));
      case Item item -> item.atomize() == null || "null".equals(item.atomize().type().toString())
          ? null
          : new Una(item.atomize().stringValue());
      default -> throw new IllegalStateException("A grouping key of more than one item");
    };
  }

  private static @Nullable Answer records(final SirixVectorizedExecutor executor, final String[] source,
      final XmlDBNode document, final Records records, final int at) {
    final PredicateNode predicate = records.predicate();
    final long[] keys = records.sortedBy() == null
        ? executor.predicateScanRecordKeys(source, predicate, records.limit())
        : executor.sortedScanRecordKeys(source, predicate, records.sortedBy(), records.descending(), records.limit());
    if (keys == null) {
      return null;
    }
    final XmlNodeReadOnlyTrx trx = document.getTrx();
    final Item[] nodes = new Item[keys.length];
    for (int key = 0; key < keys.length; key++) {
      if (!trx.moveTo(keys[key])) {
        throw new IllegalStateException("Record " + keys[key] + " of a projection is not in its revision");
      }
      nodes[key] = new XmlDBNode(trx, document.getCollection());
    }
    return new Answer(at, new ItemSequence(nodes));
  }
}
