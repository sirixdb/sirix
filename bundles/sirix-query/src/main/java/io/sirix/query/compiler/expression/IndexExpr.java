package io.sirix.query.compiler.expression;

import io.sirix.query.RevisionOrigin;
import io.sirix.utils.ChildCounts;
import io.sirix.utils.Utf8;

import io.sirix.query.function.jn.JNFun;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import it.unimi.dsi.fastutil.longs.LongArrays;
import it.unimi.dsi.fastutil.objects.ObjectArrays;
import it.unimi.dsi.fastutil.longs.LongLinkedOpenHashSet;
import it.unimi.dsi.fastutil.longs.Long2IntOpenHashMap;
import it.unimi.dsi.fastutil.longs.LongOpenHashSet;
import it.unimi.dsi.fastutil.ints.IntArrays;
import io.brackit.query.ErrorCode;
import io.brackit.query.QueryContext;
import io.brackit.query.QueryException;
import io.brackit.query.Tuple;
import io.brackit.query.atomic.Atomic;
import io.brackit.query.atomic.Bool;
import io.brackit.query.atomic.DateTime;
import io.brackit.query.atomic.IntNumeric;
import io.brackit.query.atomic.Numeric;
import io.brackit.query.jdm.Type;
import io.brackit.query.jdm.type.AtomicType;
import io.brackit.query.jdm.type.Cardinality;
import io.brackit.query.jdm.type.SequenceType;
import io.brackit.query.sequence.FunctionConversionSequence;
import io.sirix.query.function.DateTimeToInstant;
import io.sirix.access.trx.node.json.JsonIndexController;
import io.sirix.node.SirixDeweyID;
import java.util.Arrays;
import java.time.Instant;
import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.Expr;
import io.brackit.query.jdm.Item;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.sequence.ItemSequence;
import io.brackit.query.util.ExprUtil;
import io.brackit.query.util.path.Path;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.node.NodeKind;
import io.sirix.index.IndexDef;
import io.sirix.index.AtomicUtil;
import io.sirix.index.IndexType;
import io.sirix.index.SearchMode;
import io.sirix.index.cas.CASFilter;
import io.sirix.index.cas.CASFilterRange;
import io.sirix.index.name.NameFilter;
import io.sirix.index.path.json.JsonPCRCollector;
import io.sirix.index.redblacktree.keyvalue.NodeReferences;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.compiler.optimizer.walker.json.JsonSteps;
import io.sirix.access.trx.node.IndexController;
import io.sirix.index.path.PathFilter;
import io.sirix.settings.Fixed;
import io.sirix.query.json.JsonDBCollection;
import io.sirix.query.json.JsonItemFactory;
import io.sirix.query.json.ThreadSafeJsonReadOnlyTrx;
import io.sirix.query.json.JsonDBArray;
import io.sirix.query.json.JsonDBObject;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.jspecify.annotations.Nullable;

import static java.util.Objects.requireNonNull;

public final class IndexExpr implements Expr {

  private static final DateTimeToInstant DATE_TIME_TO_INSTANT = new DateTimeToInstant();
  private static final SequenceType INSTANT_REVISION_TYPE = new SequenceType(AtomicType.DATI, Cardinality.ZeroOrOne);
  private static final SequenceType INTEGER_REVISION_TYPE = new SequenceType(AtomicType.INT, Cardinality.ZeroOrOne);

  /** In place of a position: the node itself is the item. */
  static final int THE_NODE = Integer.MAX_VALUE;

  private final String databaseName;

  private final String resourceName;


  private final Map<String, Object> properties;

  /** The steps to the indexed nodes; null for a CAS row source, which has its own properties. */
  private final @Nullable JsonSteps steps;

  /** The revision or the point in time the query names, {@code -1} or nothing if it names none. */
  private final Expr revisionOperand;
  private final @Nullable Expr fallback;
  private final @Nullable NegativePositionPrefix negativePositionPrefix;

  private record NegativePositionPrefix(byte[][] fields, int[] positions) {
  }

  public IndexExpr(final Map<String, Object> properties, final Expr revisionOperand, final @Nullable Expr fallback) {
    this.revisionOperand = requireNonNull(revisionOperand);
    this.fallback = fallback;
    this.properties = requireNonNull(properties);
    databaseName = requiredProperty("databaseName", String.class);
    resourceName = requiredProperty("resourceName", String.class);
    steps = properties.containsKey("casSourcePath")
        ? null
        : requiredProperty("steps", JsonSteps.class);
    negativePositionPrefix = steps == null
        ? null
        : compileNegativePositionPrefix(steps);
  }

  private <T> T requiredProperty(final String name, final Class<T> type) {
    final Object value = properties.get(name);
    if (value == null) {
      throw new IllegalStateException("Missing required index property: " + name);
    }
    return type.cast(value);
  }

  @Override
  public @Nullable Sequence evaluate(QueryContext ctx, Tuple tuple) throws QueryException {
    final var jsonItemStore = ((SirixQueryContext) ctx).getJsonItemStore();

    final JsonDBCollection jsonCollection = jsonItemStore.lookup(databaseName);
    final var database = jsonCollection.getDatabase();

    final var resourceSession = database.beginResourceSession(resourceName);
    final int requestedRevision = requestedRevision((SirixQueryContext) ctx, tuple, resourceSession);
    final boolean requested = requestedRevision != -1;
    final int resolvedRevision = requested
        ? requestedRevision
        : implicitRevision((SirixQueryContext) ctx, resourceSession);
    if (steps == null) {
      return evaluateCASSource(ctx, tuple, jsonCollection, resourceSession, resolvedRevision, requested);
    }
    final JsonNodeReadOnlyTrx rtx =
        RevisionOrigin.of(resourceSession.beginNodeReadOnlyTrx(resolvedRevision), requested);
    final Item[] items;
    try {
      items = lookup(resourceSession.getRtxIndexController(resolvedRevision), rtx, steps, jsonCollection);
    } catch (final RuntimeException | Error failure) {
      rtx.close();
      throw failure;
    }
    if (items == null || items.length == 0) {
      // The items read with the cursor; without one, nobody needs it.
      rtx.close();
    }
    if (items == null) {
      return requireNonNull(fallback).evaluate(ctx, tuple);
    }
    // One item is its own sequence: an array gives its elements to an iteration, as in a scan.
    return switch (items.length) {
      case 0 -> null;
      case 1 -> items[0];
      default -> new ItemSequence(items);
    };
  }

  /** @return the items of the answer, or null if only the scan can give it */
  private Item @Nullable [] lookup(final IndexController<?, ?> controller, final JsonNodeReadOnlyTrx rtx,
      final JsonSteps steps, final JsonDBCollection collection) {
    final IndexDef expected = requiredProperty("indexDef", IndexDef.class);
    final IndexDef actual = controller.getIndexes().getIndexDef(expected.getID(), expected.getType());
    if (actual == null || !actual.hasSameDefinition(expected) || !supportsNumericQuery(actual)) {
      return null;
    }
    // Share omitted-count resolutions across every posting list, regardless of posting order.
    final Long2IntOpenHashMap arrayLengths = validateNegativeBounds(rtx);
    if (actual.getType() == IndexType.CAS) {
      final LongArrayList keys = filteredItems(controller, actual, rtx, steps, arrayLengths);
      return keys == null
          ? null
          : itemsOf(keys, false, THE_NODE, rtx, collection, arrayLengths);
    }
    final int last = steps.size() - 1;
    final boolean endsWithName = steps.isName(last);
    final int position = endsWithName
        ? THE_NODE
        : steps.position(last);
    // The elements of an array have no names: several of them have one parent. Elements are not the
    // first step, because a lookup has a step with a name behind or before them.
    final boolean areMembers = endsWithName || steps.isName(last - 1);
    final Item[] items = itemsOf(nodes(controller, actual, rtx, steps, arrayLengths), areMembers, position, rtx,
        collection, arrayLengths);
    if (items != null) {
      return items;
    }
    final LongArrayList keys = nodes(controller, actual, rtx, steps, arrayLengths);
    keepFirstMembers(keys, rtx);
    return itemsOf(keys, false, position, rtx, collection, arrayLengths);
  }

  /** The nodes to which the steps lead; the arrays themselves if the last step selects elements. */
  private static LongArrayList nodes(final IndexController<?, ?> controller, final IndexDef definition,
      final JsonNodeReadOnlyTrx rtx, final JsonSteps steps, final @Nullable Long2IntOpenHashMap arrayLengths) {
    return switch (definition.getType()) {
      case PATH -> pathNodes(controller, definition, rtx, steps, arrayLengths);
      case NAME -> namedNodes(controller, definition, rtx, steps, arrayLengths);
      default ->
        throw new QueryException(JNFun.ERR_INVALID_INDEX_TYPE, "Index type not known: " + definition.getType());
    };
  }

  /** Drops every member that has a namesake in front of it in its object. */
  private static void keepFirstMembers(final LongArrayList keys, final JsonNodeReadOnlyTrx rtx) {
    int kept = 0;
    for (int i = 0; i < keys.size(); i++) {
      final long key = keys.getLong(i);
      rtx.moveTo(key);
      if (!hasEarlierNamesake(rtx)) {
        keys.set(kept++, key);
      }
    }
    keys.size(kept);
  }

  /**
   * The nodes of the path class of the steps; the arrays themselves if the last step selects
   * elements.
   */
  private static LongArrayList pathNodes(final IndexController<?, ?> controller, final IndexDef definition,
      final JsonNodeReadOnlyTrx rtx, final JsonSteps steps, final @Nullable Long2IntOpenHashMap arrayLengths) {
    final var filter = new PathFilter(Set.of(steps.path()), new JsonPCRCollector(rtx));
    final LongArrayList keys = keysOf(controller.openPathIndex(rtx.getStorageEngineReader(), definition, filter));
    final int end = steps.isName(steps.size() - 1)
        ? steps.size()
        : steps.size() - 1;
    if (steps.hasPosition(end)) {
      int kept = 0;
      for (int i = 0; i < keys.size(); i++) {
        final long key = keys.getLong(i);
        rtx.moveTo(key);
        if (standsAtPositions(rtx, steps, end, arrayLengths)) {
          keys.set(kept++, key);
        }
      }
      keys.size(kept);
    }
    return keys;
  }

  /** The nodes with the last name of the steps that belong to their path class. */
  private static LongArrayList namedNodes(final IndexController<?, ?> controller, final IndexDef definition,
      final JsonNodeReadOnlyTrx rtx, final JsonSteps steps, final @Nullable Long2IntOpenHashMap arrayLengths) {
    final int end = steps.size();
    final LongArrayList keys = keysOf(controller.openNameIndex(rtx.getStorageEngineReader(), definition,
        new NameFilter(Set.of(steps.name(end - 1)), Set.of())));
    // The path class of an array that is a member is the one of its elements.
    final Path<QNm> path = steps.path();
    final LongOpenHashSet pathClasses = new LongOpenHashSet(
        new JsonPCRCollector(rtx).getPCRsForPaths(Set.of(path, steps.path().childArray())).getPCRs());
    final boolean hasPosition = steps.hasPosition(end);
    int kept = 0;
    for (int i = 0; i < keys.size(); i++) {
      final long key = keys.getLong(i);
      rtx.moveTo(key);
      if (pathClasses.contains(rtx.getPathNodeKey())
          && (!hasPosition || standsAtPositions(rtx, steps, end, arrayLengths))) {
        keys.set(kept++, key);
      }
    }
    keys.size(kept);
    return keys;
  }

  /** The items of a filter whose test an indexed value meets, or null if only the scan can decide. */
  private @Nullable LongArrayList filteredItems(final IndexController<?, ?> controller, final IndexDef definition,
      final JsonNodeReadOnlyTrx rtx, final JsonSteps steps, final @Nullable Long2IntOpenHashMap arrayLengths) {
    final int itemSteps = requiredProperty("itemSteps", Integer.class);
    final boolean onlyOneValue = requiredProperty("onlyOneValue", Boolean.class);
    final Atomic literal = requiredProperty("atomic", Atomic.class);
    final LongArrayList keys = keysOf(openCASIndex(controller, definition, rtx, steps, literal));
    if (!holdsEveryLowerValue(controller, definition, rtx, steps, literal, keys.size())) {
      return null;
    }
    // Only a field in the elements of an array can meet the test of an item more than once.
    final LongOpenHashSet seen = steps.selectsAllElements(itemSteps)
        ? new LongOpenHashSet()
        : null;
    final boolean hasPosition = steps.hasPosition(steps.size());
    int kept = 0;
    for (int i = 0; i < keys.size(); i++) {
      final long key = keys.getLong(i);
      rtx.moveTo(key);
      if (hasPosition) {
        // First, because a position rejects most of the postings.
        if (!standsAtPositions(rtx, steps, steps.size(), arrayLengths)) {
          continue;
        }
        rtx.moveTo(key);
      }
      if (!isOfTypeOf(literal, rtx.getKind())) {
        return null;
      }
      long itemKey = Fixed.NULL_NODE_KEY.getStandardProperty();
      for (int step = steps.size() - 1; step >= 0; step--) {
        if (step == itemSteps - 1) {
          itemKey = rtx.getNodeKey();
        }
        if (steps.isName(step)) {
          if (hasEarlierNamesake(rtx)) {
            return null;
          }
        } else if (onlyOneValue && step >= itemSteps && steps.position(step) == JsonSteps.ALL
            && (rtx.hasLeftSibling() || rtx.hasRightSibling())) {
          // A second element may have a value too, which is an error for this comparison.
          return null;
        }
        if (step > 0) {
          rtx.moveToParent();
        }
      }
      if (seen == null || seen.add(itemKey)) {
        keys.set(kept++, itemKey);
      }
    }
    keys.size(kept);
    // The values of a range come in their own order.
    LongArrays.quickSort(keys.elements(), 0, kept);
    return keys;
  }

  /**
   * Whether a value of {@code kind} has the type of the literal. An index of texts has the texts of
   * numbers and truth values too, which a scan refuses to compare; one of numbers is only used if it
   * has all values.
   */
  private static boolean isOfTypeOf(final Atomic literal, final NodeKind kind) {
    if (literal instanceof Numeric) {
      return true;
    }
    return kind == (literal instanceof Bool
        ? NodeKind.OBJECT_NAMED_BOOLEAN
        : NodeKind.OBJECT_NAMED_STRING);
  }

  /**
   * Whether no field can be lower than the bound without being in the index. JSON null is lower than
   * every other value and not in the index. An index of numbers knows whether it lacks a value; for
   * the others the number of nodes of the path class says it.
   */
  private boolean holdsEveryLowerValue(final IndexController<?, ?> controller, final IndexDef definition,
      final JsonNodeReadOnlyTrx rtx, final JsonSteps steps, final Atomic literal, final int found) {
    final SearchMode mode = requiredProperty("comparator", SearchMode.class);
    if (literal instanceof Numeric || (mode != SearchMode.LOWER && mode != SearchMode.LOWER_OR_EQUAL)) {
      return true;
    }
    final Set<Path<QNm>> paths = Set.of(steps.path());
    final var collector = new JsonPCRCollector(rtx);
    long missing = -found;
    try (final var summary = rtx.getResourceSession().openPathSummary(rtx.getRevisionNumber())) {
      for (final long pathClass : collector.getPCRsForPaths(paths).getPCRs()) {
        missing += summary.getPathNodeForPathNodeKey(pathClass).getReferences();
      }
    }
    if (missing == 0) {
      return true;
    }
    final Iterator<NodeReferences> others = controller.openCASIndex(rtx.getStorageEngineReader(), definition,
        new CASFilter(paths, literal, mode == SearchMode.LOWER
            ? SearchMode.GREATER_OR_EQUAL
            : SearchMode.GREATER, collector));
    while (others.hasNext()) {
      missing -= others.next().cardinality();
    }
    return missing == 0;
  }

  private Iterator<NodeReferences> openCASIndex(final IndexController<?, ?> controller, final IndexDef definition,
      final JsonNodeReadOnlyTrx rtx, final JsonSteps steps, final Atomic literal) {
    final SearchMode mode = requiredProperty("comparator", SearchMode.class);
    final Atomic upperBound = (Atomic) properties.get("upperBoundAtomic");
    final Set<Path<QNm>> paths = Set.of(steps.path());
    final var collector = new JsonPCRCollector(rtx);
    if (upperBound == null) {
      return controller.openCASIndex(rtx.getStorageEngineReader(), definition,
          new CASFilter(paths, literal, mode, collector));
    }
    final SearchMode upperMode = requiredProperty("upperBoundComparator", SearchMode.class);
    return controller.openCASIndex(rtx.getStorageEngineReader(), definition, new CASFilterRange(paths, literal,
        upperBound, mode == SearchMode.GREATER_OR_EQUAL, upperMode == SearchMode.LOWER_OR_EQUAL, collector));
  }

  /** @return the node keys of all posting lists, ascending, as they are in each list */
  static LongArrayList keysOf(final Iterator<NodeReferences> references) {
    if (!references.hasNext()) {
      return new LongArrayList(0);
    }
    final NodeReferences first = references.next();
    final LongArrayList keys = new LongArrayList((int) first.cardinality());
    first.forEachNodeKey(keys::add);
    if (!references.hasNext()) {
      return keys;
    }
    do {
      // The list grows by itself, by the half of it: to its exact size, it would be copied for each
      // entry.
      references.next().forEachNodeKey(keys::add);
    } while (references.hasNext());
    LongArrays.quickSort(keys.elements(), 0, keys.size());
    return keys;
  }

  /**
   * Whether the node of the cursor, to which the steps before {@code end} lead, stands at the
   * positions that they select. Leaves the cursor on one of its ancestors.
   */
  private static boolean standsAtPositions(final JsonNodeReadOnlyTrx rtx, final JsonSteps steps, final int end,
      final @Nullable Long2IntOpenHashMap arrayLengths) {
    final int first = steps.firstPosition(end);
    for (int step = end - 1; step >= first; step--) {
      final int position = steps.position(step);
      if (position != JsonSteps.ALL && !matchesArrayPosition(rtx, position, arrayLengths)) {
        return false;
      }
      if (step > first) {
        rtx.moveToParent();
      }
    }
    return true;
  }

  /** Whether a member before the one of the cursor has its name. Leaves the cursor on one of them. */
  private static boolean hasEarlierNamesake(final JsonNodeReadOnlyTrx rtx) {
    final int nameKey = rtx.getNameKey();
    while (rtx.hasLeftSibling() && rtx.moveToLeftSibling()) {
      if (rtx.getNameKey() == nameKey) {
        return true;
      }
    }
    return false;
  }

  /**
   * The items of an answer in document order (QRY-940): the nodes {@code keys}, which ascend, or
   * their elements at {@code position}.
   *
   * <p>
   * If the nodes are members, all of their name and path are among them, so an object that has the
   * name twice is the parent of two. It costs no memory to see this: once a node is read, its parent
   * takes its place in {@code keys}. Parents that ascend are not sorted: no two of them are equal.
   *
   * @param areMembers whether the nodes are members whose names may be repeated
   * @return the items, or null if two of the members have one parent
   */
  static Item @Nullable [] itemsOf(final LongArrayList keys, final boolean areMembers, final int position,
      final JsonNodeReadOnlyTrx rtx, final JsonDBCollection collection,
      final @Nullable Long2IntOpenHashMap arrayLengths) {
    final int size = keys.size();
    final ItemList items = new ItemList(rtx, collection, size);
    long previousParent = Fixed.NULL_NODE_KEY.getStandardProperty();
    boolean isAscending = true;
    for (int i = 0; i < size; i++) {
      rtx.moveTo(keys.getLong(i));
      if (areMembers) {
        final long parent = rtx.getParentKey();
        isAscending &= parent > previousParent;
        previousParent = parent;
        keys.set(i, parent);
      }
      if (position == THE_NODE) {
        items.add();
      } else if (position == JsonSteps.ALL) {
        if (rtx.moveToFirstChild()) {
          do {
            items.add();
          } while (rtx.moveToRightSibling());
        }
      } else {
        int index = position;
        if (index < -1) {
          index = (int) ((long) arrayLength(rtx, arrayLengths) + index);
          if (index < 0) {
            // A shorter array of a repeated name. The scan reads only the first one, which is long enough.
            continue;
          }
        }
        if (moveToArrayPosition(rtx, index)) {
          items.add();
        }
      }
    }
    return isAscending || !hasEqualKeys(keys)
        ? items.inOrder()
        : null;
  }

  /** Whether a key is there twice. Sorts the keys. */
  private static boolean hasEqualKeys(final LongArrayList keys) {
    final long[] sorted = keys.elements();
    final int size = keys.size();
    // This sort is fast where the keys ascend for the most part, as they do after some late inserts.
    Arrays.sort(sorted, 0, size);
    for (int i = 1; i < size; i++) {
      if (sorted[i - 1] == sorted[i]) {
        return true;
      }
    }
    return false;
  }

  /** The items of the nodes on which the cursor stands, one after the other. */
  private static final class ItemList {
    private final JsonNodeReadOnlyTrx rtx;
    private final JsonNodeReadOnlyTrx itemTrx;
    private final JsonDBCollection collection;
    /** Null if the order of the node keys is right: without DeweyIDs, and for a single node. */
    private final @Nullable ArrayList<SirixDeweyID> order;
    private Item[] items;
    private int size;

    ItemList(final JsonNodeReadOnlyTrx rtx, final JsonDBCollection collection, final int expectedSize) {
      this.rtx = rtx;
      this.collection = collection;
      itemTrx = new ThreadSafeJsonReadOnlyTrx(rtx);
      items = new Item[expectedSize];
      order = expectedSize > 1 && rtx.getResourceSession().getResourceConfig().areDeweyIDsStored
          ? new ArrayList<>(expectedSize)
          : null;
    }

    void add() {
      if (order != null) {
        order.add(rtx.getDeweyID());
      }
      items = ObjectArrays.grow(items, size + 1);
      items[size++] = JsonItemFactory.INSTANCE.getSequence(rtx, itemTrx, collection);
    }

    Item[] inOrder() {
      final Item[] answer = size == items.length
          ? items
          : Arrays.copyOf(items, size);
      return order == null || isAscending(order)
          ? answer
          : IndexExpr.inOrder(answer, order);
    }
  }

  private static boolean isAscending(final List<SirixDeweyID> order) {
    for (int i = 1; i < order.size(); i++) {
      if (order.get(i - 1).compareTo(order.get(i)) > 0) {
        return false;
      }
    }
    return true;
  }

  private static Item[] inOrder(final Item[] items, final List<SirixDeweyID> order) {
    final int[] ranks = new int[items.length];
    for (int i = 0; i < ranks.length; i++) {
      ranks[i] = i;
    }
    IntArrays.quickSort(ranks, (left, right) -> order.get(left).compareTo(order.get(right)));
    final Item[] ordered = new Item[items.length];
    for (int i = 0; i < ranks.length; i++) {
      ordered[i] = items[ranks[i]];
    }
    return ordered;
  }

  private boolean supportsNumericQuery(final IndexDef definition) {
    final Type type = definition.getContentType();
    if (definition.getType() != IndexType.CAS || !type.isNumeric()) {
      return true;
    }
    if (!definition.hasNumericValuesOnly()) {
      return false;
    }
    final Atomic lower = (Atomic) properties.get("atomic");
    final Atomic upper = (Atomic) properties.get("upperBoundAtomic");
    if ((lower instanceof Numeric number && number.doubleValue() == 0.0d)
        || (upper instanceof Numeric upperNumber && upperNumber.doubleValue() == 0.0d)) {
      return false;
    }
    if (!type.instanceOf(Type.INR)) {
      return definition.hasCompleteNumericCoverage();
    }
    if (!AtomicUtil.isExactIntegerProbe(lower)) {
      return false;
    }
    if (properties.get("comparator") == SearchMode.EQUAL) {
      return true;
    }
    return definition.hasCompleteNumericCoverage() && (upper == null || AtomicUtil.isExactIntegerProbe(upper));
  }

  /** The revision the query asked for, or {@code -1} if it named none. */
  private int requestedRevision(final SirixQueryContext context, final Tuple tuple, final JsonResourceSession session) {
    final boolean byInstant = Boolean.TRUE.equals(properties.get("revisionByInstant"));
    final Item value = (Item) FunctionConversionSequence.asTypedSequence(byInstant
        ? INSTANT_REVISION_TYPE
        : INTEGER_REVISION_TYPE, revisionOperand.evaluate(context, tuple), true);
    if (byInstant) {
      final Instant instant = DATE_TIME_TO_INSTANT.convert((DateTime) value);
      return context.resolveRevision(session, instant);
    }
    return value == null
        ? -1
        : ((IntNumeric) value).intValue();
  }

  /** QRY-801: a selection that names no revision reads the store's implicit revision. */
  private int implicitRevision(final SirixQueryContext context, final JsonResourceSession session) {
    final int revision = context.getJsonItemStore().implicitRevisions().revision(session);
    RevisionOrigin.read(context, session, revision);
    return revision;
  }

  @SuppressWarnings("unchecked")
  private @Nullable Sequence evaluateCASSource(final QueryContext context, final Tuple tuple,
      final JsonDBCollection collection, final JsonResourceSession session, final int revisionNumber,
      final boolean requested) {
    final Path<QNm> path = (Path<QNm>) requiredProperty("casSourcePath", Path.class);
    final Type type = requiredProperty("casSourceType", Type.class);
    final var controller = session.getRtxIndexController(revisionNumber);
    final var definition = controller.getIndexes().findCASIndex(path, type);
    if (definition.isEmpty() || !definition.get().hasNumericValuesOnly()) {
      return requireNonNull(fallback).evaluate(context, tuple);
    }
    final JsonNodeReadOnlyTrx rtx = RevisionOrigin.of(session.beginNodeReadOnlyTrx(revisionNumber), requested);
    boolean retained = false;
    try {
      final long arrayKey = resolveSourceArray(rtx, collection);
      if (arrayKey < 0) {
        rtx.close();
        return requireNonNull(fallback).evaluate(context, tuple);
      }
      final boolean deweyIDs = session.getResourceConfig().areDeweyIDsStored;
      final Atomic value = requiredProperty("atomic", Atomic.class);
      final CASFilter filter = new CASFilter(Set.of(path), value, SearchMode.EQUAL, new JsonPCRCollector(rtx));
      final Iterator<NodeReferences> references =
          controller.openCASIndex(rtx.getStorageEngineReader(), definition.get(), filter);
      final LongLinkedOpenHashSet keys = new LongLinkedOpenHashSet();
      int inspected = 0;
      int rejected = 0;
      while (references.hasNext()) {
        final var postings = references.next().nodeKeyIterator();
        while (postings.hasNext()) {
          rtx.moveTo(postings.next());
          if (!rtx.getKind().isFusedObjectNamed()) {
            rtx.moveToParent();
          }
          rtx.moveToParent();
          final boolean selectedArray = rtx.getParentKey() == arrayKey;
          if (selectedArray) {
            keys.add(rtx.getNodeKey());
          } else {
            rejected++;
          }
          inspected++;
          if (rejected == 2 || (inspected == 2 && !deweyIDs
              && !hasOrderedArrayEvidence(rtx, (JsonIndexController) controller, arrayKey))) {
            rtx.close();
            return requireNonNull(fallback).evaluate(context, tuple);
          }
        }
      }
      if (keys.isEmpty()) {
        return null;
      }
      final Item[] items = materializeCASSourceItems(keys, rtx, collection, deweyIDs);
      retained = true;
      return new ItemSequence(items);
    } finally {
      if (!retained && !rtx.isClosed()) {
        rtx.close();
      }
    }
  }

  private static Item[] materializeCASSourceItems(final LongLinkedOpenHashSet keys, final JsonNodeReadOnlyTrx rtx,
      final JsonDBCollection collection, final boolean deweyIDs) {
    final long[] ordered = keys.toLongArray();
    Arrays.sort(ordered);
    if (ordered.length > 1 && deweyIDs) {
      final SirixDeweyID[] ids = new SirixDeweyID[ordered.length];
      final int[] positions = new int[ordered.length];
      for (int i = 0; i < ordered.length; i++) {
        rtx.moveTo(ordered[i]);
        ids[i] = rtx.getDeweyID();
        positions[i] = i;
      }
      IntArrays.quickSort(positions, (left, right) -> ids[left].compareTo(ids[right]));
      final long[] unsorted = ordered.clone();
      for (int i = 0; i < ordered.length; i++) {
        ordered[i] = unsorted[positions[i]];
      }
    }
    final Item[] items = new Item[ordered.length];
    final JsonItemFactory factory = JsonItemFactory.INSTANCE;
    final JsonNodeReadOnlyTrx itemTrx = new ThreadSafeJsonReadOnlyTrx(rtx);
    for (int i = 0; i < ordered.length; i++) {
      rtx.moveTo(ordered[i]);
      items[i] = factory.getSequence(itemTrx, collection);
    }
    return items;
  }

  private long resolveSourceArray(final JsonNodeReadOnlyTrx rtx, final JsonDBCollection collection) {
    rtx.moveToDocumentRoot();
    if (!rtx.moveToFirstChild()) {
      return -1;
    }
    final QNm[] fields = requiredProperty("casSourceFields", QNm[].class);
    if (fields.length == 0) {
      return rtx.isArray()
          ? rtx.getNodeKey()
          : -1;
    }
    Sequence item = JsonItemFactory.INSTANCE.getSequence(rtx, collection);
    for (final QNm field : fields) {
      if (!(item instanceof JsonDBObject object)) {
        return -1;
      }
      item = object.get(field);
    }
    return item instanceof JsonDBArray array
        ? array.getNodeKey()
        : -1;
  }

  private static boolean hasOrderedArrayEvidence(final JsonNodeReadOnlyTrx rtx, final JsonIndexController controller,
      final long arrayKey) {
    rtx.moveTo(arrayKey);
    for (final IndexDef definition : controller.getIndexes().getIndexDefs()) {
      if (definition.isValidTimeIndex() && controller.isExactValidTimeArray(rtx.getStorageEngineReader(), definition,
          arrayKey, (int) ChildCounts.get(rtx))) {
        return true;
      }
    }
    return false;
  }

  private static boolean moveToArrayPosition(final JsonNodeReadOnlyTrx rtx, final int index) {
    if (index == -1) {
      return rtx.moveToLastChild();
    }
    boolean found = rtx.moveToFirstChild();
    for (int k = 0; k < index && found; k++) {
      found = rtx.moveToRightSibling();
    }
    return found;
  }

  /**
   * The number of elements of the array of the cursor; {@code lengths} is null if the array stores
   * it.
   */
  private static int arrayLength(final JsonNodeReadOnlyTrx rtx, final @Nullable Long2IntOpenHashMap lengths) {
    if (lengths == null) {
      return (int) rtx.getChildCount();
    }
    final long key = rtx.getNodeKey();
    int length = lengths.get(key);
    if (length < 0) {
      length = (int) ChildCounts.get(rtx);
      lengths.put(key, length);
    }
    return length;
  }

  /**
   * Whether the element of the cursor has the position. Leaves the cursor on an element of its array.
   */
  private static boolean matchesArrayPosition(final JsonNodeReadOnlyTrx rtx, int index,
      final @Nullable Long2IntOpenHashMap arrayLengths) {
    boolean fromEnd = index < 0;
    if (index < -1) {
      final long elementKey = rtx.getNodeKey();
      rtx.moveToParent();
      final long normalizedIndex = (long) arrayLength(rtx, arrayLengths) + index;
      rtx.moveTo(elementKey);
      if (normalizedIndex < 0) {
        return false;
      }
      if (normalizedIndex < -(long) index - 1) {
        index = (int) normalizedIndex;
        fromEnd = false;
      }
    }
    boolean hasMoved = true;
    if (fromEnd) {
      for (int k = -1; k > index && hasMoved; k--) {
        hasMoved = rtx.moveToRightSibling();
      }
    } else {
      for (int k = 0; k < index && hasMoved; k++) {
        hasMoved = rtx.moveToLeftSibling();
      }
    }
    return hasMoved && (fromEnd
        ? !rtx.hasRightSibling()
        : !rtx.hasLeftSibling());
  }

  private static void requireValidNegativeIndex(final long index) {
    if (index < 0) {
      throw new QueryException(ErrorCode.ERR_INVALID_ARGUMENT_TYPE, "Illegal negative index: " + index);
    }
  }

  /** The steps up to the last position that is counted from the end. */
  private static @Nullable NegativePositionPrefix compileNegativePositionPrefix(final JsonSteps steps) {
    int size = steps.size();
    while (size > 0 && (steps.position(size - 1) >= 0 || steps.position(size - 1) == JsonSteps.ALL)) {
      size--;
    }
    if (size == 0) {
      return null;
    }
    final byte[][] fields = new byte[size][];
    final int[] positions = new int[size];
    for (int step = 0; step < size; step++) {
      if (steps.isName(step)) {
        fields[step] = Utf8.encodeAny(steps.name(step).stringValue());
      } else {
        positions[step] = steps.position(step);
      }
    }
    return new NegativePositionPrefix(fields, positions);
  }

  private @Nullable Long2IntOpenHashMap validateNegativeBounds(final JsonNodeReadOnlyTrx rtx) {
    if (negativePositionPrefix == null) {
      return null;
    }
    final Long2IntOpenHashMap lengths;
    if (rtx.getResourceSession().getResourceConfig().storeChildCount()) {
      lengths = null;
    } else {
      lengths = new Long2IntOpenHashMap();
      lengths.defaultReturnValue(-1);
    }
    // Selected empty arrays have no leaf postings; validate their bounds before reading the index.
    final long originalKey = rtx.getNodeKey();
    rtx.moveToDocumentRoot();
    if (rtx.moveToFirstChild()) {
      validateNegativeBounds(rtx, negativePositionPrefix.fields(), negativePositionPrefix.positions(), 0, lengths);
    }
    rtx.moveTo(originalKey);
    return lengths;
  }

  private static void validateNegativeBounds(final JsonNodeReadOnlyTrx rtx, final byte[][] fields,
      final int[] positions, final int step, final @Nullable Long2IntOpenHashMap lengths) {
    if (step == positions.length) {
      return;
    }
    final byte[] field = fields[step];
    if (field != null) {
      if (rtx.isObject() && rtx.moveToFirstChild()) {
        do {
          if (rtx.isObjectKey() && Arrays.equals(rtx.getNameBytes(), field)) {
            validateNegativeBounds(rtx, fields, positions, step + 1, lengths);
            return;
          }
        } while (rtx.moveToRightSibling());
      }
      return;
    }
    if (!rtx.isArray()) {
      return;
    }
    final int position = positions[step];
    if (position == Integer.MIN_VALUE) {
      if (rtx.moveToFirstChild()) {
        do {
          final long elementKey = rtx.getNodeKey();
          validateNegativeBounds(rtx, fields, positions, step + 1, lengths);
          rtx.moveTo(elementKey);
        } while (rtx.moveToRightSibling());
      }
    } else {
      validateSelectedArrayBounds(rtx, fields, positions, step, lengths);
    }
  }

  private static void validateSelectedArrayBounds(final JsonNodeReadOnlyTrx rtx, final byte[][] fields,
      final int[] positions, final int step, final @Nullable Long2IntOpenHashMap lengths) {
    final int position = positions[step];
    if (position == -1) {
      if (!rtx.moveToLastChild()) {
        requireValidNegativeIndex(-1);
      }
      validateNegativeBounds(rtx, fields, positions, step + 1, lengths);
    } else {
      final long index = position < 0
          ? (long) arrayLength(rtx, lengths) + position
          : position;
      requireValidNegativeIndex(index);
      if (position < 0 && step + 1 == positions.length) {
        return;
      }
      final boolean fromEnd = position < 0 && -(long) position - 1 < index;
      final long distance = fromEnd
          ? -(long) position - 1
          : index;
      boolean found = fromEnd
          ? rtx.moveToLastChild()
          : rtx.moveToFirstChild();
      for (long i = 0; i < distance && found; i++) {
        found = fromEnd
            ? rtx.moveToLeftSibling()
            : rtx.moveToRightSibling();
      }
      if (found) {
        validateNegativeBounds(rtx, fields, positions, step + 1, lengths);
      }
    }
  }

  @Override
  public Item evaluateToItem(QueryContext ctx, Tuple tuple) throws QueryException {
    return ExprUtil.asItem(evaluate(ctx, tuple));
  }

  @Override
  public boolean isUpdating() {
    return false;
  }

  @Override
  public boolean isVacuous() {
    return false;
  }
}
