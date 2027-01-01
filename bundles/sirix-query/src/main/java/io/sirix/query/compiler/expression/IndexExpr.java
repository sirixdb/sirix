package io.sirix.query.compiler.expression;

import io.sirix.query.RevisionOrigin;
import io.sirix.utils.ChildCounts;

import io.sirix.query.compiler.optimizer.walker.json.Paths;
import io.sirix.query.function.jn.JNFun;
import it.unimi.dsi.fastutil.longs.LongLinkedOpenHashSet;
import it.unimi.dsi.fastutil.longs.Long2IntOpenHashMap;
import java.nio.charset.StandardCharsets;
import it.unimi.dsi.fastutil.longs.LongOpenHashSet;
import it.unimi.dsi.fastutil.ints.IntArrays;
import io.brackit.query.ErrorCode;
import io.brackit.query.QueryContext;
import io.brackit.query.QueryException;
import io.brackit.query.Tuple;
import io.brackit.query.atomic.Atomic;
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
import io.brackit.query.compiler.AST;
import io.brackit.query.compiler.XQ;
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
import io.sirix.query.compiler.optimizer.walker.json.QueryPathSegment;
import io.sirix.query.json.JsonDBCollection;
import io.sirix.query.json.JsonItemFactory;
import io.sirix.query.json.ThreadSafeJsonReadOnlyTrx;
import io.sirix.query.json.JsonDBArray;
import io.sirix.query.json.JsonDBObject;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.jspecify.annotations.Nullable;

import static java.util.Objects.requireNonNull;
import static java.util.stream.Collectors.toSet;

public final class IndexExpr implements Expr {

  private static final DateTimeToInstant DATE_TIME_TO_INSTANT = new DateTimeToInstant();
  private static final SequenceType INSTANT_REVISION_TYPE = new SequenceType(AtomicType.DATI, Cardinality.ZeroOrOne);
  private static final SequenceType INTEGER_REVISION_TYPE = new SequenceType(AtomicType.INT, Cardinality.ZeroOrOne);

  private final String databaseName;

  private final String resourceName;

  private final int revision;

  private final Map<IndexDef, List<Path<QNm>>> indexDefsToPaths;

  private final Map<String, Object> properties;

  private final @Nullable Expr revisionOperand;
  private final @Nullable Expr fallback;
  private final @Nullable NegativePositionPrefix negativePositionPrefix;

  private record NegativePositionPrefix(byte[][] fields, int[] positions) {
  }

  public IndexExpr(final Map<String, Object> properties) {
    this(properties, null, null);
  }

  public IndexExpr(final Map<String, Object> properties, final @Nullable Expr revisionOperand,
      final @Nullable Expr fallback) {
    this.revisionOperand = revisionOperand;
    this.fallback = fallback;
    this.properties = requireNonNull(properties);
    databaseName = requiredProperty("databaseName", String.class);
    resourceName = requiredProperty("resourceName", String.class);
    revision = requiredProperty("revision", Integer.class);
    // noinspection unchecked
    indexDefsToPaths = properties.containsKey("casSourcePath")
        ? Map.of()
        : (Map<IndexDef, List<Path<QNm>>>) requiredProperty("indexDefs", Map.class);
    negativePositionPrefix = properties.containsKey("casSourcePath")
        ? null
        : compileNegativePositionPrefix(
            (Deque<QueryPathSegment>) requiredProperty("pathSegmentNamesToArrayIndexes", Deque.class));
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
    if (properties.containsKey("casSourcePath")) {
      return evaluateCASSource(ctx, tuple, jsonCollection, resourceSession, resolvedRevision, requested);
    }
    final JsonNodeReadOnlyTrx rtx;
    try {
      rtx = RevisionOrigin.of(resourceSession.beginNodeReadOnlyTrx(resolvedRevision), requested);
    } catch (final Exception e) {
      throw e;
    }
    try {
      final var indexController = resourceSession.getRtxIndexController(resolvedRevision);
      for (final IndexDef expected : indexDefsToPaths.keySet()) {
        final IndexDef actual = indexController.getIndexes().getIndexDef(expected.getID(), expected.getType());
        if (actual == null || !actual.hasSameDefinition(expected) || !supportsNumericQuery(actual)) {
          rtx.close();
          return requireNonNull(fallback).evaluate(ctx, tuple);
        }
      }
      var nodeKeys = new ArrayList<Long>();

      final var indexType = requiredProperty("indexType", IndexType.class);
      final var indexTypeToNodeKeys = new HashMap<IndexDef, List<Long>>();
      @SuppressWarnings("unchecked")
      final var pathSegmentNamesToArrayIndexes =
          (Deque<QueryPathSegment>) requiredProperty("pathSegmentNamesToArrayIndexes", Deque.class);

      // Share omitted-count resolutions across every posting list, regardless of posting order.
      final Long2IntOpenHashMap arrayLengths = validateNegativeBounds(rtx);

      for (final Map.Entry<IndexDef, List<Path<QNm>>> entrySet : indexDefsToPaths.entrySet()) {
        final var pathStrings = entrySet.getValue().stream().map(Path::toString).collect(toSet());

        switch (indexType) {
          case PATH -> {
            final Iterator<NodeReferences> nodeReferencesIterator = indexController.openPathIndex(
                rtx.getStorageEngineReader(), entrySet.getKey(), indexController.createPathFilter(pathStrings, rtx));

            checkIfIndexNodeIsApplicable(resourceSession, rtx, pathSegmentNamesToArrayIndexes, nodeReferencesIterator,
                nodeKeys, false, arrayLengths);
          }
          case CAS -> {
            final var atomic = requiredProperty("atomic", Atomic.class);
            final var comparisonType = requiredProperty("comparator", String.class);
            final Atomic atomicUpperBound = (Atomic) properties.get("upperBoundAtomic");
            final String comparisonUpperBound = (String) properties.get("upperBoundComparator");
            final SearchMode searchMode = getSearchMode(comparisonType);

            if (atomicUpperBound != null && comparisonUpperBound != null) {
              final SearchMode searchModeUpperBound = getSearchMode(comparisonUpperBound);

              if ((searchMode != SearchMode.GREATER && searchMode != SearchMode.GREATER_OR_EQUAL)
                  || (searchModeUpperBound != SearchMode.LOWER && searchModeUpperBound != SearchMode.LOWER_OR_EQUAL)) {
                throw new QueryException(JNFun.ERR_INVALID_ARGUMENT, new QNm("Search mode not supported."));
              }

              final var casFilter = new CASFilterRange(new HashSet<>(entrySet.getValue()), atomic, atomicUpperBound,
                  searchMode == SearchMode.GREATER_OR_EQUAL, searchModeUpperBound == SearchMode.LOWER_OR_EQUAL,
                  new JsonPCRCollector(rtx));

              final Iterator<NodeReferences> nodeReferencesIterator =
                  indexController.openCASIndex(rtx.getStorageEngineReader(), entrySet.getKey(), casFilter);

              checkIfIndexNodeIsApplicable(resourceSession, rtx, pathSegmentNamesToArrayIndexes, nodeReferencesIterator,
                  nodeKeys, false, arrayLengths);

            } else {

              final var casFilter =
                  new CASFilter(new HashSet<>(entrySet.getValue()), atomic, searchMode, new JsonPCRCollector(rtx));

              final Iterator<NodeReferences> nodeReferencesIterator =
                  indexController.openCASIndex(rtx.getStorageEngineReader(), entrySet.getKey(), casFilter);

              checkIfIndexNodeIsApplicable(resourceSession, rtx, pathSegmentNamesToArrayIndexes, nodeReferencesIterator,
                  nodeKeys, false, arrayLengths);

            }
            indexTypeToNodeKeys.put(entrySet.getKey(), nodeKeys);
            nodeKeys = new ArrayList<>();
          }
          case NAME -> {
            final Iterator<NodeReferences> nodeReferencesIterator =
                indexController.openNameIndex(rtx.getStorageEngineReader(), entrySet.getKey(),
                    new NameFilter(Set.of(entrySet.getValue().get(entrySet.getValue().size() - 1).tail()), Set.of()));

            checkIfIndexNodeIsApplicable(resourceSession, rtx, pathSegmentNamesToArrayIndexes, nodeReferencesIterator,
                nodeKeys, true, arrayLengths);

          }
          default -> throw new IllegalStateException("Index type " + indexType + " not known");
        }
      }

      final var sequence = new ArrayList<Item>();
      final var jsonItemFactory = JsonItemFactory.INSTANCE;
      final JsonNodeReadOnlyTrx itemTrx = new ThreadSafeJsonReadOnlyTrx(rtx);

      switch (indexType) {
        case PATH, NAME -> nodeKeys.forEach(nodeKey -> {
          rtx.moveTo(nodeKey);
          final Deque<Integer> arrayIndexes = pathSegmentNamesToArrayIndexes.getLast().arrayIndexes();
          // iter#32 P2: fused OBJECT_NAMED_OBJECT (52) / OBJECT_NAMED_ARRAY (53) carry the
          // OBJECT_KEY+nested-value pair on a single record. The legacy two-level pattern
          // descended via moveToFirstChild to land on the OBJECT/ARRAY value; under fusion
          // the indexed node IS already that value. Same applies for the primitive-fused
          // OBJECT_NAMED_BOOLEAN/NUMBER/STRING/NULL (48-51) — JsonItemFactory dispatches on
          // the fused kind and synthesises the typed atomic. Skip moveToFirstChild so we
          // hand the cursor to the factory in its proper position.
          final boolean isFusedRecord = rtx.getKind().isFusedAnyNamed();
          if (arrayIndexes.isEmpty()) {
            if (!isFusedRecord) {
              rtx.moveToFirstChild();
            }
            sequence.add(jsonItemFactory.getSequence(itemTrx, jsonCollection));
          } else if (arrayIndexes.getFirst() == Integer.MIN_VALUE) {
            if (rtx.moveToFirstChild()) {
              do {
                sequence.add(jsonItemFactory.getSequence(itemTrx, jsonCollection));
              } while (rtx.moveToRightSibling());
            }
          } else {
            int index = arrayIndexes.getFirst();
            if (index < -1) {
              index = (int) ((long) arrayLength(rtx, arrayLengths) + index);
              requireValidNegativeIndex(index);
            }
            if (moveToArrayPosition(rtx, index)) {
              sequence.add(jsonItemFactory.getSequence(itemTrx, jsonCollection));
            }
          }
        });
        case CAS -> {
          final LongOpenHashSet publishedKeys = new LongOpenHashSet();
          for (final IndexDef indexDef : indexDefsToPaths.keySet()) {
            final var predicateLeafNode = (AST) properties.get("predicateLeafNode");
            @SuppressWarnings("unchecked")
            final var indexDefToPredicateLevel = (Map<IndexDef, Integer>) requiredProperty("predicateLevel", Map.class);
            final var predicateLevel = requireNonNull(indexDefToPredicateLevel.get(indexDef));
            final var nodeKeysOfIndex = requireNonNull(indexTypeToNodeKeys.get(indexDef));
            for (final long nodeKey : nodeKeysOfIndex) {
              // TODO: We can skip this traversal once we store a DeweyID <=> nodeKey mapping.
              // Then we can simply clip the DeweyID with the given path level and get the corresponding nodeKey.
              rtx.moveTo(nodeKey);
              if (!hasFirstFieldIdentity(rtx)) {
                rtx.close();
                return requireNonNull(fallback).evaluate(ctx, tuple);
              }
              // iter#32 fusion: the legacy CAS index emitted entries on the primitive VALUE node
              // (STRING_VALUE etc.) whose parent was OBJECT_KEY. Under fusion the indexed entry
              // is on the fused OBJECT_NAMED_* record itself — which already plays the OBJECT_KEY
              // role. The first moveToParent below is the legacy "VALUE → OBJECT_KEY" step; for
              // a fused record it would skip one level too high, so emit a synthetic stay-put.
              final boolean indexedOnFusedPrimitive = rtx.getKind().isFusedObjectNamed();
              if (!indexedOnFusedPrimitive) {
                rtx.moveToParent();
              }
              for (int i = 1; i < predicateLevel; i++) {
                rtx.moveToParent();

                // Bare OBJECT only — the fused OBJECT_NAMED_OBJECT already collapses the
                // OBJECT_KEY+OBJECT pair, so the extra hop is illegal under fusion.
                if (rtx.getKind() == NodeKind.OBJECT && i + 1 < predicateLevel) {
                  rtx.moveToParent();
                }
              }
              if (predicateLeafNode != null && predicateLeafNode.getParent().getType() != XQ.ArrayAccess) {
                // the legacy "skip OBJECT_KEY layer to its containing OBJECT"
                // hop becomes a no-op when the predicate target is itself a fused
                // OBJECT_NAMED_OBJECT — the named-OBJECT pair is already represented by the same
                // record. Skip the FINAL hop to avoid over-shooting into the parent OBJECT.
                if (rtx.getKind() != NodeKind.OBJECT_NAMED_OBJECT && rtx.getKind() != NodeKind.OBJECT_NAMED_ARRAY) {
                  rtx.moveToParent();
                }
              }
              if (publishedKeys.add(rtx.getNodeKey())) {
                sequence.add(jsonItemFactory.getSequence(itemTrx, jsonCollection));
              }
            }
          }
        }
        default -> throw new QueryException(JNFun.ERR_INVALID_INDEX_TYPE, "Index type not known: " + indexType);
      }

      if (sequence.isEmpty()) {
        rtx.close();
        return null;
      }

      return new ItemSequence(sequence.toArray(new Item[0]));
    } catch (final Exception e) {
      // Close resources with proper exception suppression to avoid masking the original error
      try {
        rtx.close();
      } catch (final Exception s) {
        e.addSuppressed(s);
      }
      throw e;
    }
  }

  private static boolean hasFirstFieldIdentity(final JsonNodeReadOnlyTrx rtx) {
    final long indexedKey = rtx.getNodeKey();
    do {
      final long ancestorKey = rtx.getNodeKey();
      if (rtx.isObjectKey()) {
        final int nameKey = rtx.getNameKey();
        while (rtx.moveToLeftSibling()) {
          if (rtx.isObjectKey() && rtx.getNameKey() == nameKey) {
            rtx.moveTo(indexedKey);
            return false;
          }
        }
        rtx.moveTo(ancestorKey);
      }
    } while (rtx.moveToParent());
    rtx.moveTo(indexedKey);
    return true;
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
    final String comparison = (String) properties.get("comparator");
    if ("ValueCompEQ".equals(comparison) || "GeneralCompEQ".equals(comparison)) {
      return true;
    }
    return definition.hasCompleteNumericCoverage() && (upper == null || AtomicUtil.isExactIntegerProbe(upper));
  }

  /** The revision the query asked for, or {@code -1} if it named none. */
  private int requestedRevision(final SirixQueryContext context, final Tuple tuple, final JsonResourceSession session) {
    if (revisionOperand == null) {
      return revision;
    }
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

  private SearchMode getSearchMode(String comparisonType) {
    return switch (comparisonType) {
      case "ValueCompGT", "GeneralCompGT" -> SearchMode.GREATER;
      case "ValueCompLT", "GeneralCompLT" -> SearchMode.LOWER;
      case "ValueCompEQ", "GeneralCompEQ" -> SearchMode.EQUAL;
      case "ValueCompGE", "GeneralCompGE" -> SearchMode.GREATER_OR_EQUAL;
      case "ValueCompLE", "GeneralCompLE" -> SearchMode.LOWER_OR_EQUAL;
      case null, default -> throw new IllegalStateException("Unexpected value: " + comparisonType);
    };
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

  private static int arrayLength(final JsonNodeReadOnlyTrx rtx, final Long2IntOpenHashMap lengths) {
    if (rtx.getResourceSession().getResourceConfig().storeChildCount()) {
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

  private static boolean matchesArrayPosition(final JsonNodeReadOnlyTrx rtx, int index, final boolean terminal,
      final Long2IntOpenHashMap arrayLengths) {
    if (terminal) {
      if (index < -1) {
        index = (int) ((long) arrayLength(rtx, arrayLengths) + index);
        if (index < 0) {
          return false;
        }
      }
      return moveToArrayPosition(rtx, index);
    }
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

  private static @Nullable NegativePositionPrefix compileNegativePositionPrefix(
      final Deque<QueryPathSegment> segments) {
    int size = 0;
    int prefixSize = 0;
    for (final QueryPathSegment segment : segments) {
      if (segment.pathSegmentName() != null) {
        size++;
      }
      final var indexes = segment.arrayIndexes().descendingIterator();
      while (indexes.hasNext()) {
        final int index = indexes.next();
        size++;
        if (index < 0 && index != Integer.MIN_VALUE) {
          prefixSize = size;
        }
      }
    }
    if (prefixSize == 0) {
      return null;
    }
    final byte[][] fields = new byte[prefixSize][];
    final int[] positions = new int[prefixSize];
    int step = 0;
    for (final QueryPathSegment segment : segments) {
      if (step == prefixSize) {
        break;
      }
      if (segment.pathSegmentName() != null) {
        fields[step++] = segment.pathSegmentName().getBytes(StandardCharsets.UTF_8);
      }
      final var indexes = segment.arrayIndexes().descendingIterator();
      while (step < prefixSize && indexes.hasNext()) {
        positions[step++] = indexes.next();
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
      final int[] positions, final int step, final Long2IntOpenHashMap lengths) {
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
      final int[] positions, final int step, final Long2IntOpenHashMap lengths) {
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

  private void checkIfIndexNodeIsApplicable(JsonResourceSession resourceSession, JsonNodeReadOnlyTrx rtx,
      Deque<QueryPathSegment> pathSegmentNamesToArrayIndexes, Iterator<NodeReferences> nodeReferencesIterator,
      List<Long> nodeKeys, boolean checkPathBecauseOfFieldNameChecks, Long2IntOpenHashMap arrayLengths) {
    final long numberOfArrayIndexes = getNumberOfArrayIndexes(pathSegmentNamesToArrayIndexes);
    try (final var pathSummary = resourceSession.openPathSummary(rtx.getRevisionNumber())) {
      nodeReferencesIterator.forEachRemaining(currentNodeReferences -> {
        final var currNodeKeys = new LongLinkedOpenHashSet((int) currentNodeReferences.cardinality());
        currentNodeReferences.forEachNodeKey(currNodeKeys::add);
        // if array numberOfArrayIndexes are given (only some might be specified we have to drop false
        // positive nodes
        if (numberOfArrayIndexes != 0 || checkPathBecauseOfFieldNameChecks) {
          final var nodeKeyIter = currentNodeReferences.nodeKeyIterator();
          while (nodeKeyIter.hasNext()) {
            final var nodeKey = nodeKeyIter.next();
            final var currentPathSegmentNamesToArrayIndexes = new ArrayDeque<QueryPathSegment>();
            pathSegmentNamesToArrayIndexes.forEach(pathSegmentNameToArrayIndex -> {
              final var currentIndexes = new ArrayDeque<>(pathSegmentNameToArrayIndex.arrayIndexes());
              currentPathSegmentNamesToArrayIndexes.addLast(
                  new QueryPathSegment(pathSegmentNameToArrayIndex.pathSegmentName(), currentIndexes));
            });

            rtx.moveTo(nodeKey);
            // Fused OBJECT_NAMED_* records play the OBJECT_KEY role — their pathNodeKey lives
            // on the fused node itself. Only move to parent for legacy unfused primitives,
            // where the indexed node is a VALUE whose parent is the OBJECT_KEY.
            if (!rtx.isObjectKey()
                && (rtx.isStringValue() || rtx.isNumberValue() || rtx.isBooleanValue() || rtx.isNullValue())) {
              rtx.moveToParent();
            }

            final var pathNodeKey = rtx.getPathNodeKey();
            pathSummary.moveTo(pathNodeKey);
            final var path = pathSummary.getPath();

            if (checkPathBecauseOfFieldNameChecks) {
              if (Paths.isPathNodeNotAQueryResult(pathSegmentNamesToArrayIndexes, pathSummary, pathNodeKey)) {
                currNodeKeys.remove(nodeKey);
                continue;
              }
            }

            assert path != null;
            final var steps = path.steps();

            // OBJECT_NAMED_ARRAY anchors its pathNodeKey at the
            // {@code __array__/ARRAY} layer (so child fields nest correctly), but its OWN
            // identity is the OBJECT_KEY-layer field (e.g. "tada"). The path summary path
            // therefore ends with a trailing {@code []}; the query segment's name ("tada")
            // matches the FIELD step before that trailing {@code []}. Skip the trailing
            // {@code []} when walking back so the segment pointers line up.
            int startIdx = steps.size() - 1;
            if (rtx.getKind() == NodeKind.OBJECT_NAMED_ARRAY && startIdx >= 1
                && steps.get(startIdx).getAxis() == Path.Axis.CHILD_ARRAY) {
              startIdx--;
            }
            outer: for (int i = startIdx; i >= 0; i--) {
              final var step = steps.get(i);

              final int currentIndex = i;

              if (step.getAxis() == Path.Axis.CHILD_ARRAY) {
                int j = i - 1;
                // nested child arrays
                while (j >= 0 && steps.get(j).getAxis() == Path.Axis.CHILD_ARRAY) {
                  j--;
                  i--;
                }

                final Deque<Integer> tempIndexes;

                final var lastSegment = currentPathSegmentNamesToArrayIndexes.peekLast();
                if (lastSegment == null) {
                  currNodeKeys.remove(nodeKey);
                  break outer;
                }
                tempIndexes = lastSegment.arrayIndexes();
                final Deque<Integer> indexes = tempIndexes == null
                    ? null
                    : new ArrayDeque<>(tempIndexes);

                if (indexes == null) {
                  // no array numberOfArrayIndexes given
                  while (j < currentIndex) {
                    j++;
                    rtx.moveToParent();
                  }
                } else {
                  // at least some array numberOfArrayIndexes are given for the specific object key node
                  int y = 0;
                  for (int m = 0, length = currentIndex - j - indexes.size(); m < length; m++) {
                    // for instance =>foo[[0]]=>bar in a path /foo/[]/[]/[]/bar meaning at least one index is not
                    // specified
                    y++;
                    rtx.moveToParent();
                  }
                  for (int l = currentIndex, length = j + y; l > length; l--) {
                    // remaining with array numberOfArrayIndexes specified
                    final int index = indexes.pop();

                    if (index == Integer.MIN_VALUE && l == steps.size() - 1) {
                      continue;
                    }
                    // Only the terminal step selects a child; outer steps check its containing arrays.
                    if (index != Integer.MIN_VALUE
                        && !matchesArrayPosition(rtx, index, l == steps.size() - 1, arrayLengths)) {
                      currNodeKeys.remove(nodeKey);
                      break outer;
                    }
                    rtx.moveToParent();
                  }
                }
              } else {
                currentPathSegmentNamesToArrayIndexes.removeLast();
              }

              // OBJECT_NAMED_ARRAY collapses the ARRAY+OBJECT_KEY
              // pair into one record. After a CHILD_ARRAY step's inner-loop landed
              // on the ARRAY-equivalent (the fused record itself), the outer
              // moveToParent here would skip over the OBJECT_KEY layer too — but under
              // fusion that layer is already part of the same record. Skip ONLY for
              // the CHILD_ARRAY follow-up, not for FIELD steps.
              final boolean fusedSkip =
                  step.getAxis() == Path.Axis.CHILD_ARRAY && rtx.getKind() == NodeKind.OBJECT_NAMED_ARRAY;
              if (!fusedSkip) {
                rtx.moveToParent();
              }

              // Legacy two-record OBJECT_KEY+OBJECT pair needs an extra moveToParent here
              // (OBJECT layer → OBJECT_KEY layer). Under fusion the single OBJECT_NAMED_OBJECT
              // record collapses both layers — the parent moveToParent already lands on the
              // GRANDPARENT object, so the extra hop would over-shoot. Restrict the extra hop
              // to bare OBJECT records only.
              if (rtx.getKind() == NodeKind.OBJECT && i - 1 > 0
                  && steps.get(i - 1).getAxis() == Path.Axis.CHILD_OBJECT_FIELD) {
                rtx.moveToParent();
              }
            }
          }
        }
        nodeKeys.addAll(currNodeKeys);
      });
    }
  }

  private long getNumberOfArrayIndexes(Deque<QueryPathSegment> pathSegmentNamesToArrayIndexes) {
    return pathSegmentNamesToArrayIndexes.stream()
                                         .map(QueryPathSegment::arrayIndexes)
                                         .filter(arrayIndexes -> !arrayIndexes.isEmpty())
                                         .count();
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
