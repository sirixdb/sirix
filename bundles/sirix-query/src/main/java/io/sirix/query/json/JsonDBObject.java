package io.sirix.query.json;

import io.sirix.utils.ChildCounts;
import io.sirix.access.trx.node.json.InternalJsonNodeTrx;
import io.sirix.access.trx.node.json.objectvalue.ArrayValue;
import io.sirix.access.trx.node.json.objectvalue.ObjectRecordValue;
import io.sirix.access.trx.node.json.objectvalue.ObjectValue;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.axis.AbstractTemporalAxis;
import io.sirix.axis.ChildAxis;
import io.sirix.axis.IncludeSelf;
import io.sirix.axis.temporal.PrefetchedAllTimeAxis;
import io.sirix.axis.temporal.FirstAxis;
import io.sirix.axis.temporal.PrefetchedFutureAxis;
import io.sirix.axis.temporal.LastAxis;
import io.sirix.axis.temporal.NextAxis;
import io.sirix.axis.temporal.PrefetchedPastAxis;
import io.sirix.axis.temporal.PreviousAxis;
import io.sirix.node.NodeKind;
import io.sirix.query.StructuredDBItem;
import io.sirix.settings.Fixed;
import io.sirix.query.stream.json.TemporalSirixJsonObjectStream;
import io.sirix.service.json.JsonNumber;
import org.jspecify.annotations.Nullable;
import io.brackit.query.ErrorCode;
import io.brackit.query.QueryException;
import io.brackit.query.atomic.Atomic;
import io.brackit.query.atomic.Bool;
import io.brackit.query.atomic.Int64;
import io.brackit.query.atomic.IntNumeric;
import io.brackit.query.atomic.Null;
import io.brackit.query.atomic.Numeric;
import io.brackit.query.atomic.QNm;
import io.brackit.query.atomic.Str;
import io.brackit.query.jdm.AbstractItem;
import io.brackit.query.jdm.Item;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jdm.Stream;
import io.brackit.query.jdm.json.Array;
import io.brackit.query.jdm.json.Object;
import io.brackit.query.jdm.type.ArrayType;
import io.brackit.query.jdm.type.ItemType;
import io.brackit.query.jdm.type.ObjectType;
import io.brackit.query.util.ExprUtil;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;

import static java.util.Objects.requireNonNull;

public final class JsonDBObject extends AbstractItem
    implements TemporalJsonDBItem<JsonDBObject>, Object, JsonDBItem, StructuredDBItem<JsonNodeReadOnlyTrx> {

  /**
   * Sirix transaction.
   */
  private final JsonNodeReadOnlyTrx rtx;

  /**
   * Sirix node key.
   */
  private final long nodeKey;

  /**
   * Collection this node is part of.
   */
  private final JsonDBCollection collection;

  /**
   * Where the last member asked for by position is, so that the next position is one move away. Like
   * {@link #fields} only kept for an item of a reader, and made when it is needed: most objects are
   * never asked by position. Immutable, so that a position and a key always belong together.
   */
  private @Nullable Member lastMember;

  private record Member(int index, long nodeKey) {
  }

  /**
   * Read-only field values memoized on first successful lookup. Writers bypass this map; see
   * {@link #firstChildKey}. Lazily allocated: a scan creates one {@link JsonDBObject} per record and
   * reads each field once, so eagerly building this map allocated it and threw it away for every
   * record.
   */
  private Map<QNm, Sequence> fields;

  /** {@link #firstChildKey} value meaning "re-read it from the cursor". */
  private static final long FIRST_CHILD_UNKNOWN = -2L;

  /**
   * A writer must re-read its children and fields; reuse the key slot rather than growing every
   * object.
   */
  private static final long MUTABLE_FIRST_CHILD = Long.MIN_VALUE;

  /**
   * This object's first-child key, captured at construction.
   *
   * <p>
   * The constructor runs with the cursor already ON this node, so reading the key there is free. A
   * field lookup can then jump straight to the first child instead of re-anchoring at the object and
   * asking the cursor for the same key again -- {@code moveToFirstChild()} is exactly
   * {@code moveTo(getFirstChildKey())}, so the pair cost two full singleton binds (page lookup, slot
   * lookup, kind decode, flyweight rebind) to reach a node key this object already knew.
   *
   * <p>
   * A scan does one field lookup per record, so that is one of roughly three moves per record
   * removed; {@code moveRtx} measured 73.8% inclusive of a warm filter scan.
   *
   * <p>
   * Captured ONLY for a read-only transaction, which sees a fixed revision, so the key cannot go
   * stale under it. A write transaction leaves this {@link #MUTABLE_FIRST_CHILD} and always re-reads
   * the current first child, because the object can be mutated through a DIFFERENT
   * {@link JsonDBObject} instance or through the write transaction directly -- neither of which
   * {@link #clearMemo()} can observe. A deleted first child would fail the {@code moveTo} and fall
   * back safely, but a field INSERTED before it still resolves and would silently shift the walk past
   * the new first field: a wrong answer with no error. This class is public API, so that is reachable
   * outside XQuery even though XUST0001 forbids a read nested in an updating expression.
   *
   * <p>
   * Read-only keys are reset by mutating methods. The writer marker survives every mutation.
   */
  private long firstChildKey;

  /** Lazily resolved omitted count; only immutable objects may retain it. */
  private long childCount = -1L;

  /**
   * Constructor.
   *
   * @param rtx {@link JsonNodeReadOnlyTrx} for providing reading access to the underlying node
   * @param collection {@link JsonDBCollection} reference
   */
  public JsonDBObject(final JsonNodeReadOnlyTrx rtx, final JsonDBCollection collection) {
    this(rtx, rtx, collection);
  }

  /**
   * As
   * {@link JsonItemFactory#getSequence(JsonNodeReadOnlyTrx, JsonNodeReadOnlyTrx, JsonDBCollection)}.
   */
  JsonDBObject(final JsonNodeReadOnlyTrx cursor, final JsonNodeReadOnlyTrx rtx, final JsonDBCollection collection) {
    this.collection = requireNonNull(collection);
    this.rtx = requireNonNull(rtx);

    if (cursor.isDocumentRoot()) {
      cursor.moveToFirstChild();
    }

    nodeKey = cursor.getNodeKey();
    // Read-only transactions only -- see the field's javadoc for why a writer must not cache this.
    firstChildKey = rtx instanceof JsonNodeTrx
        ? MUTABLE_FIRST_CHILD
        : cursor.getFirstChildKey();
  }

  @Override
  public JsonResourceSession getResourceSession() {
    return rtx.getResourceSession();
  }

  @Override
  public long getNodeKey() {
    moveRtx();

    return rtx.getNodeKey();
  }

  /**
   * Move the transaction to {@code nodeKey}.
   */
  private void moveRtx() {
    rtx.moveTo(nodeKey);
  }

  /**
   * The memoizing field map, created on first use.
   *
   * @return the map, never {@code null}
   */
  private Map<QNm, Sequence> fields() {
    Map<QNm, Sequence> memo = fields;
    if (memo == null) {
      memo = new HashMap<>(4);
      fields = memo;
    }
    return memo;
  }

  @Override
  public JsonDBCollection getCollection() {
    return collection;
  }

  @Override
  public JsonNodeReadOnlyTrx getTrxUnpositioned() {
    return rtx;
  }

  @Override
  public JsonNodeReadOnlyTrx getTrx() {
    // All items of a query share one cursor; the one asked last has moved it (QRY-930).
    if (!rtx.isClosed()) {
      moveRtx();
    }
    return rtx;
  }

  @Override
  public JsonDBObject getNext() {
    moveRtx();

    final AbstractTemporalAxis<JsonNodeReadOnlyTrx, JsonNodeTrx> axis = new NextAxis<>(rtx.getResourceSession(), rtx);
    return moveTemporalAxis(axis);
  }

  private JsonDBObject moveTemporalAxis(final AbstractTemporalAxis<JsonNodeReadOnlyTrx, JsonNodeTrx> axis) {
    if (axis.hasNext()) {
      final var rtx = axis.next();
      return new JsonDBObject(rtx, collection);
    }

    return null;
  }

  @Override
  public JsonDBObject getPrevious() {
    moveRtx();
    final AbstractTemporalAxis<JsonNodeReadOnlyTrx, JsonNodeTrx> axis =
        new PreviousAxis<>(rtx.getResourceSession(), rtx);
    return moveTemporalAxis(axis);
  }

  @Override
  public JsonDBObject getFirst() {
    moveRtx();
    final AbstractTemporalAxis<JsonNodeReadOnlyTrx, JsonNodeTrx> axis = new FirstAxis<>(rtx.getResourceSession(), rtx);
    return moveTemporalAxis(axis);
  }

  @Override
  public JsonDBObject getLast() {
    moveRtx();
    final AbstractTemporalAxis<JsonNodeReadOnlyTrx, JsonNodeTrx> axis = new LastAxis<>(rtx.getResourceSession(), rtx);
    return moveTemporalAxis(axis);
  }

  @Override
  public Stream<JsonDBObject> getEarlier(final boolean includeSelf) {
    moveRtx();
    final IncludeSelf include = includeSelf
        ? IncludeSelf.YES
        : IncludeSelf.NO;
    return new TemporalSirixJsonObjectStream(new PrefetchedPastAxis<>(rtx.getResourceSession(), rtx, include),
        collection);
  }

  @Override
  public Stream<JsonDBObject> getFuture(final boolean includeSelf) {
    moveRtx();
    final IncludeSelf include = includeSelf
        ? IncludeSelf.YES
        : IncludeSelf.NO;
    return new TemporalSirixJsonObjectStream(new PrefetchedFutureAxis<>(rtx.getResourceSession(), rtx, include),
        collection);
  }

  @Override
  public Stream<JsonDBObject> getAllTimes() {
    moveRtx();
    return new TemporalSirixJsonObjectStream(new PrefetchedAllTimeAxis<>(rtx.getResourceSession(), rtx), collection);
  }

  @Override
  public boolean isNextOf(final JsonDBObject other) {
    moveRtx();

    if (this == other || other == null)
      return false;

    return this.getTrxUnpositioned().getRevisionNumber() == other.getTrxUnpositioned().getRevisionNumber() + 1;
  }

  @Override
  public boolean isPreviousOf(final JsonDBObject other) {
    moveRtx();

    if (this == other || other == null)
      return false;

    return this.getTrxUnpositioned().getRevisionNumber() + 1 == other.getTrxUnpositioned().getRevisionNumber();
  }

  @Override
  public boolean isFutureOf(final JsonDBObject other) {
    moveRtx();

    if (this == other || other == null)
      return false;

    return this.getTrxUnpositioned().getRevisionNumber() > other.getTrxUnpositioned().getRevisionNumber();
  }

  @Override
  public boolean isFutureOrSelfOf(final JsonDBObject other) {
    moveRtx();

    if (this == other)
      return true;

    if (other == null)
      return false;

    return this.getTrxUnpositioned().getRevisionNumber() >= other.getTrxUnpositioned().getRevisionNumber();
  }

  @Override
  public boolean isEarlierOf(final JsonDBObject other) {
    moveRtx();

    if (this == other || other == null)
      return false;

    return this.getTrxUnpositioned().getRevisionNumber() < other.getTrxUnpositioned().getRevisionNumber();
  }

  @Override
  public boolean isEarlierOrSelfOf(final JsonDBObject other) {
    moveRtx();

    if (this == other)
      return true;

    if (other == null)
      return false;

    return this.getTrxUnpositioned().getRevisionNumber() <= other.getTrxUnpositioned().getRevisionNumber();
  }

  @Override
  public boolean isLastOf(final JsonDBObject other) {
    moveRtx();

    if (other == null)
      return false;

    final NodeReadOnlyTrx otherTrx = other.getTrx();

    return otherTrx.getResourceSession().getMostRecentRevisionNumber() == otherTrx.getRevisionNumber();
  }

  @Override
  public boolean isFirstOf(final JsonDBObject other) {
    moveRtx();

    if (other == null)
      return false;

    final NodeReadOnlyTrx otherTrx = other.getTrx();

    // Revision 0 is just the bootstrap revision and not accessed over here.
    return otherTrx.getRevisionNumber() == 1;
  }

  @Override
  public ItemType itemType() {
    return ObjectType.OBJECT;
  }

  @Override
  public Atomic atomize() {
    throw new QueryException(ErrorCode.ERR_ITEM_HAS_NO_TYPED_VALUE, "The atomized value of record items is undefined");
  }

  @Override
  public boolean booleanValue() {
    throw new QueryException(ErrorCode.ERR_ITEM_HAS_NO_TYPED_VALUE, "The boolean value of record items is undefined");
  }

  @Override
  public Object replace(QNm field, Sequence value) {
    final Sequence content = ContentOfWriter.detached(rtx, value);
    final JsonNodeTrx writer = writerOnField(field);
    if (writer != null) {
      replaceValue(writer, content);
      clearMemo();
    }
    return this;
  }

  /**
   * The writer on a field of this object, or {@code null} if the object or the field is not there
   * (any more).
   */
  private @Nullable JsonNodeTrx writerOnField(final QNm field) {
    final JsonNodeTrx writer = StoredItems.writerOn(rtx, nodeKey, collection);
    return writer != null && moveToField(field, writer)
        ? writer
        : null;
  }

  private static void replaceValue(final JsonNodeTrx trx, final Sequence value) {
    // iter#32 Phase 4: legacy OBJECT_KEY has been deleted; after moveToField() the cursor sits
    // on a fused OBJECT_NAMED_* record that IS the field. For LEAF kinds (BOOLEAN/NUMBER/
    // STRING/NULL) the inline primitive can be updated in-place via the setters. For the
    // STRUCTURAL kinds (OBJECT_NAMED_OBJECT / OBJECT_NAMED_ARRAY) the existing value is a
    // container — every replacement is a type-mismatch and must go through
    // replaceObjectRecordValue (no descent: descending into OBJECT_NAMED_OBJECT would land
    // on a FIELD of the inner object, not on a primitive value slot).
    final var currentKind = trx.getKind();

    // Check if we can do an in-place update (same type) to preserve node identity
    if (currentKind == NodeKind.OBJECT_NAMED_STRING && value instanceof Str str) {
      trx.setStringValue(str.stringValue());
      return;
    }
    if (currentKind == NodeKind.OBJECT_NAMED_NUMBER && value instanceof Numeric number) {
      trx.setNumberValue(JsonNumber.of(number));
      return;
    }
    if (currentKind == NodeKind.OBJECT_NAMED_BOOLEAN && value instanceof Bool bool) {
      trx.setBooleanValue(bool.booleanValue());
      return;
    }
    if (currentKind == NodeKind.OBJECT_NAMED_NULL && value instanceof Null) {
      // Null to null - no change needed
      return;
    }

    if (value instanceof Array) {
      trx.replaceObjectRecordValue(new ArrayValue());
      insertContent(value, trx);
    } else if (value instanceof Object) {
      trx.replaceObjectRecordValue(new ObjectValue());
      insertContent(value, trx);
    } else {
      trx.replaceObjectRecordValue(AtomicValues.of(value));
    }
  }

  private static void insertContent(Sequence value, JsonNodeTrx trx) {
    final Item item = ExprUtil.asItem(value);
    // Use Commit.NO to prevent auto-commit after insertion.
    // Auto-commit would cause subsequent getReadWriteTrx() calls to see
    // sourceRevision < mostRecentRevision, triggering revertTo() which
    // undoes the modifications.
    trx.insertSubtreeAsFirstChild(item, JsonNodeTrx.Commit.NO, JsonNodeTrx.CheckParentNode.YES,
        JsonNodeTrx.SkipRootToken.YES);
  }

  /**
   * Moves the writer from an object to one of its fields. It looks at the state of the writer, in
   * which an update before this one may have added, renamed or removed the field.
   */
  private static boolean moveToField(final QNm field, final JsonNodeTrx writer) {
    final byte[] wantedName = field.getLocalName().getBytes(StandardCharsets.UTF_8);
    if (writer.moveToFirstChild()) {
      do {
        if (writer.isObjectKey() && Arrays.equals(writer.getNameBytes(), wantedName)) {
          return true;
        }
      } while (writer.moveToRightSibling());
    }
    return false;
  }

  @Override
  public Object rename(QNm field, QNm newFieldName) {
    final JsonNodeTrx trx = writerOnField(field);
    if (trx != null) {
      trx.setObjectKeyName(newFieldName.getLocalName());
      clearMemo();
    }
    return this;
  }

  @Override
  public Object insert(QNm field, Sequence value) {
    final Sequence content = ContentOfWriter.detached(rtx, value);
    final JsonNodeTrx trx = StoredItems.writerOn(rtx, nodeKey, collection);
    if (trx == null || moveToField(field, trx)) {
      return this;
    }
    trx.moveTo(nodeKey);

    insert(field, content, trx);

    clearMemo();

    return this;
  }

  /** Inserts a field that the object does not have, as the writer has just looked up. */
  private void insert(QNm field, Sequence value, JsonNodeTrx trx) {
    final var fieldName = field.getLocalName();
    // An object shows a member without a value as null.
    final Item item = value == null
        ? Null.INSTANCE
        : ExprUtil.asItem(value);
    if (!(item instanceof Array) && !(item instanceof Object)) {
      insertAbsent(fieldName, AtomicValues.of(item), trx);
    } else {

      if (item.itemType() == ArrayType.ARRAY) {
        insertAbsent(fieldName, new ArrayValue(), trx);
      } else if (item.itemType() == ObjectType.OBJECT) {
        insertAbsent(fieldName, new ObjectValue(), trx);
      }
      // The fused OBJECT_NAMED_OBJECT/ARRAY IS the container — cursor already lands on it after
      // insertObjectRecordAsLastChild. Insert inner contents directly as first child.
      trx.insertSubtreeAsFirstChild(item, JsonNodeTrx.Commit.NO, JsonNodeTrx.CheckParentNode.YES,
          JsonNodeTrx.SkipRootToken.YES);
    }
  }

  private static void insertAbsent(final String name, final ObjectRecordValue<?> value, final JsonNodeTrx trx) {
    if (trx instanceof final InternalJsonNodeTrx internal) {
      internal.insertAbsentMemberAsLastChild(name, value, trx.getRevisionNumber());
    } else {
      trx.insertObjectRecordAsLastChild(name, value);
    }
  }

  @Override
  public Object remove(QNm field) {
    final JsonNodeTrx trx = writerOnField(field);
    if (trx != null) {
      trx.remove();
      clearMemo();
    }
    return this;
  }

  @Override
  public Object remove(IntNumeric index) {
    throw new UnsupportedOperationException();
  }

  @Override
  public Object remove(int index) {
    throw new UnsupportedOperationException();
  }

  @Override
  public Sequence get(QNm field) {
    // No moveRtx() here: lookupField positions the cursor itself, and for the common case it can
    // enter directly at the first child without visiting this object at all.
    final Map<QNm, Sequence> memo = fields;
    if (memo != null) {
      final Sequence cached = memo.get(field);
      if (cached != null) {
        return cached;
      }
    }

    // Writers never populate the memo. Check their marker only on a miss, keeping immutable
    // cache hits on the original lookup path without an extra branch or metadata read.
    if (firstChildKey == MUTABLE_FIRST_CHILD) {
      return lookupField(field);
    }
    final Sequence value = lookupField(field);
    if (value != null) {
      fields().put(field, value);
    }
    return value;
  }

  /**
   * Drop every memoized field value. An item of a reader keeps answering with the state of its
   * revision (QRY-951): an update goes to the writer, and its new value is never memoized here.
   */
  public void clearMemo() {
    childCount = -1L;
    lastMember = null;
    if (fields != null) {
      fields.clear();
    }
    // Inserting or removing a field can change which node is first, so the cached key must go too.
    if (firstChildKey != MUTABLE_FIRST_CHILD) {
      firstChildKey = FIRST_CHILD_UNKNOWN;
    }
  }

  /**
   * Find {@code field} among this object's children without allocating.
   *
   * <p>
   * Replaces {@code new FilterAxis<>(new ChildAxis(rtx), new JsonNameFilter(rtx, field))}, which cost
   * three objects plus a capturing lambda on every field access. A scan binds a FRESH
   * {@link JsonDBObject} per record, so those allocations were paid per record and the memoizing map
   * they filled was discarded immediately. Allocation profiling of a 290k-record filter scan
   * attributed ~13% of all allocations to this path.
   *
   * <p>
   * Matching compares NAME KEYS rather than {@link QNm} objects: the filter's
   * {@code name.equals(rtx.getName())} materialized a QNm and compared strings for every child
   * visited, i.e. ~4.5 times per record on this corpus. The name key is resolved once here and the
   * walk then compares ints.
   *
   * <p>
   * Cursor semantics match the axis exactly: on a match the cursor is left ON the matching node
   * (which under record fusion IS the value), and on a miss it is reset to this object's node key,
   * mirroring {@code AbstractAxis.resetToStartKey()}.
   *
   * @param field the field name to look up
   * @return the field's value, or {@code null} when this object has no such field
   */
  private Sequence lookupField(final QNm field) {
    // The path-summary "this field cannot exist here, skip the walk" short circuit used to run
    // here and is gone.
    //
    // It was UNSOUND when removed: the summary collapsed field names colliding in String.hashCode
    // into ONE node, so PathSummaryReader.match returned the empty set for the name that lost the
    // collision and the guard reported an EXISTING field as missing -- on {"Aa":1,"BB":2} (both
    // hash 2112) the summary held a node for Aa and none for BB, and $obj.BB gave the empty
    // sequence though the record was right there. main only looked correct because its match cache
    // was keyed by path-class record alone and reused Aa's non-empty answer for BB.
    //
    // That summary defect is FIXED (a node per name now), so the guard would be correct again. It
    // is still not worth reinstating: it costs a moveRtx and a path-class lookup on EVERY field
    // access to save a sibling walk only on a MISS against an object with several fields,
    // and the walk below is far cheaper than when the guard was introduced -- no axis objects, no
    // QNm materialization, and entry straight at the first child.

    // Compare the dictionary's raw UTF-8 name bytes, NOT keyForName.
    //
    // keyForName is NamePageHash.generateHashForString, i.e. a bare String.hashCode(). The key a
    // record actually stores is the DICTIONARY's, which probes past collisions, so for
    // {"Aa":1,"BB":2} -- both hash 2112 -- "Aa" stores 2112 and "BB" stores 2113. Comparing
    // getNameKey() against the hash therefore matched "Aa"'s record for a lookup of "BB" and
    // returned Aa's VALUE, while "BB"'s own record became unreachable. Measured: $obj.BB gave 1
    // instead of 2. Name bytes are per-name and cannot collide.
    //
    // getNameBytes hands back the dictionary's own array with no String or QNm materialized, so the
    // comparison stays allocation-free per child; only the needle is encoded, once per lookup.
    //
    // And in practice not even that: `wantedName` never escapes this method, so C2 scalar-replaces
    // it. Measured with JMH's gc profiler on a 290,184-record filter scan, replacing this with a
    // hand-rolled in-place UTF-8 comparison that cannot allocate at all moved gc.alloc.rate.norm
    // from 18,631,304 to 18,631,290 B/op -- 14 bytes, against the ~7 MB the array would have cost
    // had it been real. Arrays.equals is also an intrinsic, where a char-by-char loop is scalar.
    final byte[] wantedName = field.getLocalName().getBytes(StandardCharsets.UTF_8);

    if (enterFirstChild()) {
      do {
        // isObjectKey first, exactly as JsonNameFilter did: only object-key records carry a field
        // name, and a non-key child's name is unrelated.
        if (rtx.isObjectKey() && Arrays.equals(rtx.getNameBytes(), wantedName)) {
          // iter#32 Phase 4: legacy OBJECT_KEY has been deleted; the cursor lands on a fused
          // OBJECT_NAMED_* record which carries either the inline primitive value (LEAF kinds)
          // or the structural-value role (OBJECT_NAMED_OBJECT / OBJECT_NAMED_ARRAY = the inner
          // OBJECT/ARRAY itself). In every case the cursor IS the value — JsonItemFactory
          // dispatches on the fused kind and returns the right typed item (atomic for primitive
          // leaves, JsonDBObject/JsonDBArray for the structural pair). Do NOT descend into the
          // first child here — that would unwrap a structural value to its first inner field
          // (the historical "nested object collapses to its first primitive" bug).
          return JsonItemFactory.INSTANCE.getSequence(rtx, collection);
        }
      } while (rtx.moveToRightSibling());
    }

    moveRtx();
    return null;
  }

  /**
   * Position the cursor on this object's first child.
   *
   * <p>
   * Uses the key captured at construction, so the usual path is a single {@code moveTo} rather than
   * re-anchoring at the object and then moving to the child it names. Falls back to the cursor when
   * the cached key was invalidated by a mutation.
   *
   * @return {@code false} when this object has no children, cursor left on the object
   */
  private boolean enterFirstChild() {
    final long first = firstChildKey;
    if (first == FIRST_CHILD_UNKNOWN || first == MUTABLE_FIRST_CHILD) {
      moveRtx();
      return rtx.moveToFirstChild();
    }
    if (first == Fixed.NULL_NODE_KEY.getStandardProperty()) {
      moveRtx();
      return false;
    }
    if (rtx.moveTo(first)) {
      return true;
    }
    // Cached key no longer resolves — fall back rather than reporting the field missing.
    firstChildKey = FIRST_CHILD_UNKNOWN;
    moveRtx();
    return rtx.moveToFirstChild();
  }

  /**
   * Moves the cursor to a member by its position. Positions that are asked for in ascending order
   * take two moves each and not a walk from the first member.
   *
   * @return {@code false} if the object has no such member
   */
  private boolean moveToMember(final int index) {
    final Member last = lastMember;
    int current = 0;
    if (last != null && last.index <= index && rtx.moveTo(last.nodeKey)) {
      current = last.index;
    } else if (!enterFirstChild()) {
      return false;
    }
    for (; current < index; current++) {
      if (!rtx.moveToRightSibling()) {
        return false;
      }
    }
    // The first member is found as fast without it; the members of a writer can change.
    if (current > 0 && firstChildKey != MUTABLE_FIRST_CHILD) {
      lastMember = new Member(current, rtx.getNodeKey());
    }
    return true;
  }

  @Override
  public Sequence value(final IntNumeric intNumericIndex) {
    return valueAt(intNumericIndex.intValue());
  }

  private @Nullable Sequence valueAt(final int index) {
    // The cursor sits on a fused OBJECT_NAMED_* record that IS the value, see lookupField.
    return moveToMember(index)
        ? JsonItemFactory.INSTANCE.getSequence(rtx, collection)
        : null;
  }

  @Override
  public Sequence value(final int index) {
    if (index < 0) {
      throw new IllegalArgumentException();
    }
    return valueAt(index);
  }

  @Override
  public Array names() {
    moveRtx();

    return new JsonObjectKeyDBArray(rtx, collection);
  }

  @Override
  public Array values() {
    moveRtx();

    return new JsonObjectValueDBArray(rtx, collection);
  }

  @Override
  public QNm name(IntNumeric numericIndex) {
    return name(numericIndex.intValue());
  }

  @Override
  public QNm name(final int index) {
    if (index < 0) {
      throw new IllegalArgumentException();
    }
    return moveToMember(index)
        ? rtx.getName()
        : null;
  }

  private long childCount() {
    if (rtx.getResourceSession().getResourceConfig().storeChildCount()) {
      return rtx.getChildCount();
    }
    if (firstChildKey == MUTABLE_FIRST_CHILD) {
      return ChildCounts.get(rtx);
    }
    if (childCount < 0) {
      childCount = ChildCounts.get(rtx);
    }
    return childCount;
  }

  @Override
  public IntNumeric length() {
    moveRtx();

    return new Int64(childCount());
  }

  @Override
  public int len() {
    moveRtx();

    return (int) childCount();
  }

  /**
   * Two items are equal if they stand for the same object in the same state of its resource
   * (QRY-951).
   */
  @Override
  public boolean equals(final java.lang.Object other) {
    return this == other
        || other instanceof JsonDBObject that && nodeKey == that.nodeKey && StoredItems.sameState(rtx, that.rtx);
  }

  @Override
  public int hashCode() {
    return Long.hashCode(nodeKey);
  }
}
