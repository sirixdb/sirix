package io.sirix.query.json;

import io.brackit.query.atomic.Bool;
import io.brackit.query.atomic.Dbl;
import io.brackit.query.atomic.Dec;
import io.brackit.query.atomic.Flt;
import io.brackit.query.atomic.Int32;
import io.brackit.query.atomic.Int64;
import io.brackit.query.jdm.json.JsonItem;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.node.NodeKind;

import java.math.BigDecimal;
import java.math.BigInteger;

public final class JsonItemFactory {

  /**
   * Shared instance. The class holds no state whatsoever - it is a pure dispatcher on the cursor's
   * node kind - so one instance serves every caller. A scan allocated a fresh factory per
   * materialized item, which at 290k records per pass is 290k objects for nothing.
   */
  public static final JsonItemFactory INSTANCE = new JsonItemFactory();

  public JsonItemFactory() {}

  /**
   * Build a name-mode item that always represents the OBJECT_KEY (or fused OBJECT_NAMED_*) field NAME
   * as a string, regardless of whether the underlying record is fused.
   *
   * <p>
   * The generic {@link #getSequence(JsonNodeReadOnlyTrx, JsonDBCollection)} method returns the VALUE
   * for fused records — callers that iterate {@code obj.names()} (e.g. {@code
   * bit:fields($obj)}) must use this method instead so the iteration yields field names.
   */
  public JsonItem getNameSequence(final JsonNodeReadOnlyTrx rtx, final JsonDBCollection collection) {
    final NodeKind kind = rtx.getKind();
    if (kind.playsObjectKeyRole()) {
      return new FieldNameJsonDBItem(rtx, collection, rtx.getName().getLocalName());
    }
    throw new IllegalStateException("getNameSequence called on a non-object-key node: " + kind);
  }

  /**
   * Build the item for the cursor's node when a stored item is re-read in another revision (temporal
   * navigation). The node key alone is ambiguous for a fused OBJECT_NAMED_* record, which holds both
   * a field name and its value, so the caller says which of the two the original item stood for.
   *
   * @param rtx cursor positioned on the node in the target revision
   * @param collection the collection the node belongs to
   * @param fieldName {@code true} when the original item was an object field NAME
   * @return the item for the node, never {@code null}
   */
  public JsonItem getSequence(final JsonNodeReadOnlyTrx rtx, final JsonDBCollection collection,
      final boolean fieldName) {
    final NodeKind kind = rtx.getKind();
    if (fieldName && kind.playsObjectKeyRole()) {
      return getNameSequence(rtx, collection);
    }
    return getSequence(rtx, collection);
  }

  public JsonItem getSequence(final JsonNodeReadOnlyTrx rtx, final JsonDBCollection collection) {
    return getSequence(rtx, rtx, collection);
  }

  /**
   * Build the item for the cursor's node where the item keeps another view of the same cursor, as a
   * proxy that other threads may use. The node is read directly, without the checks of the proxy.
   *
   * @param cursor the cursor, positioned on the node
   * @param rtx what the item reads with from now on; stands on the same node
   * @param collection the collection the node belongs to
   * @return the item for the node, never {@code null}
   */
  public JsonItem getSequence(final JsonNodeReadOnlyTrx cursor, final JsonNodeReadOnlyTrx rtx,
      final JsonDBCollection collection) {
    switch (cursor.getKind()) {
      case JSON_DOCUMENT:
        return new JsonDBDocument(rtx, collection);
      case ARRAY:
        return new JsonDBArray(cursor, rtx, collection);
      case OBJECT:
        return new JsonDBObject(cursor, rtx, collection);
      // iter#32 Phase 2: fused structural OBJECT_NAMED_OBJECT/ARRAY play the OBJECT/ARRAY
      // role under fusion — return the matching DB view anchored at the fused record.
      case OBJECT_NAMED_OBJECT:
        return new JsonDBObject(cursor, rtx, collection);
      case OBJECT_NAMED_ARRAY:
        return new JsonDBArray(cursor, rtx, collection);
      // iter#31 Option B: fused OBJECT_NAMED_* is a LEAF carrying BOTH name and inline
      // primitive value. When the factory is asked to turn the current cursor position
      // into a JsonItem, it's being asked for the VALUE — the caller has already resolved
      // the name (via filter axes or direct lookup). Return the inline primitive as its
      // typed JSON atomic item.
      case OBJECT_NAMED_STRING:
        return new AtomicStrJsonDBItem(rtx, collection, cursor.getValueBytes());
      case OBJECT_NAMED_BOOLEAN:
        return new AtomicBooleanJsonDBItem(rtx, collection, new Bool(cursor.getBooleanValue()));
      case OBJECT_NAMED_NULL:
        return new AtomicNullJsonDBItem(rtx, collection);
      case OBJECT_NAMED_NUMBER: {
        final Number fusedNumber = cursor.getNumberValue();
        if (fusedNumber instanceof Integer) {
          return new IntNumericJsonDBItem(rtx, collection, new Int32(fusedNumber.intValue()));
        } else if (fusedNumber instanceof Long) {
          return new IntNumericJsonDBItem(rtx, collection, new Int64(fusedNumber.longValue()));
        } else if (fusedNumber instanceof Float) {
          return new FltNumericJsonDBItem(rtx, collection, new Flt(fusedNumber.floatValue()));
        } else if (fusedNumber instanceof Double) {
          return new DblNumericJsonDBItem(rtx, collection, new Dbl(fusedNumber.doubleValue()));
        } else if (fusedNumber instanceof BigDecimal bd) {
          return new DecNumericJsonDBItem(rtx, collection, new Dec(bd));
        } else if (fusedNumber instanceof BigInteger bi) {
          // JSON integers beyond Long range are stored as BigInteger; wrap losslessly.
          return new DecNumericJsonDBItem(rtx, collection, new Dec(new BigDecimal(bi)));
        }
        throw new AssertionError();
      }
      case STRING_VALUE:
        return new AtomicStrJsonDBItem(rtx, collection, cursor.getValueBytes());
      case BOOLEAN_VALUE:
        return new AtomicBooleanJsonDBItem(rtx, collection, new Bool(cursor.getBooleanValue()));
      case NULL_VALUE:
        return new AtomicNullJsonDBItem(rtx, collection);
      case NUMBER_VALUE:
        final Number number = cursor.getNumberValue();

        if (number instanceof Integer) {
          return new IntNumericJsonDBItem(rtx, collection, new Int32(number.intValue()));
        } else if (number instanceof Long) {
          return new IntNumericJsonDBItem(rtx, collection, new Int64(number.longValue()));
        } else if (number instanceof Float) {
          return new FltNumericJsonDBItem(rtx, collection, new Flt(number.floatValue()));
        } else if (number instanceof Double) {
          return new DblNumericJsonDBItem(rtx, collection, new Dbl(number.doubleValue()));
        } else if (number instanceof BigDecimal) {
          return new DecNumericJsonDBItem(rtx, collection, new Dec((BigDecimal) number));
        } else if (number instanceof BigInteger bi) {
          // JSON integers beyond Long range are stored as BigInteger; wrap losslessly.
          return new DecNumericJsonDBItem(rtx, collection, new Dec(new BigDecimal(bi)));
        }
        // $CASES-OMITTED$
        // A Number subtype none of the branches above recognise is a programming error, so this
        // deliberately falls through to the AssertionError rather than returning a wrong item.
      default:
        throw new AssertionError();
    }
  }
}
