package io.sirix.query.json;

import static java.util.Objects.requireNonNull;

import io.brackit.query.atomic.Atomic;
import io.brackit.query.atomic.Bool;
import io.brackit.query.atomic.Null;
import io.brackit.query.atomic.Numeric;
import io.brackit.query.atomic.Str;
import io.brackit.query.jdm.Item;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jdm.json.Array;
import io.brackit.query.jdm.json.Object;
import io.brackit.query.util.ExprUtil;
import io.sirix.access.trx.node.json.objectvalue.ArrayValue;
import io.sirix.access.trx.node.json.objectvalue.ObjectValue;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.node.NodeKind;
import io.sirix.service.json.JsonNumber;
import io.sirix.settings.Fixed;

/**
 * Utility class for JSON item operations.
 */
final class JsonItemSequence {

  void insert(Sequence value, JsonNodeTrx trx, final long nodeKey) {
    final Item item = ExprUtil.asItem(value);

    if (value instanceof Atomic atomic) {
      AtomicValues.insertItem(trx, trx.getNodeKey() == nodeKey, atomic);
    } else {
      if (trx.getNodeKey() == nodeKey) {
        trx.insertSubtreeAsFirstChild(item, JsonNodeTrx.Commit.NO);
      } else {
        trx.insertSubtreeAsRightSibling(item, JsonNodeTrx.Commit.NO);
      }
    }
  }

  /**
   * Replace the value at the current transaction position with a new value. Handles different node
   * types (object values, array elements).
   *
   * @param wtx the write transaction positioned at the node to replace
   * @param newValue the new value to replace with
   * @param collection the collection for creating new items
   */
  static void replaceValue(JsonNodeTrx wtx, Sequence newValue, JsonDBCollection collection) {
    final NodeKind kind = wtx.getKind();

    // For object value nodes (STRING_VALUE, BOOLEAN_VALUE, etc.),
    // we need to replace the value directly
    if (isObjectValueNode(kind)) {
      replaceObjectValue(wtx, newValue);
    } else {
      // For array elements or object/array replacement
      replaceArrayElement(wtx, newValue);
    }
  }

  private static boolean isObjectValueNode(NodeKind kind) {
    // All six fused OBJECT_NAMED_* kinds carry a field name + value (primitive or container);
    // every field-value replacement on them must route through replaceObjectValue.
    return kind == NodeKind.OBJECT_NAMED_STRING || kind == NodeKind.OBJECT_NAMED_NUMBER
        || kind == NodeKind.OBJECT_NAMED_BOOLEAN || kind == NodeKind.OBJECT_NAMED_NULL
        || kind == NodeKind.OBJECT_NAMED_OBJECT || kind == NodeKind.OBJECT_NAMED_ARRAY;
  }

  /**
   * Replace an object value node. If the new value has the same type as the current node, performs an
   * in-place update to preserve node identity (important for bitemporal semantics). If types differ,
   * navigates to the parent OBJECT_KEY and performs a full replacement.
   */
  private static void replaceObjectValue(JsonNodeTrx wtx, Sequence newValue) {
    final NodeKind currentKind = wtx.getKind();

    // Check if we can do an in-place update (same type) — fused OBJECT_NAMED_* records carry
    // both the field name and the inline primitive value, so set*Value updates only the payload.
    if (currentKind == NodeKind.OBJECT_NAMED_STRING && newValue instanceof Str str) {
      wtx.setStringValue(str.stringValue());
      return;
    }
    if (currentKind == NodeKind.OBJECT_NAMED_NUMBER && newValue instanceof Numeric number) {
      wtx.setNumberValue(JsonNumber.of(number));
      return;
    }
    if (currentKind == NodeKind.OBJECT_NAMED_BOOLEAN && newValue instanceof Bool bool) {
      wtx.setBooleanValue(bool.booleanValue());
      return;
    }
    if (currentKind == NodeKind.OBJECT_NAMED_NULL && newValue instanceof Null) {
      // Null to null - no change needed
      return;
    }

    // iter#32: types differ — fused OBJECT_NAMED_* record IS the OBJECT_KEY and the value
    // anchor in one slot. Stay on it; replaceObjectRecordValue accepts kinds that
    // playObjectKeyRole and re-emits the appropriate fused/legacy shape.
    doReplaceObjectRecordValue(wtx, newValue);
  }

  /**
   * Performs a full object record value replacement (delete + insert). Must be positioned at
   * OBJECT_KEY node.
   */
  private static void doReplaceObjectRecordValue(JsonNodeTrx wtx, Sequence newValue) {
    if (newValue instanceof Array) {
      wtx.replaceObjectRecordValue(new ArrayValue());
      insertContent(newValue, wtx);
    } else if (newValue instanceof Object) {
      wtx.replaceObjectRecordValue(new ObjectValue());
      insertContent(newValue, wtx);
    } else {
      wtx.replaceObjectRecordValue(AtomicValues.of(newValue));
    }
  }

  /**
   * Replace an array element. If the new value has the same type as the current node, performs an
   * in-place update to preserve node identity (important for bitemporal semantics). If types differ,
   * deletes the old node and inserts a new one at the same position.
   */
  private static void replaceArrayElement(JsonNodeTrx wtx, Sequence newValue) {
    final NodeKind currentKind = wtx.getKind();

    // Check if we can do an in-place update (same type)
    if (currentKind == NodeKind.STRING_VALUE && newValue instanceof Str str) {
      wtx.setStringValue(str.stringValue());
      return;
    }
    if (currentKind == NodeKind.NUMBER_VALUE && newValue instanceof Numeric number) {
      wtx.setNumberValue(JsonNumber.of(number));
      return;
    }
    if (currentKind == NodeKind.BOOLEAN_VALUE && newValue instanceof Bool bool) {
      wtx.setBooleanValue(bool.booleanValue());
      return;
    }
    if (currentKind == NodeKind.NULL_VALUE && newValue instanceof Null) {
      // Null to null - no change needed
      return;
    }

    // Types differ - delete old and insert new at same position
    final Item item = requireNonNull(ExprUtil.asItem(newValue));
    final long leftSiblingKey = wtx.getLeftSiblingKey();
    final long parentKey = wtx.getParentKey();
    final boolean first = leftSiblingKey == Fixed.NULL_NODE_KEY.getStandardProperty();

    wtx.remove();
    wtx.moveTo(first
        ? parentKey
        : leftSiblingKey);
    if (item instanceof Atomic atomic) {
      AtomicValues.insertItem(wtx, first, atomic);
    } else if (first) {
      wtx.insertSubtreeAsFirstChild(item, JsonNodeTrx.Commit.NO);
    } else {
      wtx.insertSubtreeAsRightSibling(item, JsonNodeTrx.Commit.NO);
    }
  }

  // No commit of its own: a later update of the same query would take the new head for a revert.
  private static void insertContent(Sequence value, JsonNodeTrx trx) {
    final Item item = ExprUtil.asItem(value);
    trx.insertSubtreeAsFirstChild(item, JsonNodeTrx.Commit.NO, JsonNodeTrx.CheckParentNode.YES,
        JsonNodeTrx.SkipRootToken.YES);
  }
}
