package io.sirix.diff.algorithm.fmse.json;

import io.sirix.access.trx.node.json.objectvalue.ArrayValue;
import io.sirix.access.trx.node.json.objectvalue.ObjectRecordValue;
import io.sirix.access.trx.node.json.objectvalue.ObjectValue;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.diff.algorithm.fmse.EditScript;
import io.sirix.diff.algorithm.fmse.TreeSnapshot;
import io.sirix.node.NodeKind;
import it.unimi.dsi.fastutil.longs.LongArrayList;

import static java.util.Objects.requireNonNull;

/** The edit script for JSON. */
final class JsonEditScript extends EditScript {

  private final JsonNodeTrx wtx;

  private final JsonNodeReadOnlyTrx rtx;

  /** Reused for every inserted record. */
  private final PrimitiveValue primitiveValue = new PrimitiveValue();

  JsonEditScript(final TreeSnapshot oldTree, final TreeSnapshot newTree, final int[] oldOfNew, final JsonNodeTrx wtx,
      final JsonNodeReadOnlyTrx rtx) {
    super(oldTree, newTree, oldOfNew);
    this.wtx = requireNonNull(wtx);
    this.rtx = requireNonNull(rtx);
  }

  @Override
  protected void update(final long key, final long partner) {
    wtx.moveTo(key);
    rtx.moveTo(partner);
    switch (rtx.getKind()) {
      case STRING_VALUE -> updateString();
      case NUMBER_VALUE -> updateNumber();
      case BOOLEAN_VALUE -> updateBoolean();
      case OBJECT_NAMED_STRING -> {
        updateName();
        updateString();
      }
      case OBJECT_NAMED_NUMBER -> {
        updateName();
        updateNumber();
      }
      case OBJECT_NAMED_BOOLEAN -> {
        updateName();
        updateBoolean();
      }
      case OBJECT_NAMED_NULL, OBJECT_NAMED_OBJECT, OBJECT_NAMED_ARRAY -> updateName();
      // $CASES-OMITTED$
      default -> {
        // The document, an object, an array and null have no content of their own.
      }
    }
  }

  private void updateName() {
    final String name = rtx.getName().getLocalName();
    if (!wtx.getName().getLocalName().equals(name)) {
      wtx.setObjectKeyName(name);
    }
  }

  private void updateString() {
    final String value = rtx.getValue();
    if (!wtx.getValue().equals(value)) {
      wtx.setStringValue(value);
    }
  }

  /**
   * The new document may only spell the number differently, and the revision has to show that, too.
   */
  private void updateNumber() {
    final Number value = rtx.getNumberValue();
    if (!wtx.getNumberValue().equals(value)) {
      wtx.setNumberValue(value);
    }
  }

  private void updateBoolean() {
    final boolean value = rtx.getBooleanValue();
    if (wtx.getBooleanValue() != value) {
      wtx.setBooleanValue(value);
    }
  }

  @Override
  protected long insertNode(final long node, final long parent, final long left) {
    rtx.moveTo(node);
    if (left == NO_KEY) {
      wtx.moveTo(parent);
      return insertAsFirstChild();
    }
    wtx.moveTo(left);
    return insertAsRightSibling();
  }

  /** Inserts node by node: a copy would open a reader of its own for every inserted value. */
  @Override
  protected long insertSubtree(final long node, final long parent, final long left) {
    final long key = insertNode(node, parent, left);
    long current = key;
    while (true) {
      if (rtx.hasFirstChild()) {
        rtx.moveToFirstChild();
        current = insertAsFirstChild();
        continue;
      }
      while (rtx.getNodeKey() != node && !rtx.hasRightSibling()) {
        rtx.moveToParent();
        wtx.moveToParent();
        current = wtx.getNodeKey();
      }
      if (rtx.getNodeKey() == node) {
        return key;
      }
      rtx.moveToRightSibling();
      wtx.moveTo(current);
      current = insertAsRightSibling();
    }
  }

  @Override
  protected void move(final long key, final long parent, final long left) {
    wtx.moveTo(key);
    if (wtx.getParentKey() == parent && wtx.getLeftSiblingKey() == left) {
      return;
    }
    if (left == NO_KEY) {
      wtx.moveTo(parent);
      wtx.moveSubtreeToFirstChild(key);
    } else {
      wtx.moveTo(left);
      wtx.moveSubtreeToRightSibling(key);
    }
  }

  @Override
  protected void remove(final LongArrayList keys) {
    for (int i = 0; i < keys.size(); i++) {
      wtx.moveTo(keys.getLong(i));
      wtx.remove();
    }
  }

  /**
   * Insert a node as the first child of the current wtx position.
   */
  private long insertAsFirstChild() {
    return switch (rtx.getKind()) {
      case OBJECT -> wtx.insertObjectAsFirstChild().getNodeKey();
      case ARRAY -> wtx.insertArrayAsFirstChild().getNodeKey();
      case OBJECT_NAMED_OBJECT ->
        wtx.insertObjectRecordAsFirstChild(rtx.getName().getLocalName(), ObjectValue.INSTANCE).getNodeKey();
      case OBJECT_NAMED_ARRAY ->
        wtx.insertObjectRecordAsFirstChild(rtx.getName().getLocalName(), ArrayValue.INSTANCE).getNodeKey();
      case OBJECT_NAMED_BOOLEAN, OBJECT_NAMED_NUMBER, OBJECT_NAMED_STRING, OBJECT_NAMED_NULL -> {
        primitiveValue.bind(rtx);
        yield wtx.insertObjectRecordAsFirstChild(rtx.getName().getLocalName(), primitiveValue).getNodeKey();
      }
      case STRING_VALUE -> wtx.insertStringValueAsFirstChild(rtx.getValue()).getNodeKey();
      case NUMBER_VALUE -> wtx.insertNumberValueAsFirstChild(rtx.getNumberValue()).getNodeKey();
      case BOOLEAN_VALUE -> wtx.insertBooleanValueAsFirstChild(rtx.getBooleanValue()).getNodeKey();
      case NULL_VALUE -> wtx.insertNullValueAsFirstChild().getNodeKey();
      default -> throw new IllegalStateException("Unexpected node kind: " + rtx.getKind());
    };
  }

  /**
   * Insert a node as the right sibling of the current wtx position.
   */
  private long insertAsRightSibling() {
    return switch (rtx.getKind()) {
      case OBJECT -> wtx.insertObjectAsRightSibling().getNodeKey();
      case ARRAY -> wtx.insertArrayAsRightSibling().getNodeKey();
      case OBJECT_NAMED_OBJECT ->
        wtx.insertObjectRecordAsRightSibling(rtx.getName().getLocalName(), ObjectValue.INSTANCE).getNodeKey();
      case OBJECT_NAMED_ARRAY ->
        wtx.insertObjectRecordAsRightSibling(rtx.getName().getLocalName(), ArrayValue.INSTANCE).getNodeKey();
      case OBJECT_NAMED_BOOLEAN, OBJECT_NAMED_NUMBER, OBJECT_NAMED_STRING, OBJECT_NAMED_NULL -> {
        primitiveValue.bind(rtx);
        yield wtx.insertObjectRecordAsRightSibling(rtx.getName().getLocalName(), primitiveValue).getNodeKey();
      }
      case STRING_VALUE -> wtx.insertStringValueAsRightSibling(rtx.getValue()).getNodeKey();
      case NUMBER_VALUE -> wtx.insertNumberValueAsRightSibling(rtx.getNumberValue()).getNodeKey();
      case BOOLEAN_VALUE -> wtx.insertBooleanValueAsRightSibling(rtx.getBooleanValue()).getNodeKey();
      case NULL_VALUE -> wtx.insertNullValueAsRightSibling().getNodeKey();
      default -> throw new IllegalStateException("Unexpected node kind: " + rtx.getKind());
    };
  }

  private static final class PrimitiveValue implements ObjectRecordValue<Object> {
    private NodeKind kind;
    private Object value;

    private void bind(final JsonNodeReadOnlyTrx reader) {
      kind = switch (reader.getKind()) {
        case OBJECT_NAMED_BOOLEAN -> NodeKind.BOOLEAN_VALUE;
        case OBJECT_NAMED_NUMBER -> NodeKind.NUMBER_VALUE;
        case OBJECT_NAMED_STRING -> NodeKind.STRING_VALUE;
        case OBJECT_NAMED_NULL -> NodeKind.NULL_VALUE;
        default -> throw new IllegalArgumentException("Expected a primitive object record");
      };
      value = switch (kind) {
        case BOOLEAN_VALUE -> Boolean.valueOf(reader.getBooleanValue());
        case NUMBER_VALUE -> reader.getNumberValue();
        case STRING_VALUE -> reader.getValue();
        default -> null;
      };
    }

    @Override
    public NodeKind getKind() {
      return kind;
    }

    @Override
    public Object getValue() {
      return value;
    }
  }
}
