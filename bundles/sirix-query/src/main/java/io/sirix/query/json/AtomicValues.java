package io.sirix.query.json;

import io.brackit.query.atomic.Atomic;
import io.brackit.query.atomic.Numeric;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.ExprUtil;
import io.sirix.access.trx.node.json.objectvalue.BooleanValue;
import io.sirix.access.trx.node.json.objectvalue.NullValue;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.access.trx.node.json.objectvalue.ObjectRecordValue;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.exception.UnstorableValueException;
import io.sirix.service.json.JsonNumber;
import org.jspecify.annotations.Nullable;

/**
 * Stores one atomic value of a query. Every value is stored: a number exactly, a boolean and null
 * as such, and any other as its text, as in a value inside an array or object (TXN-921).
 */
final class AtomicValues {

  private AtomicValues() {}

  /**
   * @param sequence the value of a query
   * @return the value to store in a member
   * @throws UnstorableValueException if it is no atomic value
   */
  // Sonar S1452: the kind of the value is known at run time only; callers hand it to a writer that
  // takes any kind.
  @SuppressWarnings("java:S1452")
  static ObjectRecordValue<?> of(final @Nullable Sequence sequence) {
    if (!(ExprUtil.asItem(sequence) instanceof Atomic value)) {
      throw new UnstorableValueException(sequence == null
          ? "The empty sequence is no JSON value"
          : "An XML node or a function is no JSON value");
    }
    if (value instanceof Numeric number) {
      return new NumberValue(JsonNumber.of(number));
    }
    if (value.type() == Type.BOOL) {
      return BooleanValue.of(value.booleanValue());
    }
    if (value.type() == Type.NULL) {
      return NullValue.INSTANCE;
    }
    return new StringValue(value.stringValue());
  }

  /**
   * Inserts an array item.
   *
   * @param trx the writer, on the array or on the item before the new one
   * @param first {@code true} if the writer is on the array
   * @param value the value
   */
  static void insertItem(final JsonNodeTrx trx, final boolean first, final Atomic value) {
    if (value instanceof Numeric number) {
      final Number stored = JsonNumber.of(number);
      if (first) {
        trx.insertNumberValueAsFirstChild(stored);
      } else {
        trx.insertNumberValueAsRightSibling(stored);
      }
    } else if (value.type() == Type.BOOL) {
      if (first) {
        trx.insertBooleanValueAsFirstChild(value.booleanValue());
      } else {
        trx.insertBooleanValueAsRightSibling(value.booleanValue());
      }
    } else if (value.type() == Type.NULL) {
      if (first) {
        trx.insertNullValueAsFirstChild();
      } else {
        trx.insertNullValueAsRightSibling();
      }
    } else if (first) {
      trx.insertStringValueAsFirstChild(value.stringValue());
    } else {
      trx.insertStringValueAsRightSibling(value.stringValue());
    }
  }
}
