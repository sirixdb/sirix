package io.sirix.service.validtime;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import io.sirix.access.trx.node.json.objectvalue.ArrayValue;
import io.sirix.access.trx.node.json.objectvalue.BooleanValue;
import io.sirix.access.trx.node.json.objectvalue.NullValue;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.access.trx.node.json.objectvalue.ObjectRecordValue;
import io.sirix.access.trx.node.json.objectvalue.ObjectValue;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.service.json.JsonNumber;

import java.io.IOException;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * The {@code value} of a patch operation for JSON records (VTP-203): parsed once, then compared
 * with or written into many records.
 */
sealed interface JsonPatchValue {

  /** The value as a member of an object, without what is inside it. */
  ObjectRecordValue<?> asMember();

  /** Appends the value, without what is inside it, to the array at the cursor and moves onto it. */
  void appendElement(JsonNodeTrx wtx);

  /**
   * Writes what is inside the value below the new, empty node at the cursor, and moves the cursor.
   */
  default void writeContent(final JsonNodeTrx wtx) {}

  /**
   * Compares with the stored value at the cursor, and moves the cursor.
   *
   * @param exact {@code false} to compare numbers by value and ignore the order of members (VTP-203),
   *        {@code true} to ask whether both have the same JSON text
   */
  boolean matches(JsonNodeReadOnlyTrx rtx, boolean exact);

  /** Reads the value whose first token is the current one, up to its last token. */
  static JsonPatchValue parse(final JsonParser parser) throws IOException {
    return switch (parser.currentToken()) {
      case START_OBJECT -> parseObject(parser);
      case START_ARRAY -> parseArray(parser);
      case VALUE_STRING -> new Text(parser.getText());
      case VALUE_TRUE -> new Bool(true);
      case VALUE_FALSE -> new Bool(false);
      case VALUE_NULL -> new Null();
      default -> {
        final Number number = JsonNumber.fromJsonParser(parser);
        yield new Numeric(number, new BigDecimal(number.toString()));
      }
    };
  }

  private static Members parseObject(final JsonParser parser) throws IOException {
    final List<String> names = new ArrayList<>();
    final List<JsonPatchValue> values = new ArrayList<>();
    final Map<String, Integer> positions = new HashMap<>();
    while (parser.nextToken() != JsonToken.END_OBJECT) {
      positions.put(parser.currentName(), names.size());
      names.add(parser.currentName());
      parser.nextToken();
      values.add(parse(parser));
    }
    return new Members(names, values, positions);
  }

  private static Elements parseArray(final JsonParser parser) throws IOException {
    final List<JsonPatchValue> values = new ArrayList<>();
    while (parser.nextToken() != JsonToken.END_ARRAY) {
      values.add(parse(parser));
    }
    return new Elements(values);
  }

  record Text(String value) implements JsonPatchValue {
    @Override
    public ObjectRecordValue<?> asMember() {
      return new StringValue(value);
    }

    @Override
    public void appendElement(final JsonNodeTrx wtx) {
      wtx.insertStringValueAsLastChild(value);
    }

    @Override
    public boolean matches(final JsonNodeReadOnlyTrx rtx, final boolean exact) {
      return rtx.isStringValue() && value.equals(rtx.getValue());
    }
  }

  /** @param decimal the exact value of {@code number} */
  record Numeric(Number number, BigDecimal decimal) implements JsonPatchValue {
    @Override
    public ObjectRecordValue<?> asMember() {
      return new NumberValue(number);
    }

    @Override
    public void appendElement(final JsonNodeTrx wtx) {
      wtx.insertNumberValueAsLastChild(number);
    }

    @Override
    public boolean matches(final JsonNodeReadOnlyTrx rtx, final boolean exact) {
      if (!rtx.isNumberValue()) {
        return false;
      }
      final Number stored = rtx.getNumberValue();
      if (exact) {
        return number.toString().equals(stored.toString());
      }
      // A Java caller can store NaN or an infinity, which equals no JSON number.
      final boolean isNumber =
          !(stored instanceof Double || stored instanceof Float) || Double.isFinite(stored.doubleValue());
      return isNumber && decimal.compareTo(new BigDecimal(stored.toString())) == 0;
    }
  }

  record Bool(boolean value) implements JsonPatchValue {
    @Override
    public ObjectRecordValue<?> asMember() {
      return new BooleanValue(value);
    }

    @Override
    public void appendElement(final JsonNodeTrx wtx) {
      wtx.insertBooleanValueAsLastChild(value);
    }

    @Override
    public boolean matches(final JsonNodeReadOnlyTrx rtx, final boolean exact) {
      return rtx.isBooleanValue() && rtx.getBooleanValue() == value;
    }
  }

  record Null() implements JsonPatchValue {
    @Override
    public ObjectRecordValue<?> asMember() {
      return NullValue.INSTANCE;
    }

    @Override
    public void appendElement(final JsonNodeTrx wtx) {
      wtx.insertNullValueAsLastChild();
    }

    @Override
    public boolean matches(final JsonNodeReadOnlyTrx rtx, final boolean exact) {
      return rtx.isNullValue();
    }
  }

  /** @param positions the place of each name in {@code names}, which holds no name twice */
  record Members(List<String> names, List<JsonPatchValue> values,
      Map<String, Integer> positions) implements JsonPatchValue {
    @Override
    public ObjectRecordValue<?> asMember() {
      return ObjectValue.INSTANCE;
    }

    @Override
    public void appendElement(final JsonNodeTrx wtx) {
      wtx.insertObjectAsLastChild();
    }

    @Override
    public void writeContent(final JsonNodeTrx wtx) {
      final long object = wtx.getNodeKey();
      for (int index = 0; index < values.size(); index++) {
        final JsonPatchValue value = values.get(index);
        wtx.moveTo(object);
        wtx.insertObjectRecordAsLastChild(names.get(index), value.asMember());
        value.writeContent(wtx);
      }
    }

    @Override
    public boolean matches(final JsonNodeReadOnlyTrx rtx, final boolean exact) {
      if (!rtx.isObject()) {
        return false;
      }
      // A stored object can hold a name twice, so counting its members would not be enough.
      final BitSet found = new BitSet(names.size());
      int storedPosition = 0;
      for (boolean more = rtx.moveToFirstChild(); more; storedPosition++) {
        final long member = rtx.getNodeKey();
        final Integer position = positions.get(rtx.getName().getLocalName());
        if (position == null || found.get(position) || exact && position != storedPosition
            || !values.get(position).matches(rtx, exact)) {
          return false;
        }
        found.set(position);
        rtx.moveTo(member);
        more = rtx.moveToRightSibling();
      }
      return storedPosition == names.size();
    }
  }

  record Elements(List<JsonPatchValue> values) implements JsonPatchValue {
    @Override
    public ObjectRecordValue<?> asMember() {
      return ArrayValue.INSTANCE;
    }

    @Override
    public void appendElement(final JsonNodeTrx wtx) {
      wtx.insertArrayAsLastChild();
    }

    @Override
    public void writeContent(final JsonNodeTrx wtx) {
      final long array = wtx.getNodeKey();
      for (final JsonPatchValue value : values) {
        wtx.moveTo(array);
        value.appendElement(wtx);
        value.writeContent(wtx);
      }
    }

    @Override
    public boolean matches(final JsonNodeReadOnlyTrx rtx, final boolean exact) {
      if (!rtx.isArray()) {
        return false;
      }
      int position = 0;
      for (boolean more = rtx.moveToFirstChild(); more; position++) {
        final long element = rtx.getNodeKey();
        if (position == values.size() || !values.get(position).matches(rtx, exact)) {
          return false;
        }
        rtx.moveTo(element);
        more = rtx.moveToRightSibling();
      }
      return position == values.size();
    }
  }
}
