package io.sirix.diff;

import io.sirix.access.trx.node.json.objectvalue.ArrayValue;
import io.sirix.access.trx.node.json.objectvalue.BooleanValue;
import io.sirix.access.trx.node.json.objectvalue.NullValue;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.access.trx.node.json.objectvalue.ObjectRecordValue;
import io.sirix.access.trx.node.json.objectvalue.ObjectValue;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.axis.DescendantAxis;
import io.sirix.node.NodeKind;
import io.sirix.service.json.shredder.JsonShredder;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.List;
import java.util.function.BooleanSupplier;

/**
 * Random edits of a JSON document through the public writer, for the properties of JAPI-306.
 *
 * <p>
 * Every edit names its records by a position in document order and takes the first record from
 * there on that fits; an edit that no record fits is left out. Any list of edits is therefore
 * legal, so a failing one shrinks to a short one.
 */
public final class JsonRandomEdits {

  public enum Op {
    INSERT, INSERT_SUBTREE, REMOVE, MOVE, REPLACE, RENAME, SET_VALUE, REVERT
  }

  public enum Position {
    FIRST_CHILD, LAST_CHILD, LEFT_SIBLING, RIGHT_SIBLING
  }

  public record Edit(Op op, int target, int anchor, Position position, int value, boolean commit) {
  }

  private static final List<String> NAMES = List.of("a", "b", "c", "d", "e", "insert", "é", "x y");

  private static final List<String> STRINGS = List.of("x", "y", "", "é \"q\" \\", "1");

  /** One value in several spellings and Java classes beside values that differ. */
  private static final List<Number> NUMBERS = List.of(1, 1L, 1.0d, 1.0f, new BigDecimal("1.0"), new BigDecimal("1.00"),
      BigInteger.ONE, new BigDecimal("1E+2"), 100, 100.0d, 0.1d, 0.1f, new BigDecimal("0.10"), 0, -0.0d, -7L,
      Long.MAX_VALUE, new BigInteger("9223372036854775807"), new BigInteger("9223372036854775808"), 2.5e-7d);

  private static final List<String> SUBTREES = List.of("[]", "{}", "[1,\"x\",[true]]",
      "{\"a\":{\"b\":1},\"c\":[2,null]}", "[{\"a\":1.0},{\"a\":null}]", "[[],{}]");

  private JsonRandomEdits() {
    throw new AssertionError("no instances");
  }

  // ------------------------------------------------------------------ generators

  public static Arbitrary<List<Edit>> edits(final int most) {
    final Arbitrary<Integer> number = Arbitraries.integers().between(0, 60);
    return Combinators.combine(
        Arbitraries.of(Op.INSERT, Op.INSERT, Op.INSERT_SUBTREE, Op.REMOVE, Op.MOVE, Op.MOVE, Op.MOVE, Op.REPLACE,
            Op.RENAME, Op.SET_VALUE, Op.SET_VALUE, Op.REVERT),
        number, number, Arbitraries.of(Position.class), number, Arbitraries.of(false, false, true))
                      .as(Edit::new)
                      .list()
                      .ofMinSize(1)
                      .ofMaxSize(most);
  }

  public static Arbitrary<String> documents() {
    return container(2);
  }

  private static Arbitrary<String> container(final int depth) {
    final Arbitrary<String> scalar =
        Arbitraries.of("1", "1.0", "1e2", "0", "\"x\"", "\"y\"", "true", "false", "null", "[]", "{}");
    final Arbitrary<String> value = depth == 0
        ? scalar
        : Arbitraries.oneOf(scalar, Arbitraries.lazy(() -> container(depth - 1)));
    final Arbitrary<String> array = value.list().ofMaxSize(5).map(values -> '[' + String.join(",", values) + ']');
    final Arbitrary<String> object = value.list().ofMaxSize(5).map(values -> {
      final StringBuilder json = new StringBuilder("{");
      for (int i = 0; i < values.size(); i++) {
        json.append(i == 0
            ? "\""
            : ",\"").append(NAMES.get(i)).append("\":").append(values.get(i));
      }
      return json.append('}').toString();
    });
    return Arbitraries.oneOf(array, object);
  }

  // ------------------------------------------------------------------ edits

  /** @return whether some record fitted the edit */
  public static boolean apply(final JsonNodeTrx writer, final Edit edit) {
    return switch (edit.op()) {
      case INSERT -> insert(writer, edit, false);
      case INSERT_SUBTREE -> insert(writer, edit, true);
      case REMOVE -> select(writer, edit.target(), () -> true) && writer.remove() != null;
      case MOVE -> move(writer, edit);
      case REPLACE -> replace(writer, edit);
      case RENAME -> {
        if (!select(writer, edit.target(), () -> isMember(writer.getKind()))) {
          yield false;
        }
        final String name = freeName(writer, writer.getParentKey(), edit.value());
        if (name == null) {
          yield false;
        }
        writer.setObjectKeyName(name);
        yield true;
      }
      case SET_VALUE -> setValue(writer, edit);
      case REVERT -> {
        writer.commit();
        writer.revertTo(1 + edit.value() % writer.getResourceSession().getMostRecentRevisionNumber());
        writer.commit();
        yield true;
      }
    };
  }

  /** Moves to the first record at or behind {@code from}, in document order, that fits. */
  private static boolean select(final JsonNodeTrx writer, final int from, final BooleanSupplier fits) {
    final LongArrayList keys = new LongArrayList();
    writer.moveToDocumentRoot();
    for (final var axis = new DescendantAxis(writer); axis.hasNext();) {
      keys.add(axis.nextLong());
    }
    for (int i = 0; i < keys.size(); i++) {
      writer.moveTo(keys.getLong((from + i) % keys.size()));
      final long key = writer.getNodeKey();
      final boolean fit = fits.getAsBoolean();
      writer.moveTo(key);
      if (fit) {
        return true;
      }
    }
    return false;
  }

  private static boolean isMember(final NodeKind kind) {
    return kind.isFusedAnyNamed();
  }

  private static boolean isObject(final NodeKind kind) {
    return kind == NodeKind.OBJECT || kind == NodeKind.OBJECT_NAMED_OBJECT;
  }

  private static boolean isArray(final NodeKind kind) {
    return kind == NodeKind.ARRAY || kind == NodeKind.OBJECT_NAMED_ARRAY;
  }

  private static boolean isChild(final Position position) {
    return position == Position.FIRST_CHILD || position == Position.LAST_CHILD;
  }

  /** The kind of the container a record at {@code position} of the cursor's record would get. */
  private static NodeKind container(final JsonNodeTrx writer, final Position position) {
    return isChild(position)
        ? writer.getKind()
        : writer.getParentKind();
  }

  private static long containerKey(final JsonNodeTrx writer, final Position position) {
    return isChild(position)
        ? writer.getNodeKey()
        : writer.getParentKey();
  }

  private static boolean hasMember(final JsonNodeTrx writer, final long object, final String name) {
    final long key = writer.getNodeKey();
    writer.moveTo(object);
    boolean found = false;
    for (boolean more = writer.moveToFirstChild(); more && !found; more = writer.moveToRightSibling()) {
      found = writer.getName().getLocalName().equals(name);
    }
    writer.moveTo(key);
    return found;
  }

  private static String freeName(final JsonNodeTrx writer, final long object, final int from) {
    for (int i = 0; i < NAMES.size(); i++) {
      final String name = NAMES.get((from + i) % NAMES.size());
      if (!hasMember(writer, object, name)) {
        return name;
      }
    }
    return null;
  }

  private static boolean insert(final JsonNodeTrx writer, final Edit edit, final boolean subtree) {
    writer.moveToDocumentRoot();
    if (!writer.hasFirstChild()) {
      insertElement(writer, Position.FIRST_CHILD, edit.value(), subtree);
      return true;
    }
    if (!select(writer, edit.anchor(), () -> {
      final NodeKind container = container(writer, edit.position());
      return isObject(container) || isArray(container);
    })) {
      return false;
    }
    if (isArray(container(writer, edit.position()))) {
      insertElement(writer, edit.position(), edit.value(), subtree);
      return true;
    }
    final String name = freeName(writer, containerKey(writer, edit.position()), edit.target());
    if (name == null) {
      return false;
    }
    insertMember(writer, edit.position(), name, value(edit.value(), subtree));
    fill(writer, edit.value(), subtree);
    return true;
  }

  private static void insertMember(final JsonNodeTrx writer, final Position position, final String name,
      final ObjectRecordValue<?> value) {
    switch (position) {
      case FIRST_CHILD -> writer.insertObjectRecordAsFirstChild(name, value);
      case LAST_CHILD -> writer.insertObjectRecordAsLastChild(name, value);
      case LEFT_SIBLING -> writer.insertObjectRecordAsLeftSibling(name, value);
      case RIGHT_SIBLING -> writer.insertObjectRecordAsRightSibling(name, value);
    }
  }

  private static ObjectRecordValue<?> value(final int choice, final boolean container) {
    if (container) {
      return choice % 2 == 0
          ? new ObjectValue()
          : new ArrayValue();
    }
    return switch (choice % 5) {
      case 0 -> new StringValue(STRINGS.get(choice % STRINGS.size()));
      case 1 -> new BooleanValue(choice % 2 == 0);
      case 2 -> new NullValue();
      default -> new NumberValue(NUMBERS.get(choice % NUMBERS.size()));
    };
  }

  /** Gives the container member the cursor stands on one child of its own. */
  private static void fill(final JsonNodeTrx writer, final int choice, final boolean container) {
    if (!container || choice % 3 == 0) {
      return;
    }
    if (isObject(writer.getKind())) {
      writer.insertObjectRecordAsFirstChild("a", value(choice, false));
    } else {
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(SUBTREES.get(choice % SUBTREES.size())),
          JsonNodeTrx.Commit.NO);
    }
  }

  private static void insertElement(final JsonNodeTrx writer, final Position position, final int choice,
      final boolean subtree) {
    if (subtree) {
      final var json = JsonShredder.createStringReader(SUBTREES.get(choice % SUBTREES.size()));
      switch (position) {
        case FIRST_CHILD -> writer.insertSubtreeAsFirstChild(json, JsonNodeTrx.Commit.NO);
        case LAST_CHILD -> writer.insertSubtreeAsLastChild(json, JsonNodeTrx.Commit.NO);
        case LEFT_SIBLING -> writer.insertSubtreeAsLeftSibling(json, JsonNodeTrx.Commit.NO);
        case RIGHT_SIBLING -> writer.insertSubtreeAsRightSibling(json, JsonNodeTrx.Commit.NO);
      }
      return;
    }
    switch (value(choice, false)) {
      case StringValue string -> {
        switch (position) {
          case FIRST_CHILD -> writer.insertStringValueAsFirstChild(string.getValue());
          case LAST_CHILD -> writer.insertStringValueAsLastChild(string.getValue());
          case LEFT_SIBLING -> writer.insertStringValueAsLeftSibling(string.getValue());
          case RIGHT_SIBLING -> writer.insertStringValueAsRightSibling(string.getValue());
        }
      }
      case BooleanValue bool -> {
        switch (position) {
          case FIRST_CHILD -> writer.insertBooleanValueAsFirstChild(bool.getValue());
          case LAST_CHILD -> writer.insertBooleanValueAsLastChild(bool.getValue());
          case LEFT_SIBLING -> writer.insertBooleanValueAsLeftSibling(bool.getValue());
          case RIGHT_SIBLING -> writer.insertBooleanValueAsRightSibling(bool.getValue());
        }
      }
      case NumberValue number -> {
        switch (position) {
          case FIRST_CHILD -> writer.insertNumberValueAsFirstChild(number.getValue());
          case LAST_CHILD -> writer.insertNumberValueAsLastChild(number.getValue());
          case LEFT_SIBLING -> writer.insertNumberValueAsLeftSibling(number.getValue());
          case RIGHT_SIBLING -> writer.insertNumberValueAsRightSibling(number.getValue());
        }
      }
      default -> {
        switch (position) {
          case FIRST_CHILD -> writer.insertNullValueAsFirstChild();
          case LAST_CHILD -> writer.insertNullValueAsLastChild();
          case LEFT_SIBLING -> writer.insertNullValueAsLeftSibling();
          case RIGHT_SIBLING -> writer.insertNullValueAsRightSibling();
        }
      }
    }
  }

  private static boolean move(final JsonNodeTrx writer, final Edit edit) {
    if (!select(writer, edit.target(), () -> writer.getParentKind() != NodeKind.JSON_DOCUMENT)) {
      return false;
    }
    final long moved = writer.getNodeKey();
    final long parent = writer.getParentKey();
    final boolean member = isMember(writer.getKind());
    final String name = member
        ? writer.getName().getLocalName()
        : null;
    if (!select(writer, edit.anchor(), () -> {
      final NodeKind container = container(writer, edit.position());
      final long key = containerKey(writer, edit.position());
      return (member
          ? isObject(container) && (key == parent || !hasMember(writer, key, name))
          : isArray(container)) && !isInSubtree(writer, moved);
    })) {
      return false;
    }
    switch (edit.position()) {
      case FIRST_CHILD -> writer.moveSubtreeToFirstChild(moved);
      case LAST_CHILD -> {
        if (!writer.hasFirstChild()) {
          writer.moveSubtreeToFirstChild(moved);
        } else {
          writer.moveToLastChild();
          if (writer.getNodeKey() == moved) {
            return false;
          }
          writer.moveSubtreeToRightSibling(moved);
        }
      }
      case LEFT_SIBLING -> writer.moveSubtreeToLeftSibling(moved);
      case RIGHT_SIBLING -> writer.moveSubtreeToRightSibling(moved);
    }
    return true;
  }

  private static boolean isInSubtree(final JsonNodeTrx writer, final long root) {
    boolean more = true;
    while (more) {
      if (writer.getNodeKey() == root) {
        return true;
      }
      more = writer.hasParent() && writer.moveToParent();
    }
    return false;
  }

  private static boolean replace(final JsonNodeTrx writer, final Edit edit) {
    if (!select(writer, edit.target(), () -> true)) {
      return false;
    }
    final boolean container = edit.anchor() % 3 == 0;
    if (isMember(writer.getKind())) {
      writer.replaceObjectRecordValue(value(edit.value(), container));
      fill(writer, edit.value(), container);
      return true;
    }
    final boolean first = !writer.hasLeftSibling();
    final long anchor = first
        ? writer.getParentKey()
        : writer.getLeftSiblingKey();
    writer.remove();
    writer.moveTo(anchor);
    insertElement(writer, first
        ? Position.FIRST_CHILD
        : Position.RIGHT_SIBLING, edit.value(), container);
    return true;
  }

  private static boolean setValue(final JsonNodeTrx writer, final Edit edit) {
    if (!select(writer, edit.target(), () -> switch (writer.getKind()) {
      case STRING_VALUE, OBJECT_NAMED_STRING, NUMBER_VALUE, OBJECT_NAMED_NUMBER, BOOLEAN_VALUE, OBJECT_NAMED_BOOLEAN ->
        true;
      default -> false;
    })) {
      return false;
    }
    switch (writer.getKind()) {
      case STRING_VALUE, OBJECT_NAMED_STRING -> writer.setStringValue(STRINGS.get(edit.value() % STRINGS.size()));
      case NUMBER_VALUE, OBJECT_NAMED_NUMBER -> writer.setNumberValue(NUMBERS.get(edit.value() % NUMBERS.size()));
      default -> writer.setBooleanValue(edit.value() % 2 == 0);
    }
    return true;
  }
}
