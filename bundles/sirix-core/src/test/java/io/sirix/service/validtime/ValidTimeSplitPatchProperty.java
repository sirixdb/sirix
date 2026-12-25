package io.sirix.service.validtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import io.sirix.utils.SirixFiles;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.lifecycle.AfterContainer;
import net.jqwik.api.lifecycle.BeforeContainer;
import org.jspecify.annotations.Nullable;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.StringJoiner;

/**
 * Random records and patches against a plain tree. The names come from a small pool, so that most
 * paths lead somewhere.
 */
@Verifies("VTP-203")
final class ValidTimeSplitPatchProperty {
  private static final List<String> NAMES = List.of("a", "b", "");
  private static final List<String> OPERATIONS = List.of("add", "add", "replace", "remove", "test");
  private static final List<String> SCALARS = List.of("1", "1.0", "2", "\"x\"", "\"y\"", "true", "false", "null");
  // jqwik calls open() before the properties; NullAway does not recognize that lifecycle.
  @SuppressWarnings("NullAway.Init")
  private static Path directory;
  @SuppressWarnings("NullAway.Init")
  private static JsonRecords records;

  @BeforeContainer
  static void open() throws IOException {
    directory = Files.createTempDirectory("valid-time-split-patch");
    records = new JsonRecords(directory.resolve("database"), "[]");
  }

  @AfterContainer
  static void close() {
    records.close();
    SirixFiles.recursiveRemove(directory);
  }

  record Operation(String op, List<String> steps, String value) {
    String path() {
      return "/" + String.join("/", steps);
    }

    @Override
    public String toString() {
      return "{\"op\":\"" + op + "\",\"path\":\"" + path() + "\"" + (op.equals("remove")
          ? "}"
          : ",\"value\":" + value + "}");
    }
  }

  private static String value(final Random random, final int depth) {
    final int kind = random.nextInt(depth == 0
        ? 8
        : 14);
    if (kind < 8) {
      return SCALARS.get(kind);
    }
    if (kind < 12) {
      return object(random, depth - 1);
    }
    final StringJoiner array = new StringJoiner(",", "[", "]");
    for (int size = random.nextInt(3); size > 0; size--) {
      array.add(value(random, depth - 1));
    }
    return array.toString();
  }

  private static String object(final Random random, final int depth) {
    final List<String> names = new ArrayList<>(NAMES);
    Collections.shuffle(names, random);
    final StringJoiner object = new StringJoiner(",", "{", "}");
    for (final String name : names.subList(0, random.nextInt(NAMES.size() + 1))) {
      object.add("\"" + name + "\":" + value(random, depth));
    }
    return object.toString();
  }

  private static List<Operation> patch(final Random random) {
    final List<Operation> operations = new ArrayList<>();
    for (int size = 1 + random.nextInt(5); size > 0; size--) {
      final List<String> steps = new ArrayList<>();
      for (int length = 1 + random.nextInt(3); length > 0; length--) {
        steps.add(NAMES.get(random.nextInt(NAMES.size())));
      }
      operations.add(new Operation(OPERATIONS.get(random.nextInt(OPERATIONS.size())), steps, value(random, 2)));
    }
    return operations;
  }

  /** The record as a plain tree, which knows for each operation whether it applies. */
  private static final class Model {
    private final ObjectNode record;
    /** The pointers whose node an operation replaced or removed. */
    private final Set<String> written = new HashSet<>();

    Model(final String text) {
      record = (ObjectNode) StoredJson.parse(text);
    }

    boolean apply(final Operation operation) {
      JsonNode parent = record;
      for (final String step : operation.steps().subList(0, operation.steps().size() - 1)) {
        parent = parent.get(step);
        if (parent == null) {
          return false;
        }
      }
      if (!(parent instanceof final ObjectNode object)) {
        return false;
      }
      final String name = operation.steps().getLast();
      final JsonNode before = object.get(name);
      final JsonNode value = StoredJson.parse(operation.value());
      if (operation.op().equals("test")) {
        return before != null && before.equals(ValidTimeSplitPatchProperty::compareNumbers, value);
      }
      if (before == null && !operation.op().equals("add")) {
        return false;
      }
      if (operation.op().equals("remove")) {
        object.remove(name);
        written.add(operation.path());
      } else if (before == null || !before.toString().equals(value.toString())) {
        object.set(name, value);
        written.add(operation.path());
      }
      return true;
    }

    boolean isUntouched(final String pointer) {
      return written.stream().noneMatch(path -> pointer.equals(path) || pointer.startsWith(path + "/"));
    }
  }

  private static int compareNumbers(final JsonNode one, final JsonNode two) {
    return one.isNumber() && two.isNumber()
        ? one.decimalValue().compareTo(two.decimalValue())
        : one.equals(two)
            ? 0
            : 1;
  }

  @Property(tries = 1000)
  void aPatchDoesWhatItDoesToAPlainTree(@ForAll final long seed) {
    final Random random = new Random(seed);
    final String text = object(random, 3);
    final List<Operation> operations = patch(random);
    final JsonNodeTrx wtx = records.wtx;
    wtx.moveTo(1);
    wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader(text), JsonNodeTrx.Commit.NO);
    final long record = wtx.getNodeKey();
    try {
      final Map<String, Long> keysBefore = new HashMap<>();
      StoredJson.read(wtx, record, "", keysBefore);

      final Model model = new Model(text);
      final Operation refused = firstRefused(model, operations);
      final ValidTimeSplitPatch patch = ValidTimeSplitPatch.forJson(operations.toString());
      if (refused == null) {
        patch.applyTo(wtx, record);
      } else {
        final ValidTimeSplitException refusal =
            assertThrows(ValidTimeSplitException.class, () -> patch.applyTo(wtx, record));
        assertEquals(ValidTimeSplitError.VTP0007, refusal.getCode());
        assertTrue(
            String.valueOf(refusal.getMessage()).contains("operation " + (indexOf(operations, refused) + 1) + " "),
            refusal.getMessage());
      }

      final Map<String, Long> keysAfter = new HashMap<>();
      assertEquals(model.record.toString(), StoredJson.read(wtx, record, "", keysAfter).toString());
      keysAfter.forEach((pointer, key) -> {
        if (model.isUntouched(pointer)) {
          assertEquals(keysBefore.get(pointer), key, pointer);
        }
      });
    } finally {
      wtx.moveTo(record);
      wtx.remove();
    }
  }

  private static @Nullable Operation firstRefused(final Model model, final List<Operation> operations) {
    for (final Operation operation : operations) {
      if (!model.apply(operation)) {
        return operation;
      }
    }
    return null;
  }

  /** By identity, because a patch can hold the same operation twice. */
  private static int indexOf(final List<Operation> operations, final Operation wanted) {
    int index = 0;
    while (operations.get(index) != wanted) {
      index++;
    }
    return index;
  }
}
