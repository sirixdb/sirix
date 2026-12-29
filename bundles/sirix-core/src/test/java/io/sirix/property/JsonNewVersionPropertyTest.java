package io.sirix.property;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonNull;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.google.gson.JsonPrimitive;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.node.NodeKind;
import io.sirix.service.json.JsonNewVersion;
import io.sirix.service.json.serialize.JsonSerializer;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import io.sirix.utils.SirixFiles;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;

import java.io.IOException;
import java.io.StringWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Random documents stored one after the other as new versions of one resource. The model is the
 * list of parsed documents; it knows neither node keys nor the matching.
 *
 * <ul>
 * <li>Each call commits one revision, and that revision is the document, member order
 * included.</li>
 * <li>Every earlier version stays readable, also after the database was closed and opened.</li>
 * <li>The difference is empty exactly when the two documents are the same text.</li>
 * <li>The nodes JAPI-308 calls kept have the same key; a kept value that differs is one update, if
 * the member did not move among its siblings.</li>
 * </ul>
 */
class JsonNewVersionPropertyTest {

  private static final String RESOURCE = "resource";

  /** Few names and few values, so that versions overlap, move and repeat things. */
  @Provide
  Arbitrary<List<JsonElement>> versions() {
    final Arbitrary<JsonElement> scalar =
        Arbitraries.oneOf(Arbitraries.integers().between(-2, 12).map(JsonPrimitive::new),
            Arbitraries.of("", "paid", "paid late", "shipped", "a longer text of several words")
                       .map(JsonPrimitive::new),
            Arbitraries.of(true, false).map(JsonPrimitive::new), Arbitraries.just(JsonNull.INSTANCE),
            Arbitraries.of("0.5", "12345678901234567890", "1.25").map(JsonParser::parseString));
    return Arbitraries.<JsonElement>lazyOf(() -> scalar, () -> scalar, this::objects, this::objects,
        () -> array(scalar)).list().ofMinSize(2).ofMaxSize(5);
  }

  private Arbitrary<JsonElement> objects() {
    return object(2);
  }

  private static Arbitrary<JsonElement> object(final int depth) {
    final Arbitrary<JsonElement> scalar =
        Arbitraries.oneOf(Arbitraries.integers().between(0, 9).map(JsonPrimitive::new),
            Arbitraries.of("x", "yes", "yes please").map(JsonPrimitive::new),
            Arbitraries.of(true, false).map(JsonPrimitive::new), Arbitraries.just(JsonNull.INSTANCE));
    final Arbitrary<JsonElement> value = depth == 0
        ? scalar
        : Arbitraries.oneOf(scalar, scalar, object(depth - 1), array(object(depth - 1)), array(scalar));
    return Arbitraries.maps(Arbitraries.of("a", "b", "c", "d", "e"), value).ofMaxSize(5).map(members -> {
      final JsonObject object = new JsonObject();
      members.forEach(object::add);
      return object;
    });
  }

  private static Arbitrary<JsonElement> array(final Arbitrary<JsonElement> element) {
    return element.list().ofMaxSize(4).map(elements -> {
      final JsonArray array = new JsonArray();
      elements.forEach(array::add);
      return array;
    });
  }

  @Property(tries = 200)
  @Verifies("JAPI-118")
  @Verifies("JAPI-308")
  void everyVersionIsStoredAndFieldsKeepTheirNodes(@ForAll("versions") final List<JsonElement> versions,
      @ForAll final VersioningType versioning) throws IOException {
    final Path directory = Files.createTempDirectory("new-version");
    final Path path = directory.resolve("database");
    try {
      Databases.createJsonDatabase(new DatabaseConfiguration(path));
      try (final var database = Databases.openJsonDatabase(path)) {
        database.createResource(ResourceConfiguration.newBuilder(RESOURCE).versioningApproach(versioning).build());
        try (final var session = database.beginResourceSession(RESOURCE)) {
          JsonNewVersion.store(session, versions.getFirst().toString());
          assertEquals(1, session.getMostRecentRevisionNumber());
          for (int i = 1; i < versions.size(); i++) {
            final String answer = JsonNewVersion.store(session, versions.get(i).toString());
            assertEquals(i + 1, session.getMostRecentRevisionNumber());
            checkAnswer(session, versions, i, JsonParser.parseString(answer).getAsJsonObject());
          }
          checkContents(session, versions);
        }
      }
      try (final var database = Databases.openJsonDatabase(path);
          final var session = database.beginResourceSession(RESOURCE)) {
        checkContents(session, versions);
      }
    } finally {
      SirixFiles.recursiveRemove(directory);
    }
  }

  private static void checkContents(final JsonResourceSession session, final List<JsonElement> versions) {
    for (int i = 0; i < versions.size(); i++) {
      final StringWriter text = new StringWriter();
      new JsonSerializer.Builder(session, text, i + 1).build().call();
      assertEquals(versions.get(i).toString(), text.toString(), "revision " + (i + 1));
    }
  }

  private static void checkAnswer(final JsonResourceSession session, final List<JsonElement> versions, final int index,
      final JsonObject answer) {
    assertEquals(index, answer.get("old-revision").getAsInt());
    assertEquals(index + 1, answer.get("new-revision").getAsInt());
    final JsonElement before = versions.get(index - 1);
    final JsonElement after = versions.get(index);
    final JsonArray operations = answer.getAsJsonArray("diffs");
    assertEquals(before.toString().equals(after.toString()), operations.isEmpty(), answer::toString);

    final Map<Long, Integer> updates = new HashMap<>();
    final Set<Long> ended = new HashSet<>();
    for (final JsonElement operation : operations) {
      final Map.Entry<String, JsonElement> entry = operation.getAsJsonObject().entrySet().iterator().next();
      final JsonObject details = entry.getValue().getAsJsonObject();
      switch (entry.getKey()) {
        case "update" -> updates.merge(details.get("nodeKey").getAsLong(), 1, Integer::sum);
        case "replace" -> ended.add(details.get("oldNodeKey").getAsLong());
        case "delete" -> ended.add(details.get("nodeKey").getAsLong());
        case "insert" -> {
        }
        default -> throw new AssertionError("unknown operation " + operation);
      }
    }
    try (final var old = session.beginNodeReadOnlyTrx(index); final var now = session.beginNodeReadOnlyTrx(index + 1)) {
      assertTrue(old.moveToFirstChild() && now.moveToFirstChild());
      if (before.isJsonObject() && after.isJsonObject() || before.isJsonArray() && after.isJsonArray()) {
        assertEquals(old.getNodeKey(), now.getNodeKey(), "the root is kept");
      }
      if (before.isJsonObject() && after.isJsonObject()) {
        checkKeptMembers(old, now, before.getAsJsonObject(), after.getAsJsonObject(), updates, ended, false);
      }
      checkMembersOfEveryKeptObject(old, now);
    }
  }

  /**
   * The same rule for objects the model cannot name, those in arrays: what is kept, keeps its
   * members.
   */
  private static void checkMembersOfEveryKeptObject(final JsonNodeReadOnlyTrx old, final JsonNodeReadOnlyTrx now) {
    for (long key = 1; key <= old.getMaxNodeKey(); key++) {
      if (!old.moveTo(key) || !now.moveTo(key) || !isObject(old) || !isObject(now)) {
        continue;
      }
      final Map<String, Long> oldKeys = members(old);
      final Map<String, Long> newKeys = members(now);
      for (final Map.Entry<String, Long> member : oldKeys.entrySet()) {
        final Long newKey = newKeys.get(member.getKey());
        if (newKey != null && old.moveTo(member.getValue()) && now.moveTo(newKey) && old.getKind() == now.getKind()) {
          assertEquals(member.getValue(), newKey, "member " + member.getKey() + " of the object " + key);
        }
      }
    }
  }

  private static boolean isObject(final JsonNodeReadOnlyTrx reader) {
    return reader.getKind() == NodeKind.OBJECT || reader.getKind() == NodeKind.OBJECT_NAMED_OBJECT;
  }

  /**
   * Both transactions stand on the objects {@code before} and {@code after}. {@code moved} says that
   * one of the objects around them moved among its siblings.
   */
  private static void checkKeptMembers(final JsonNodeReadOnlyTrx old, final JsonNodeReadOnlyTrx now,
      final JsonObject before, final JsonObject after, final Map<Long, Integer> updates, final Set<Long> ended,
      final boolean moved) {
    final Map<String, Long> oldKeys = members(old);
    final Map<String, Long> newKeys = members(now);
    for (final Map.Entry<String, JsonElement> member : before.entrySet()) {
      final JsonElement oldValue = member.getValue();
      final JsonElement newValue = after.get(member.getKey());
      if (newValue == null || !type(oldValue).equals(type(newValue))) {
        continue;
      }
      final long key = oldKeys.get(member.getKey());
      assertEquals(key, newKeys.get(member.getKey()), () -> member.getKey() + " in " + before + " -> " + after);
      if (oldValue.isJsonPrimitive()) {
        // JAPI-306: a node that also moved among its siblings is a delete and an insert, content included.
        final int expected = oldValue.equals(newValue) || moved || ended.contains(key)
            ? 0
            : 1;
        assertEquals(expected, updates.getOrDefault(key, 0), () -> member.getKey() + " in " + before + " -> " + after);
        if (List.copyOf(before.keySet()).equals(List.copyOf(after.keySet()))) {
          assertFalse(ended.contains(key), () -> member.getKey() + " did not move in " + before + " -> " + after);
        }
      } else if (oldValue.isJsonObject()) {
        old.moveTo(key);
        now.moveTo(key);
        checkKeptMembers(old, now, oldValue.getAsJsonObject(), newValue.getAsJsonObject(), updates, ended,
            moved || ended.contains(key));
      }
    }
  }

  private static Map<String, Long> members(final JsonNodeReadOnlyTrx reader) {
    final Map<String, Long> keys = new HashMap<>();
    if (reader.moveToFirstChild()) {
      do {
        keys.put(reader.getName().getLocalName(), reader.getNodeKey());
      } while (reader.moveToRightSibling());
    }
    return keys;
  }

  private static String type(final JsonElement value) {
    if (value.isJsonPrimitive()) {
      final JsonPrimitive primitive = value.getAsJsonPrimitive();
      return primitive.isString()
          ? "string"
          : primitive.isBoolean()
              ? "boolean"
              : "number";
    }
    return value.isJsonObject()
        ? "object"
        : value.isJsonArray()
            ? "array"
            : "null";
  }
}
