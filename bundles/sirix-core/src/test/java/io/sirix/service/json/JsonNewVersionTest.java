package io.sirix.service.json;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.exception.SirixUsageException;
import io.sirix.io.StorageType;
import io.sirix.service.json.serialize.JsonSerializer;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.StringWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * JAPI-118 and JAPI-308 by example. {@code JsonNewVersionPropertyTest} states them for random
 * documents.
 */
@Verifies("JAPI-118")
final class JsonNewVersionTest {

  private static final String ORDER = "{\"id\":1,\"price\":100,\"status\":\"paid\"}";

  @TempDir
  Path directory;

  private Database<JsonResourceSession> database;

  private JsonResourceSession session;

  @BeforeEach
  void open() {
    session = resource("orders", StorageType.FILE_CHANNEL);
    insert(session, ORDER);
  }

  @AfterEach
  void close() {
    session.close();
    database.close();
  }

  @Test
  @Verifies("JAPI-308")
  void theAnswerNamesTheRevisionsAndEachChangedField() {
    assertEquals("""
        {"database":"shop","resource":"orders","old-revision":1,"new-revision":2,"diffs":[\
        {"update":{"nodeKey":3,"path":"/price","type":"number","value":95}},\
        {"update":{"nodeKey":4,"path":"/status","type":"string","value":"shipped"}}]}""",
        JsonNewVersion.store(session, "{\"id\":1,\"price\":95,\"status\":\"shipped\"}"));
    assertEquals(2, session.getMostRecentRevisionNumber());
    assertEquals(ORDER, text(1));
    assertEquals("{\"id\":1,\"price\":95,\"status\":\"shipped\"}", text(2));
  }

  @Test
  void theAnswerIsTheFlatDiffOfTheTwoRevisions() {
    final String answer = JsonNewVersion.store(session, "{\"id\":1,\"items\":[\"pen\",{\"n\":2}]}");
    assertEquals(new BasicJsonDiff("shop").generateDiff(session, 1, 2), answer);
  }

  @Test
  void anEqualDocumentBecomesARevisionWithoutChanges() {
    final String answer = JsonNewVersion.store(session, ORDER);
    assertTrue(answer.endsWith("\"old-revision\":1,\"new-revision\":2,\"diffs\":[]}"), answer);
    assertEquals(2, session.getMostRecentRevisionNumber());
    assertEquals(ORDER, text(2));
  }

  @ParameterizedTest
  @ValueSource(strings = {"", " ", "{", "{\"a\":1", "[1,]", "{\"a\":1}{\"b\":2}", "1 2", "{a:1}", "nope",
      "/tmp/orders.json", "{\"a\":01}", "[1] x", "{\"a\":\"unterminated}", "\u0000", "TRUE", "{\"a\":\"a raw\ttab\"}",
      "[\"\\\"\n\"]", "[\"\u001f\"]", "[1]]"})
  void textThatIsNotOneJsonValueIsRefusedAndLeavesNothing(final String text) throws IOException {
    final List<Path> before = files();
    assertThrows(SirixUsageException.class, () -> JsonNewVersion.store(session, text));
    assertEquals(before, files());
    assertEquals(1, session.getMostRecentRevisionNumber());
    assertEquals(ORDER, text(1));
    assertTrue(session.getNodeTrx().isEmpty());
    JsonNewVersion.store(session, "[]");
    assertEquals("[]", text(2));
  }

  @ParameterizedTest
  @ValueSource(
      strings = {"\n[\t1,\r\n\"a b\"\n]\n", "[\"\\\"\",\n\"\\\\\",\n1]", "{\"a\\n\":\"\\t\"}", "\"text\"", "7", "null"})
  void everyOneJsonValueIsAccepted(final String text) {
    JsonNewVersion.store(session, text);
    assertEquals(JsonParser.parseString(text), JsonParser.parseString(text(2)));
  }

  /** The JSON reader counts the levels itself, so that a hostile text cannot exhaust the stack. */
  @Test
  void aDocumentHasAtMost255Levels() {
    final String deepest = "[".repeat(255) + "]".repeat(255);
    JsonNewVersion.store(session, deepest);
    assertEquals(deepest, text(2));
    final SirixUsageException refusal =
        assertThrows(SirixUsageException.class, () -> JsonNewVersion.store(session, "[" + deepest + "]"));
    assertTrue(refusal.getMessage().contains("255"), refusal::getMessage);
    assertEquals(2, session.getMostRecentRevisionNumber());
    assertTrue(session.getNodeTrx().isEmpty());
  }

  @Test
  void theCallLeavesNoFileBehind() throws IOException {
    JsonNewVersion.store(session, "[1,2,3]");
    assertEquals(List.of(), files().stream().filter(path -> path.toString().contains("import")).toList());
  }

  @Test
  void anOpenWriterOfTheSessionIsNotTouched() {
    try (final var writer = session.beginNodeTrx()) {
      assertThrows(RuntimeException.class, () -> JsonNewVersion.store(session, "[]"));
      assertFalse(writer.isClosed());
      assertEquals(1, session.getMostRecentRevisionNumber());
    }
    JsonNewVersion.store(session, "[]");
    assertEquals("[]", text(2));
  }

  @ParameterizedTest
  @EnumSource(value = StorageType.class, names = {"IN_MEMORY", "FILE_CHANNEL", "MEMORY_MAPPED"})
  void everyStorageTypeKeepsEachVersion(final StorageType storage) {
    try (final var other = resource("other-" + storage, storage)) {
      insert(other, "{\"a\":1}");
      JsonNewVersion.store(other, "{\"a\":2}");
      JsonNewVersion.store(other, "[{\"a\":2}]");
      assertEquals(List.of("{\"a\":1}", "{\"a\":2}", "[{\"a\":2}]"),
          List.of(text(other, 1), text(other, 2), text(other, 3)));
    }
  }

  @Test
  void anEmptyResourceTakesItsFirstDocument() {
    try (final var empty = resource("empty", StorageType.FILE_CHANNEL)) {
      final int before = empty.getMostRecentRevisionNumber();
      JsonNewVersion.store(empty, ORDER);
      assertEquals(before + 1, empty.getMostRecentRevisionNumber());
      assertEquals(ORDER, text(empty, before + 1));
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"\"id\":1,\"price\":100", "\"id\":1,\"price\":100,\"status\":\"paid\"",
      "\"id\":1,\"price\":100,\"to\":{\"city\":\"Bern\"},\"items\":[1,2]"})
  @Verifies("JAPI-308")
  void aChangedFieldOfAnObjectInAnArrayIsOneUpdate(final String order) {
    final String others = "{\"id\":7,\"price\":70},{\"id\":8,\"price\":80}";
    final String before = "[" + others + ",{" + order + "}]";
    JsonNewVersion.store(session, before);
    final long price = keyInElement(2, 2, "price");
    final String after = before.replace("\"price\":100", "\"price\":95");
    final String answer = JsonNewVersion.store(session, after);
    assertEquals(price, keyInElement(3, 2, "price"));
    assertTrue(answer.endsWith("\"diffs\":[{\"update\":{\"nodeKey\":" + price
        + ",\"path\":\"/[2]/price\",\"type\":\"number\",\"value\":95}}]}"), answer);
    assertEquals(after, text(3));
  }

  /** Two orders exchange their prices. Each price stays with its order. */
  @Test
  @Verifies("JAPI-308")
  void fieldsDoNotWanderBetweenTheObjectsOfAnArray() {
    JsonNewVersion.store(session, "[{\"id\":1,\"name\":\"pen\",\"price\":5},{\"id\":2,\"name\":\"ink\",\"price\":7}]");
    final long first = keyInElement(2, 0, "price");
    final long second = keyInElement(2, 1, "price");
    final String after = "[{\"id\":1,\"name\":\"pen\",\"price\":7},{\"id\":2,\"name\":\"ink\",\"price\":5}]";
    JsonNewVersion.store(session, after);
    assertEquals(first, keyInElement(3, 0, "price"));
    assertEquals(second, keyInElement(3, 1, "price"));
    assertEquals(after, text(3));
  }

  @Test
  @Verifies("JAPI-308")
  void aNestedFieldKeepsItsNodeWhenEverythingAroundItChanges() {
    JsonNewVersion.store(session, "{\"to\":{\"city\":\"Bern\",\"zip\":3000}}");
    final long city = key(2, "to", "city");
    JsonNewVersion.store(session, "{\"x\":true,\"to\":{\"y\":null,\"zip\":8000,\"city\":\"Zurich\"}}");
    assertEquals(city, key(3, "to", "city"));
    assertEquals("{\"x\":true,\"to\":{\"y\":null,\"zip\":8000,\"city\":\"Zurich\"}}", text(3));
  }

  @Test
  @Verifies("JAPI-308")
  void theFirstOfTwoFieldsWithTheSameNameIsKept() {
    JsonNewVersion.store(session, "{\"n\":1,\"n\":2}");
    final long first = key(2, "n");
    JsonNewVersion.store(session, "{\"n\":7,\"n\":8,\"n\":9}");
    assertEquals(first, key(3, "n"));
    assertEquals("{\"n\":7,\"n\":8,\"n\":9}", text(3));
  }

  /** An equal value under another parent is a stronger similarity, but not the same field. */
  @ParameterizedTest
  @ValueSource(strings = {"5", "\"text\"", "{\"x\":1,\"y\":2}", "[1,2]"})
  @Verifies("JAPI-308")
  void anEqualFieldElsewhereDoesNotTakeTheIdentity(final String value) {
    final String alone = "{\"a\":" + value + "}";
    JsonNewVersion.store(session, alone);
    final long field = key(2, "a");
    final String copyBefore = "{\"b\":{\"a\":" + value + "},\"a\":" + value + "}";
    JsonNewVersion.store(session, copyBefore);
    assertEquals(field, key(3, "a"));
    assertEquals(copyBefore, text(3));
    JsonNewVersion.store(session, alone);
    assertEquals(field, key(4, "a"));
    assertEquals(alone, text(4));
  }

  @ParameterizedTest
  @ValueSource(strings = {"5", "\"text\"", "{\"x\":1,\"y\":2}", "[1,2]"})
  @Verifies("JAPI-308")
  void anEqualFieldWithASimilarNameDoesNotTakeTheIdentity(final String value) {
    final String alone = "{\"price1\":" + value + "}";
    final String withNeighbour = "{\"price2\":" + value + ",\"price1\":" + value + "}";
    JsonNewVersion.store(session, alone);
    final long field = key(2, "price1");
    JsonNewVersion.store(session, withNeighbour);
    assertEquals(field, key(3, "price1"));
    assertEquals(withNeighbour, text(3));
    JsonNewVersion.store(session, alone);
    assertEquals(field, key(4, "price1"));
    assertEquals(alone, text(4));
  }

  @ParameterizedTest
  @ValueSource(
      strings = {"10,20", "\"first\",\"second\"", "{\"id\":1,\"n\":\"a\"},{\"id\":2,\"n\":\"b\"}", "[1,2],[3,4]"})
  void anUnchangedArrayElementKeepsItsNodeWhenTheOneBeforeItGoes(final String elements) {
    final String both = "{\"list\":[" + elements + "]}";
    JsonNewVersion.store(session, both);
    final String secondText = JsonParser.parseString(both).getAsJsonObject().getAsJsonArray("list").get(1).toString();
    final long second;
    try (var reader = session.beginNodeReadOnlyTrx(2)) {
      reader.moveTo(key(2, "list"));
      reader.moveToLastChild();
      second = reader.getNodeKey();
    }
    JsonNewVersion.store(session, "{\"list\":[" + secondText + "]}");
    try (var reader = session.beginNodeReadOnlyTrx(3)) {
      reader.moveTo(key(3, "list"));
      reader.moveToFirstChild();
      assertEquals(second, reader.getNodeKey());
    }
    assertEquals("{\"list\":[" + secondText + "]}", text(3));
  }

  @Test
  @Verifies("JAPI-308")
  void aFieldOfAnotherJsonTypeIsReplaced() {
    final long price = key(1, "price");
    final String answer = JsonNewVersion.store(session, "{\"id\":1,\"price\":\"100\",\"status\":\"paid\"}");
    assertTrue(key(2, "price") != price);
    assertTrue(answer.contains("\"replace\":{\"oldNodeKey\":" + price), answer);
  }

  @Test
  void eachOfSeveralCallersLearnsItsOwnChange() throws Exception {
    final int callers = 4;
    final int calls = 3;
    final List<Callable<String[]>> work = new ArrayList<>();
    for (int caller = 0; caller < callers; caller++) {
      final int first = 1000 * (caller + 1);
      work.add(() -> {
        final String[] answers = new String[calls];
        for (int i = 0; i < calls; i++) {
          answers[i] = JsonNewVersion.store(session, "{\"price\":" + (first + i) + "}");
        }
        return answers;
      });
    }
    try (final ExecutorService executor = Executors.newFixedThreadPool(callers)) {
      int caller = 0;
      for (final Future<String[]> future : executor.invokeAll(work)) {
        final String[] answers = future.get();
        for (int i = 0; i < calls; i++) {
          final JsonObject answer = JsonParser.parseString(answers[i]).getAsJsonObject();
          final int revision = answer.get("new-revision").getAsInt();
          assertEquals(revision - 1, answer.get("old-revision").getAsInt());
          assertEquals("{\"price\":" + (1000 * (caller + 1) + i) + "}", text(revision));
          assertEquals(new BasicJsonDiff("shop").generateDiff(session, revision - 1, revision), answers[i]);
        }
        caller++;
      }
    }
    assertEquals(1 + callers * calls, session.getMostRecentRevisionNumber());
  }

  @Test
  void missingArgumentsAreRefused() {
    assertThrows(NullPointerException.class, () -> JsonNewVersion.store(null, "1"));
    assertThrows(NullPointerException.class, () -> JsonNewVersion.store(session, null));
    assertEquals(1, session.getMostRecentRevisionNumber());
  }

  private JsonResourceSession resource(final String name, final StorageType storage) {
    if (database == null) {
      final Path path = directory.resolve("shop");
      Databases.createJsonDatabase(new DatabaseConfiguration(path));
      database = Databases.openJsonDatabase(path);
    }
    database.createResource(ResourceConfiguration.newBuilder(name).storageType(storage).build());
    return database.beginResourceSession(name);
  }

  private static void insert(final JsonResourceSession target, final String document) {
    try (final var writer = target.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(document));
    }
  }

  /** The key of the first field with each of these names, from the root down. */
  private long key(final int revision, final String... names) {
    try (final var reader = session.beginNodeReadOnlyTrx(revision)) {
      assertTrue(reader.moveToFirstChild());
      for (final String name : names) {
        assertTrue(reader.moveToFirstChild());
        while (!name.equals(reader.getName().getLocalName())) {
          assertTrue(reader.moveToRightSibling(), name);
        }
      }
      return reader.getNodeKey();
    }
  }

  /** The key of a field of the object at {@code index} of the array that is the document. */
  private long keyInElement(final int revision, final int index, final String name) {
    try (final var reader = session.beginNodeReadOnlyTrx(revision)) {
      assertTrue(reader.moveToFirstChild(), "the array");
      assertTrue(reader.moveToFirstChild(), "its first element");
      for (int i = 0; i < index; i++) {
        assertTrue(reader.moveToRightSibling());
      }
      assertTrue(reader.moveToFirstChild());
      while (!name.equals(reader.getName().getLocalName())) {
        assertTrue(reader.moveToRightSibling(), name);
      }
      return reader.getNodeKey();
    }
  }

  private String text(final int revision) {
    return text(session, revision);
  }

  private static String text(final JsonResourceSession source, final int revision) {
    final StringWriter text = new StringWriter();
    new JsonSerializer.Builder(source, text, revision).build().call();
    return text.toString();
  }

  private List<Path> files() throws IOException {
    try (final Stream<Path> files = Files.walk(directory)) {
      return files.sorted().toList();
    }
  }
}
