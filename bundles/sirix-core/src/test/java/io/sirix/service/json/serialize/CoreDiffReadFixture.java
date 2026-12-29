package io.sirix.service.json.serialize;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonNull;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.google.gson.JsonPrimitive;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.budget.EngineWorkCounters;
import io.sirix.budget.WorkCapture;
import io.sirix.counts.CountModel;
import io.sirix.io.StorageType;
import io.sirix.service.json.shredder.JsonShredder;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.Consumer;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Builds revision histories, calls the core diff-read boundary and inspects both the response and
 * the fixture. Every oracle here walks the stored nodes itself; none of them reads a stored count.
 */
abstract class CoreDiffReadFixture {
  @TempDir
  Path directory;

  Path databasePath() {
    return directory.resolve("db");
  }

  Path operations(final String resource) {
    return databasePath().resolve("resources").resolve(resource).resolve("update-operations");
  }

  /**
   * Shreds {@code initial} as revision one and then applies {@code edits}, which commit whenever they
   * need a further revision. The resource stores descendant counts, as every resource created with
   * the product defaults does (CONF-110); a case whose expectations depend on count availability
   * names its configuration instead.
   */
  void history(final String resource, final HashType hash, final boolean storeChildCount, final String initial,
      final Consumer<JsonNodeTrx> edits) {
    history(resource, hash, true, storeChildCount, false, initial, edits);
  }

  /**
   * As {@link #history(String, HashType, boolean, String, Consumer)}, with a DeweyID in each record.
   */
  void historyWithDeweyIds(final String resource, final HashType hash, final String initial,
      final Consumer<JsonNodeTrx> edits) {
    history(resource, hash, true, true, true, initial, edits);
  }

  /**
   * As {@link #history(String, HashType, boolean, String, Consumer)} on one of CONF-110's legal
   * {@code hashKind}/{@code descendantCounts} pairs.
   */
  void history(final String resource, final CountModel.Settings settings, final boolean storeChildCount,
      final String initial, final Consumer<JsonNodeTrx> edits) {
    history(resource, settings.hashKind, settings.counts, storeChildCount, false, initial, edits);
  }

  /** What a test sets for its resources beside what {@link #history} is given. */
  ResourceConfiguration.Builder configured(final ResourceConfiguration.Builder resource) {
    return resource;
  }

  private void history(final String resource, final HashType hash, final boolean descendantCounts,
      final boolean storeChildCount, final boolean deweyIds, final String initial, final Consumer<JsonNodeTrx> edits) {
    if (!Files.exists(databasePath())) {
      Databases.createJsonDatabase(new DatabaseConfiguration(databasePath()));
    }
    try (var database = Databases.openJsonDatabase(databasePath())) {
      database.createResource(configured(ResourceConfiguration.newBuilder(resource)
                                                              .hashType(hash)
                                                              .descendantCounts(descendantCounts)
                                                              .storeDiffs(true)
                                                              .storageType(StorageType.FILE_CHANNEL)
                                                              .storeChildCount(storeChildCount)
                                                              .useDeweyIDs(deweyIds)).build());
      try (var session = database.beginResourceSession(resource); var writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(initial), JsonNodeTrx.Commit.NO);
        writer.commit();
        edits.accept(writer);
      }
    }
  }

  /** Follows physical child links, independent of the serialized encoding and of key assignment. */
  static long at(final JsonNodeTrx writer, final int... path) {
    writer.moveToDocumentRoot();
    assertTrue(writer.moveToFirstChild());
    for (final int index : path) {
      assertTrue(writer.moveToFirstChild());
      for (int step = 0; step < index; step++) {
        assertTrue(writer.moveToRightSibling());
      }
    }
    return writer.getNodeKey();
  }

  /** The child keys of one node in one revision, in document order. */
  List<Long> childList(final String resource, final int revision, final long key) {
    return inspect(resource, revision, reader -> {
      assertTrue(reader.moveTo(key));
      final List<Long> children = new ArrayList<>();
      if (reader.moveToFirstChild()) {
        do {
          children.add(reader.getNodeKey());
        } while (reader.moveToRightSibling());
      }
      return List.copyOf(children);
    });
  }

  /** Every key strictly below one node in one revision. */
  Set<Long> below(final String resource, final int revision, final long key) {
    final Set<Long> keys = new LinkedHashSet<>();
    for (final long child : childList(resource, revision, key)) {
      keys.add(child);
      keys.addAll(below(resource, revision, child));
    }
    return keys;
  }

  /** The number of records of one subtree, itself included. */
  int subtreeSize(final String resource, final int revision, final long key) {
    return 1 + below(resource, revision, key).size();
  }

  private <T> T inspect(final String resource, final int revision, final Function<JsonNodeReadOnlyTrx, T> query) {
    try (var database = Databases.openJsonDatabase(databasePath());
        var session = database.beginResourceSession(resource);
        var reader = session.beginNodeReadOnlyTrx(revision)) {
      return query.apply(reader);
    }
  }

  /** The recorded {@code diffs} arrays of every commit of the span, in revision order. */
  List<JsonArray> steps(final String resource, final int oldRevision, final int newRevision) {
    final List<JsonArray> composed = new ArrayList<>();
    for (int revision = oldRevision; revision < newRevision; revision++) {
      final Path file = operations(resource).resolve("diffFromRev" + revision + "toRev" + (revision + 1) + ".json");
      try {
        final JsonObject recorded =
            JsonParser.parseString(Files.readString(file, StandardCharsets.UTF_8)).getAsJsonObject();
        composed.add(recorded.getAsJsonArray("diffs"));
      } catch (final IOException unreadable) {
        throw new UncheckedIOException(unreadable);
      }
    }
    return composed;
  }

  /**
   * Reconciles the reported purpose partition exactly with independently measured document work.
   */
  WorkCapture.Captured<CoreDiffRead.Response> read(final String resource, final int oldRevision, final int newRevision,
      final CoreDiffRead.Request request) throws Exception {
    try (var database = Databases.openJsonDatabase(databasePath());
        var session = database.beginResourceSession(resource);
        var oldReader = session.beginNodeReadOnlyTrx(oldRevision);
        var newReader = session.beginNodeReadOnlyTrx(newRevision)) {
      final var captured =
          WorkCapture.of(EngineWorkCounters.LIFECYCLE_DOCUMENT_VISITS)
                     .call(() -> CoreDiffRead.serialize(oldReader, newReader, "db", resource, request));
      final CoreDiffRead.Observed work = captured.result().work();
      assertAccounting(work, captured.work().of(EngineWorkCounters.LIFECYCLE_DOCUMENT_VISITS));
      assertSides(work, oldRevision, newRevision);
      captured.work().assertAtLeast(EngineWorkCounters.LIFECYCLE_DOCUMENT_VISITS, 1, "inactive record counter");
      return captured;
    }
  }

  static void assertAccounting(final CoreDiffRead.Observed work, final long enginePositionings) {
    assertEquals(enginePositionings, work.reads(), "observer total must equal every engine document positioning");
    assertEquals(0, work.unattributed(), "every positioning carries its real purpose");
    long attributed = 0;
    for (final Map.Entry<CoreDiffRead.Purpose, Map<Long, Long>> purpose : work.byPurpose().entrySet()) {
      for (final Map.Entry<Long, Long> counted : purpose.getValue().entrySet()) {
        assertTrue(counted.getValue() > 0, "invalid " + purpose.getKey() + " counter for " + counted.getKey());
        attributed += counted.getValue();
      }
    }
    assertEquals(work.reads(), attributed, "the purposes partition every record read");
  }

  /**
   * Every attributed positioning names the revision it read, and only the two compared revisions are
   * read: a record read is one positioning of a cursor on a document record of either revision.
   */
  static void assertSides(final CoreDiffRead.Observed work, final int oldRevision, final int newRevision) {
    long qualified = 0;
    for (final Map.Entry<Integer, Map<CoreDiffRead.Purpose, Map<Long, Long>>> side : work.byRevisionAndPurpose()
                                                                                         .entrySet()) {
      assertTrue(side.getKey() == oldRevision || side.getKey() == newRevision,
          "a record read positions a cursor on one of the two compared revisions, was " + side.getKey());
      for (final Map<Long, Long> counts : side.getValue().values()) {
        for (final long count : counts.values()) {
          qualified += count;
        }
      }
    }
    long attributed = 0;
    for (final Map<Long, Long> counts : work.byPurpose().values()) {
      for (final long count : counts.values()) {
        attributed += count;
      }
    }
    assertEquals(attributed, qualified, "every attributed positioning must name the revision it read");
  }

  /**
   * REST-309 clause 3 on each required direct list separately: a side whose whole length another
   * purpose already obtained contributes nothing to {@code C}, and a side that still needs its own
   * count-only traversal pays at most its own length for it.
   */
  static void assertPerSideRecovery(final CoreDiffRead.Observed work, final int oldRevision, final int newRevision,
      final List<Long> oldDirect, final List<Long> newDirect) {
    assertPerSide(work, oldRevision, oldDirect);
    assertPerSide(work, newRevision, newDirect);
  }

  private static void assertPerSide(final CoreDiffRead.Observed work, final int revision, final List<Long> direct) {
    final long recovered = work.positionsOn(revision, CoreDiffRead.Purpose.CHILD_COUNT_RECOVERY, Set.copyOf(direct));
    if (work.lengthObtainedWithoutRecovery(revision, direct)) {
      assertEquals(0, recovered,
          "REST-309 clause 3: revision " + revision + " must reuse the length its other work obtained");
    } else {
      assertTrue(recovered <= direct.size(), "REST-309 clause 3: revision " + revision
          + " recovery document positionings=" + recovered + " limit=" + direct.size());
    }
  }

  static void assertRecovery(final Map<Long, Long> recovery, final List<Long> oldDirect, final List<Long> newDirect) {
    final Set<Long> direct = new LinkedHashSet<>(oldDirect);
    direct.addAll(newDirect);
    long recovered = 0;
    for (final long key : direct) {
      recovered += recovery.getOrDefault(key, 0L);
    }
    final long limit = (long) oldDirect.size() + newDirect.size();
    assertTrue(recovered <= limit,
        "REST-309 clause 3: aggregate recovery document positionings=" + recovered + " limit=" + limit);
  }

  /**
   * Serializes one request that may be cancelled and leaves the readers to be closed here, as the
   * boundary requires of its caller. The attempt reports the bytes written, the work and the throw.
   */
  WorkCapture.Captured<CoreDiffRead.Attempt> attempt(final String resource, final int oldRevision,
      final int newRevision, final CoreDiffRead.Request request) throws Exception {
    try (var database = Databases.openJsonDatabase(databasePath());
        var session = database.beginResourceSession(resource);
        var oldReader = session.beginNodeReadOnlyTrx(oldRevision);
        var newReader = session.beginNodeReadOnlyTrx(newRevision)) {
      final var captured = WorkCapture.of(EngineWorkCounters.LIFECYCLE_DOCUMENT_VISITS)
                                      .call(() -> CoreDiffRead.attempt(oldReader, newReader, "db", resource, request));
      assertAccounting(captured.result().response().work(),
          captured.work().of(EngineWorkCounters.LIFECYCLE_DOCUMENT_VISITS));
      assertSides(captured.result().response().work(), oldRevision, newRevision);
      // The caller owns both readers: a cancelled call leaves them usable until it closes them.
      assertTrue(oldReader.moveToDocumentRoot());
      assertTrue(newReader.moveToDocumentRoot());
      return captured;
    }
  }

  /** Every file of the database by relative path, for the "wrote no file" rule of REST-310. */
  Set<String> fileNames() {
    final Set<String> names = new TreeSet<>();
    try (var paths = Files.walk(databasePath())) {
      paths.filter(Files::isRegularFile).forEach(file -> names.add(databasePath().relativize(file).toString()));
    } catch (final IOException unreadable) {
      throw new UncheckedIOException(unreadable);
    }
    return names;
  }

  /** The recorded update-operations files of one resource, by name, with their contents. */
  Map<String, String> recorded(final String resource) {
    final Map<String, String> contents = new TreeMap<>();
    if (!Files.exists(operations(resource))) {
      return contents;
    }
    try (var paths = Files.list(operations(resource))) {
      paths.filter(Files::isRegularFile).forEach(file -> {
        try {
          contents.put(file.getFileName().toString(), Files.readString(file, StandardCharsets.UTF_8));
        } catch (final IOException unreadable) {
          throw new UncheckedIOException(unreadable);
        }
      });
    } catch (final IOException unreadable) {
      throw new UncheckedIOException(unreadable);
    }
    return contents;
  }

  static JsonObject meta(final JsonObject record) {
    return record.getAsJsonObject("metadata");
  }

  static JsonObject diff(final JsonObject response) {
    return response.getAsJsonObject("diff");
  }

  static long key(final JsonObject record) {
    final BigDecimal key = numeric(meta(record).get("nodeKey"), "nodeKey");
    assertTrue(key.stripTrailingZeros().scale() <= 0, "nodeKey must be integral: " + key);
    return assertDoesNotThrow(key::longValueExact, "nodeKey must fit a long");
  }

  static String change(final JsonObject record) {
    return meta(record).get("change").getAsString();
  }

  static List<JsonObject> children(final JsonObject record) {
    final JsonElement value = record.get("value");
    if (value == null || !value.isJsonArray()) {
      return List.of();
    }
    final List<JsonObject> records = new ArrayList<>();
    for (final JsonElement element : value.getAsJsonArray()) {
      records.add(element.getAsJsonObject());
    }
    return List.copyOf(records);
  }

  static List<Long> keys(final List<JsonObject> records) {
    return records.stream().map(CoreDiffReadFixture::key).toList();
  }

  static List<String> changes(final List<JsonObject> records) {
    return records.stream().map(CoreDiffReadFixture::change).toList();
  }

  static JsonObject counts(final int inserted, final int updated, final int deleted, final int replaced) {
    final JsonObject expected = new JsonObject();
    expected.addProperty("inserted", inserted);
    expected.addProperty("updated", updated);
    expected.addProperty("deleted", deleted);
    expected.addProperty("replaced", replaced);
    return expected;
  }

  static JsonObject childRange(final long first, final String firstSide, final long last, final String lastSide) {
    final JsonObject expected = new JsonObject();
    expected.addProperty("firstChildKey", first);
    expected.addProperty("firstChildSide", firstSide);
    expected.addProperty("lastChildKey", last);
    expected.addProperty("lastChildSide", lastSide);
    return expected;
  }

  /** Asserts the named fields, each given as a name followed by its expected value. */
  static void assertFields(final JsonObject object, final Object... nameThenValue) {
    assertEquals(0, nameThenValue.length % 2, "every field needs its expected value");
    for (int index = 0; index < nameThenValue.length; index += 2) {
      final String name = (String) nameThenValue[index];
      final Object expected = nameThenValue[index + 1];
      assertTrue(object.has(name), "missing " + name + " in " + object);
      final JsonElement actual = object.get(name);
      switch (expected) {
        case null -> assertEquals(JsonNull.INSTANCE, actual, name);
        case Number number -> {
          assertNumber(new BigDecimal(number.toString()), actual, name);
        }
        case Boolean flag -> assertEquals(new JsonPrimitive(flag), actual, name);
        case String text -> assertEquals(new JsonPrimitive(text), actual, name);
        case JsonElement element -> assertJson(element, actual, name);
        default -> assertEquals(expected, actual, name);
      }
    }
  }

  private static BigDecimal numeric(final JsonElement actual, final String name) {
    assertTrue(actual != null && actual.isJsonPrimitive() && actual.getAsJsonPrimitive().isNumber(),
        name + " must be a number: " + actual);
    return actual.getAsBigDecimal();
  }

  private static void assertNumber(final BigDecimal expected, final JsonElement actual, final String name) {
    final BigDecimal number = numeric(actual, name);
    if (expected.stripTrailingZeros().scale() <= 0) {
      assertTrue(number.stripTrailingZeros().scale() <= 0, name + " must be integral: " + actual);
    }
    assertEquals(0, expected.compareTo(number), name);
  }

  private static void assertJson(final JsonElement expected, final JsonElement actual, final String name) {
    if (expected.isJsonPrimitive() && expected.getAsJsonPrimitive().isNumber()) {
      assertNumber(expected.getAsBigDecimal(), actual, name);
    } else if (expected.isJsonObject()) {
      assertTrue(actual.isJsonObject(), name);
      assertEquals(expected.getAsJsonObject().keySet(), actual.getAsJsonObject().keySet(), name);
      for (final Map.Entry<String, JsonElement> field : expected.getAsJsonObject().entrySet()) {
        assertJson(field.getValue(), actual.getAsJsonObject().get(field.getKey()), name + "." + field.getKey());
      }
    } else {
      assertEquals(expected, actual, name);
    }
  }

  static void assertAbsent(final JsonObject object, final String... names) {
    for (final String name : names) {
      assertFalse(object.has(name), name + " in " + object);
    }
  }

  static void assertUntouched(final CoreDiffRead.Observed work, final Collection<Long> keys, final String message) {
    assertEquals(0, work.positionsOn(keys), message);
  }
}
