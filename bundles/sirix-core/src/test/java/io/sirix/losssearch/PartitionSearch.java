package io.sirix.losssearch;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.google.gson.JsonPrimitive;
import io.brackit.query.jdm.Type;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.IndexType;
import io.sirix.index.cas.CASFilter;
import io.sirix.index.redblacktree.keyvalue.NodeReferences;
import io.sirix.service.json.serialize.JsonSerializer;
import io.sirix.service.json.shredder.JsonPartitioner;
import io.sirix.service.json.shredder.JsonPartitioner.Format;
import io.sirix.service.json.shredder.JsonPartitioner.Plan;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.json.shredder.ParallelJsonShredder;
import io.sirix.settings.StringCompressionType;
import io.sirix.settings.VersioningType;

import java.io.StringWriter;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.stream.IntStream;

/**
 * Random files of records that are cut into partitions and imported by several writers at once. The
 * parts, read one after the other, have to hold every record of the file in its order, in the newest
 * and in the first finished revision, and the index that the hook before the last commit makes has to
 * name every record. Then a writer goes on in each part.
 *
 * <p>
 * Arguments: a directory for the stores and the seeds.
 * </p>
 */
public final class PartitionSearch {
  private static final String[] TEXTS = {"", "a", "a,b],[c{}\"d\\e", "\u65e5\u672c\u8a9e\ud83d\ude00", "\n\t\r", "\u0001\u001f",
      "]}", "[{", "\\", "\"", "\\\"", "\u2028", "x".repeat(300), "\u00e4".repeat(5_000), "{\"id\":1}\n{\"id\":2}"};

  private static final String[] NUMBERS =
      {"0", "-1", "7", "2147483648", "-9223372036854775808", "9223372036854775807", "1.5", "-0.25", "1e3", "12345678901234567890"};

  private PartitionSearch() {}

  /**
   * Runs the histories of the seeds; a difference ends the process with 1 after all of them.
   *
   * @param args the directory and the seeds
   */
  public static void main(final String[] args) throws Exception {
    final Path base = Path.of(args[0]);
    boolean failed = false;
    for (int i = 1; i < args.length; i++) {
      final long seed = Long.parseLong(args[i]);
      final Path directory = base.resolve("p" + seed);
      try {
        Files.createDirectories(directory);
        System.out.println("OK partitions " + seed + " " + history(directory, new Random(seed)));
      } catch (final Exception | AssertionError failure) {
        failed = true;
        System.out.println("FAILED partitions " + seed);
        failure.printStackTrace(System.out);
      }
      LossSearch.delete(directory);
    }
    System.exit(failed
        ? 1
        : 0);
  }

  private static String history(final Path directory, final Random random) throws Exception {
    final int count = random.nextInt(8) == 0
        ? random.nextInt(3)
        : 1 + random.nextInt(random.nextBoolean()
            ? 30
            : 600);
    final StringBuilder text = new StringBuilder();
    final int layout = random.nextInt(3);
    if (layout == 1) {
      text.append("{\"meta\":{\"n\":1},\"data\":");
    }
    final String space = random.nextBoolean()
        ? ""
        : " \n\t ";
    final JsonArray expected = new JsonArray();
    if (layout < 2) {
      text.append('[').append(space);
    }
    for (int i = 0; i < count; i++) {
      if (i > 0) {
        text.append(layout < 2
            ? ","
            : random.nextBoolean()
                ? "\n"
                : "\r\n").append(space);
      }
      final int from = text.length();
      record(text, i, random);
      expected.add(JsonParser.parseString(text.substring(from)));
    }
    if (layout < 2) {
      text.append(space).append(']');
    }
    if (layout == 1) {
      text.append('}');
    }
    final Path file = directory.resolve("records.json");
    Files.writeString(file, text, StandardCharsets.UTF_8);

    final int wanted = 1 + random.nextInt(9);
    final Plan plan = JsonPartitioner.plan(file, wanted, layout == 0
        ? random.nextBoolean()
            ? Format.AUTO
            : Format.ARRAY
        : layout == 1
            ? Format.NESTED_ARRAY
            : Format.NEWLINE_DELIMITED, 1L + random.nextInt(400), layout == 1
                ? "data"
                : null);
    final VersioningType versioning = VersioningType.values()[random.nextInt(VersioningType.values().length)];
    final int revisionsToRestore = 1 + random.nextInt(5);
    final boolean history = random.nextBoolean();
    final boolean childCount = random.nextBoolean();
    final boolean fsst = random.nextBoolean();
    final HashType hashes = HashType.values()[random.nextInt(HashType.values().length)];
    final int autoCommit = random.nextInt(3) == 0
        ? 0
        : 20 + random.nextInt(600);
    final AfterCommitState after = autoCommit == 0
        ? AfterCommitState.KEEP_OPEN
        : List.of(AfterCommitState.KEEP_OPEN, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH, AfterCommitState.KEEP_OPEN_ASYNC_COMMIT)
              .get(random.nextInt(3));
    final boolean indexed = random.nextBoolean();
    final Path store = directory.resolve("database");
    Databases.createJsonDatabase(new DatabaseConfiguration(store));
    final List<String> names;
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(store)) {
      names = ParallelJsonShredder.shred(database, IntStream.range(0, plan.readers().size()).mapToObj(i -> "part" + i).toList(),
          plan.readers(),
          name -> ResourceConfiguration.newBuilder(name)
                                       .versioningApproach(versioning)
                                       .maxNumberOfRevisionsToRestore(revisionsToRestore)
                                       .storeNodeHistory(history)
                                       .storeChildCount(childCount)
                                       .hashType(hashes)
                                       .stringCompressionType(fsst
                                           ? StringCompressionType.FSST
                                           : StringCompressionType.NONE)
                                       .build(),
          autoCommit, random.nextInt(5), after, indexed
              ? PartitionSearch::index
              : _ -> {
              });
    }
    final int[] finished = new int[names.size()];
    for (int round = 0; round < 3; round++) {
      Databases.clearGlobalCaches();
      try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(store)) {
        final JsonArray read = new JsonArray();
        for (int part = 0; part < finished.length; part++) {
          try (final JsonResourceSession session = database.beginResourceSession(names.get(part))) {
            if (round == 0) {
              finished[part] = session.getMostRecentRevisionNumber();
            }
            final JsonElement shown = shown(session, finished[part]);
            if (!shown.isJsonArray()) {
              throw new AssertionError("part " + part + " is no array: " + shown.toString().substring(0, 40));
            }
            read.addAll(shown.getAsJsonArray());
            if (indexed) {
              compareIndex(session, finished[part], shown.getAsJsonArray());
            }
            if (round == 1) {
              goOn(session, shown.getAsJsonArray(), indexed, random);
            }
          }
        }
        compare(expected, read, "$");
      }
    }
    return "records " + count + " parts " + finished.length + " " + plan.format() + " " + versioning + " " + after + "/" + autoCommit
        + " indexed " + indexed + " revisions " + finished[0];
  }

  /** A few records more at both ends, and one record less, each in a revision of its own. */
  private static void goOn(final JsonResourceSession session, final JsonArray before, final boolean indexed, final Random random) {
    final JsonArray expected = before.deepCopy();
    try (final JsonNodeTrx w = session.beginNodeTrx()) {
      for (int step = 0; step < 4; step++) {
        final StringBuilder text = new StringBuilder();
        do {
          // A fragment is an array or an object; single values have calls of their own.
          text.setLength(0);
          record(text, 10_000 + step, random);
        } while (text.charAt(0) != '{' && text.charAt(0) != '[');
        final JsonElement added = JsonParser.parseString(text.toString());
        final JsonArray next = new JsonArray();
        w.moveToDocumentRoot();
        w.moveToFirstChild();
        if (step == 2 && !expected.isEmpty()) {
          w.moveToFirstChild();
          w.remove();
          for (int i = 1; i < expected.size(); i++) {
            next.add(expected.get(i));
          }
        } else if (random.nextBoolean()) {
          w.insertSubtreeAsFirstChild(JsonShredder.createStringReader(text.toString()), JsonNodeTrx.Commit.NO);
          next.add(added);
          next.addAll(expected);
        } else {
          w.insertSubtreeAsLastChild(JsonShredder.createStringReader(text.toString()), JsonNodeTrx.Commit.NO);
          next.addAll(expected);
          next.add(added);
        }
        w.commit();
        expected.asList().clear();
        expected.addAll(next);
        compare(expected, shown(session, session.getMostRecentRevisionNumber()), "$ step " + step);
        if (indexed) {
          compareIndex(session, session.getMostRecentRevisionNumber(), expected);
        }
      }
    }
  }

  private static void index(final JsonNodeTrx w) {
    final IndexDef definition =
        IndexDefs.createCASIdxDef(false, Type.STR, Set.of(Story.path("/[]/id", true)), 0, IndexDef.DbType.JSON);
    w.getResourceSession().getWtxIndexController(w.getRevisionNumber()).createIndexes(Set.of(definition), w);
  }

  private static void compareIndex(final JsonResourceSession session, final int revision, final JsonArray records) {
    long named = 0;
    for (final JsonElement record : records) {
      if (record.isJsonObject() && record.getAsJsonObject().has("id")) {
        named++;
      }
    }
    long found = 0;
    try (final JsonNodeReadOnlyTrx r = session.beginNodeReadOnlyTrx(revision)) {
      final var controller = session.getRtxIndexController(revision);
      final IndexDef definition = controller.getIndexes().getIndexDef(0, IndexType.CAS);
      final Iterator<NodeReferences> references = controller.openCASIndex(r.getStorageEngineReader(), definition,
          (CASFilter) null);
      while (references.hasNext()) {
        found += references.next().getNodeKeys().getLongCardinality();
      }
    }
    if (found != named) {
      throw new AssertionError("the index names " + found + " records of " + named + " in revision " + revision);
    }
  }

  private static JsonElement shown(final JsonResourceSession session, final int revision) {
    final StringWriter out = new StringWriter();
    new JsonSerializer.Builder(session, out, revision).build().call();
    return JsonParser.parseString(out.toString());
  }

  private static void record(final StringBuilder out, final int id, final Random random) {
    if (random.nextInt(12) == 0) {
      value(out, 2, random);
      return;
    }
    out.append("{\"id\":\"").append(id).append('"');
    for (int field = random.nextInt(5); field > 0; field--) {
      out.append(',').append(random.nextBoolean()
          ? ""
          : " ").append('"').append("f").append(field).append("\":");
      value(out, 3, random);
    }
    out.append('}');
  }

  private static void value(final StringBuilder out, final int depth, final Random random) {
    switch (random.nextInt(depth > 0
        ? 7
        : 5)) {
      case 0 -> out.append(NUMBERS[random.nextInt(NUMBERS.length)]);
      case 1 -> out.append(random.nextBoolean());
      case 2 -> out.append("null");
      case 3, 4 -> out.append(new JsonPrimitive(TEXTS[random.nextInt(TEXTS.length)]));
      case 5 -> {
        out.append('[');
        for (int i = random.nextInt(4); i > 0; i--) {
          value(out, depth - 1, random);
          out.append(i > 1
              ? ","
              : "");
        }
        out.append(']');
      }
      default -> {
        out.append('{');
        for (int i = random.nextInt(4); i > 0; i--) {
          out.append("\"k").append(i).append("\":");
          value(out, depth - 1, random);
          out.append(i > 1
              ? ","
              : "");
        }
        out.append('}');
      }
    }
  }

  /** Every member in its order, and every number by its value. */
  private static void compare(final JsonElement expected, final JsonElement read, final String at) {
    final boolean same;
    if (expected instanceof final JsonArray array && read instanceof final JsonArray other && array.size() == other.size()) {
      for (int i = 0; i < array.size(); i++) {
        compare(array.get(i), other.get(i), at + "[" + i + "]");
      }
      same = true;
    } else if (expected instanceof final JsonObject object && read instanceof final JsonObject other
        && List.copyOf(object.keySet()).equals(List.copyOf(other.keySet()))) {
      for (final Map.Entry<String, JsonElement> member : object.entrySet()) {
        compare(member.getValue(), other.get(member.getKey()), at + "." + member.getKey());
      }
      same = true;
    } else if (expected.isJsonPrimitive() && read.isJsonPrimitive() && expected.getAsJsonPrimitive().isNumber()
        && read.getAsJsonPrimitive().isNumber()) {
      same = new BigDecimal(expected.getAsString()).compareTo(new BigDecimal(read.getAsString())) == 0;
    } else {
      same = expected.equals(read);
    }
    if (!same) {
      final String given = expected.toString();
      final String got = read.toString();
      throw new AssertionError(at + ": " + given.substring(0, Math.min(150, given.length())) + " <> "
          + got.substring(0, Math.min(150, got.length())));
    }
  }
}
