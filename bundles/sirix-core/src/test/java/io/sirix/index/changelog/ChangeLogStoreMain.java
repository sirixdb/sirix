package io.sirix.index.changelog;

import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.Path;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.aggregate.TemporalAggregateDeclarations;
import io.sirix.service.json.shredder.JsonShredder;
import it.unimi.dsi.fastutil.longs.LongArrayList;

import java.io.File;
import java.nio.file.Files;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Random;
import java.util.Set;

/**
 * Builds a deterministic store for {@link ChangeLogCensusMain} whose valid times carry real times
 * of day, unlike the whole days of SH1. Resource {@code typed} projects them as timestamps of
 * second precision, resource {@code text} as strings of millisecond precision. Each gets one load,
 * twenty commits of about 320 changed records and five commits that change one number.
 */
public final class ChangeLogStoreMain {
  private static final int COMMITS = 20;
  private static final int UPDATES = 300;
  private static final int REPLACED = 10;
  private static final int SMALL_COMMITS = 5;
  private static final long EPOCH = Instant.parse("2024-01-01T00:00:00Z").toEpochMilli();
  private static final long YEAR = 366L * 86_400_000;

  private ChangeLogStoreMain() {}

  public static void main(final String[] args) {
    if (args.length != 2) {
      throw new IllegalArgumentException("Usage: ChangeLogStoreMain <new-database-directory> <records>");
    }
    final var path = new File(args[0]).toPath();
    if (Files.exists(path)) {
      throw new IllegalArgumentException("Refusing to overwrite " + path);
    }
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      build(database, "typed", true, Integer.parseInt(args[1]));
      build(database, "text", false, Integer.parseInt(args[1]));
    }
  }

  private static void build(final Database<JsonResourceSession> database, final String name, final boolean typed,
      final int count) {
    final Random random = new Random(20261224);
    database.createResource(
        ResourceConfiguration.newBuilder(name).validTimePaths("lo", "hi").storeDiffs(false).build());
    try (JsonResourceSession session = database.beginResourceSession(name);
        JsonNodeTrx writer = session.beginNodeTrx()) {
      final StringBuilder json = new StringBuilder(count * 180).append('[');
      for (int recordIndex = 0; recordIndex < count; recordIndex++) {
        record(json.append(recordIndex == 0
            ? ""
            : ","), random, typed);
      }
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json.append(']').toString()),
          JsonNodeTrx.Commit.NO);
      final Type time = typed
          ? Type.DATI
          : Type.STR;
      final IndexDef projection = IndexDefs.createProjectionIdxDef(Path.parse("/[]", PathParser.Type.JSON),
          List.of(field("sensor"), field("state"), field("reading"), field("hits"), field("active"), field("tags/[]"),
              field("lo"), field("hi")),
          List.of(Type.STR, Type.STR, Type.DBL, Type.LON, Type.BOOL, Type.STR, time, time), 0, IndexDef.DbType.JSON);
      session.getWtxIndexController(writer.getRevisionNumber()).createIndexes(Set.of(projection), writer);
      TemporalAggregateDeclarations.declare(session.getWtxIndexController(writer.getRevisionNumber()), writer, "/[]",
          List.of("state"), List.of("sum(hits)"));
      writer.moveToDocumentRoot();
      writer.moveToFirstChild();
      final long array = writer.getNodeKey();
      final LongArrayList records = new LongArrayList(count);
      for (boolean more = writer.moveToFirstChild(); more; more = writer.moveToRightSibling()) {
        records.add(writer.getNodeKey());
      }
      writer.commit();
      for (int commit = 0; commit < COMMITS; commit++) {
        for (int update = 0; update < UPDATES; update++) {
          final long recordKey = records.getLong(random.nextInt(records.size()));
          number(writer, recordKey, "hits", random.nextInt(10_000));
          if (update % 3 == 0) {
            string(writer, recordKey, "hi", time(EPOCH + YEAR + random.nextLong(YEAR), typed));
          }
          if (update % 10 == 0) {
            string(writer, recordKey, "state", state(random));
          }
        }
        for (int replaced = 0; replaced < REPLACED; replaced++) {
          final int victim = random.nextInt(records.size());
          writer.moveTo(records.getLong(victim));
          writer.remove();
          writer.moveTo(array);
          json.setLength(0);
          record(json, random, typed);
          writer.insertSubtreeAsLastChild(JsonShredder.createStringReader(json.toString()), JsonNodeTrx.Commit.NO);
          records.set(victim, writer.getNodeKey());
        }
        writer.commit();
      }
      for (int commit = 0; commit < SMALL_COMMITS; commit++) {
        number(writer, records.getLong(random.nextInt(records.size())), "hits", 20_000 + commit);
        writer.commit();
      }
    }
  }

  private static void record(final StringBuilder json, final Random random, final boolean typed) {
    final long from = EPOCH + random.nextLong(YEAR);
    json.append("{\"sensor\":\"s-")
        .append(1000 + random.nextInt(500))
        .append("\",\"state\":\"")
        .append(state(random))
        .append("\",\"reading\":")
        .append(random.nextInt(100_000) / 100.0)
        .append(",\"hits\":")
        .append(random.nextInt(10_000))
        .append(",\"active\":")
        .append(random.nextInt(4) != 0)
        .append(",\"tags\":[\"t")
        .append(random.nextInt(20))
        .append("\",\"u")
        .append(random.nextInt(5))
        .append("\"],\"lo\":\"")
        .append(time(from, typed))
        .append("\",\"hi\":\"")
        .append(time(from + 1000 + random.nextLong(YEAR), typed))
        .append("\"}");
  }

  private static String state(final Random random) {
    return List.of("ok", "degraded", "failed", "offline").get(random.nextInt(4));
  }

  private static String time(final long millis, final boolean typed) {
    // An odd millisecond keeps the text at the full 24 characters.
    return typed
        ? Instant.ofEpochMilli(millis).truncatedTo(ChronoUnit.SECONDS).toString()
        : Instant.ofEpochMilli(millis | 1).toString();
  }

  private static void number(final JsonNodeTrx writer, final long recordKey, final String name, final int value) {
    moveToValue(writer, recordKey, name);
    writer.setNumberValue(value);
  }

  private static void string(final JsonNodeTrx writer, final long recordKey, final String name, final String value) {
    moveToValue(writer, recordKey, name);
    writer.setStringValue(value);
  }

  private static void moveToValue(final JsonNodeTrx writer, final long recordKey, final String name) {
    writer.moveTo(recordKey);
    writer.moveToFirstChild();
    while (!name.equals(writer.getName().getLocalName())) {
      if (!writer.moveToRightSibling()) {
        throw new IllegalStateException("No field " + name);
      }
    }
    writer.moveToFirstChild();
  }

  private static Path<QNm> field(final String name) {
    return Path.parse("/[]/" + name, PathParser.Type.JSON);
  }
}
