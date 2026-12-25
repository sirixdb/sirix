/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.benchmark;

import com.google.gson.stream.JsonReader;
import io.brackit.query.Query;
import io.brackit.query.atomic.QNm;
import io.brackit.query.compiler.translator.SequentialPipelineStrategy;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.io.IOUtils;
import io.brackit.query.util.path.PathParser;
import io.brackit.query.util.serialize.StringSerializer;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.projection.ProjectionIndexCatalog;
import io.sirix.index.projection.ProjectionIndexRegistry;
import io.sirix.io.StorageType;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.json.JsonDBCollection;
import io.sirix.query.scan.SirixVectorizedExecutor;
import io.sirix.settings.VersioningType;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.io.Reader;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.stream.Stream;

import static io.brackit.query.util.path.Path.parse;

/**
 * The store, the queries and the commits of {@code projection-forms-timing.sh}: one JSON array of
 * records with a projection over all of their fields, one field for each stored form of an integer
 * column (FMT-240) and for each shape that is a worst case of one. Compiles and runs on the commit
 * before that rule too.
 */
final class ProjectionFormsStore {

  static final String RESOURCE = "records";

  /**
   * Commits of {@link #MANY} records behind the load; the last revision then reads patched groups.
   */
  static final int COMMITS = 24;

  static final int MANY = 200;

  private static final int ROW_GROUP = 1_024;

  private static final long FIRST_SECOND = Instant.parse("2024-01-01T00:00:00Z").getEpochSecond();

  private static final long DAY = 86_400L;

  private static final long[] STATUS = {200, 201, 204, 301, 404, 500, 50_300, 1_000_000_007L};

  /**
   * The fields in document order. The first is the row number; the last two are stored as timestamps,
   * the others as integers.
   */
  static final List<String> FIELDS = List.of("key", // consecutive numbers: plain
      "time", // seconds with a time of day: plain, both searches wasted
      "day", // whole days in seconds: divisor
      "cents", // steps of 100: divisor
      "wide", // steps of 1000 with 28-bit codes: divisor, the widest codes
      "status", // 8 codes: dictionary
      "dict", // 256 values of 51 bits: dictionary, the most entries
      "late", // a 257th value in the last row of a group: plain, the longest wasted search
      "even", // a useless common divisor of 2: plain
      "small", // 0..15: plain, few groups
      "amount", // 20 random bits: plain
      "one", // one value: no codes
      "runs", // 8 codes in runs of 32 rows: dictionary, but the outer codec shrinks the plain form more
      "created", // timestamp with a time of day
      "due"); // timestamp of a whole day

  private static final IndexDef DEFINITION = IndexDefs.createProjectionIdxDef(parse("/[]", PathParser.Type.JSON),
      FIELDS.stream().map(field -> parse("/[]/" + field, PathParser.Type.JSON)).toList(),
      FIELDS.stream()
            .map(field -> field.equals("created") || field.equals("due")
                ? Type.DATI
                : Type.LON)
            .toList(),
      0, IndexDef.DbType.JSON);

  private static final long[] DICTIONARY = new SplittableRandom(256).longs(257).map(value -> value >>> 13).toArray();

  private ProjectionFormsStore() {}

  // ==================== the records ====================

  /**
   * The value of {@code field} in {@code row} after {@code version} changes, independent of all
   * others.
   */
  static long value(final String field, final long row, final long version) {
    // A generator of its own per cell, so that an update is written without knowing the old value.
    final long bits = mix((row << 20) ^ (version << 6) ^ FIELDS.indexOf(field));
    final int inGroup = (int) (row % ROW_GROUP);
    return switch (field) {
      case "key" -> row;
      case "time", "created" -> FIRST_SECOND + 37 * row + bounded(bits, 37);
      case "day", "due" -> FIRST_SECOND + DAY * bounded(bits, 1_000);
      case "cents" -> 100 * bounded(bits, 100_000);
      case "wide" -> 1_000 * (inGroup < 2
          ? inGroup * ((1L << 28) - 1)
          : bounded(bits, 1 << 28));
      case "status" -> STATUS[(int) bounded(bits, STATUS.length)];
      case "dict" -> DICTIONARY[inGroup < 256
          ? inGroup
          : (int) bounded(bits, 256)];
      case "late" -> DICTIONARY[inGroup < 256
          ? inGroup
          : inGroup == ROW_GROUP - 1
              ? 256
              : (int) bounded(bits, 256)];
      case "even" -> 2 * (bits >>> 25);
      case "small" -> bounded(bits, 16);
      case "amount" -> bounded(bits, 1 << 20);
      case "one" -> 7;
      // An update breaks its run, as one status that changes in a sorted table does.
      case "runs" -> STATUS[(int) bounded(version == 0
          ? mix(row >>> 5)
          : bits, STATUS.length)];
      default -> throw new IllegalArgumentException("no field " + field);
    };
  }

  private static long mix(final long seed) {
    long z = seed + 0x9E3779B97F4A7C15L;
    z = (z ^ (z >>> 30)) * 0xBF58476D1CE4E5B9L;
    z = (z ^ (z >>> 27)) * 0x94D049BB133111EBL;
    return z ^ (z >>> 31);
  }

  private static long bounded(final long bits, final int bound) {
    return Math.floorMod(bits, bound);
  }

  private static boolean isTimestamp(final String field) {
    return field.equals("created") || field.equals("due");
  }

  private static String timestamp(final long second) {
    final LocalDateTime time = LocalDateTime.ofEpochSecond(second, 0, ZoneOffset.UTC);
    // ISO_LOCAL_DATE_TIME leaves out zero seconds, so the text is put together from its parts.
    return time.toLocalDate() + "T"
        + String.format("%02d:%02d:%02dZ", time.getHour(), time.getMinute(), time.getSecond());
  }

  /** The array of {@code rows} records as text, generated while it is read. */
  private static final class Records extends Reader {

    private final int rows;
    private final StringBuilder text = new StringBuilder(512);
    private int row;
    private int at;
    private boolean closed;

    Records(final int rows) {
      this.rows = rows;
      text.append('[');
    }

    @Override
    public int read(final char[] target, final int offset, final int length) {
      if (at == text.length()) {
        if (closed) {
          return -1;
        }
        text.setLength(0);
        at = 0;
        if (row == rows) {
          text.append(']');
          closed = true;
        } else {
          append();
        }
      }
      final int count = Math.min(length, text.length() - at);
      text.getChars(at, at + count, target, offset);
      at += count;
      return count;
    }

    private void append() {
      char before = '{';
      if (row > 0) {
        text.append(',');
      }
      for (final String field : FIELDS) {
        final long value = value(field, row, 0);
        text.append(before).append('"').append(field).append("\":");
        if (isTimestamp(field)) {
          text.append('"').append(timestamp(value)).append('"');
        } else {
          text.append(value);
        }
        before = ',';
      }
      text.append('}');
      row++;
    }

    @Override
    public void close() {
      closed = true;
    }
  }

  // ==================== the store ====================

  /** The store of {@code rows} records below {@code root}; built when its marker is missing. */
  static Path locate(final Path root, final int rows) throws IOException {
    final Path store = root.resolve("records-" + rows);
    final Path ready = root.resolve(store.getFileName() + ".ready");
    if (!Files.exists(ready)) {
      delete(store);
      Files.createDirectories(root);
      load(store, rows);
      try (Writer writer = new Writer(store)) {
        for (int commit = 0; commit < COMMITS; commit++) {
          writer.commit("all", MANY);
        }
      }
      dropCaches();
      Files.createFile(ready);
    }
    return store;
  }

  /** Create the database, insert the records, build the projection and commit, as one revision. */
  static void load(final Path store, final int rows) {
    Databases.createJsonDatabase(new DatabaseConfiguration(store));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(store)) {
      // Everything whose default depends on the platform is named.
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                   .versioningApproach(VersioningType.SLIDING_SNAPSHOT)
                                                   .maxNumberOfRevisionsToRestore(3)
                                                   .storageType(StorageType.FILE_CHANNEL)
                                                   .build());
      try (JsonResourceSession session = database.beginResourceSession(RESOURCE);
          JsonNodeTrx wtx = session.beginNodeTrx()) {
        wtx.insertSubtreeAsFirstChild(new JsonReader(new Records(rows)), JsonNodeTrx.Commit.NO);
        session.getWtxIndexController(wtx.getRevisionNumber()).createIndexes(Set.of(DEFINITION), wtx);
        wtx.commit();
      }
    }
  }

  static void dropCaches() {
    ProjectionIndexRegistry.clear();
    ProjectionIndexCatalog.clearCache();
    Databases.clearGlobalCaches();
  }

  static Path copy(final Path store) throws IOException {
    final Path copy = Files.createTempDirectory(store.getParent(), "copy");
    try (Stream<Path> files = Files.walk(store)) {
      for (final Path file : (Iterable<Path>) files::iterator) {
        final Path target = copy.resolve(store.relativize(file).toString());
        if (Files.isDirectory(file)) {
          Files.createDirectories(target);
        } else {
          Files.copy(file, target);
        }
      }
    }
    return copy;
  }

  static void delete(final Path root) throws IOException {
    if (Files.exists(root)) {
      try (Stream<Path> paths = Files.walk(root)) {
        paths.sorted((left, right) -> right.compareTo(left)).forEach(path -> {
          try {
            Files.delete(path);
          } catch (final IOException failure) {
            throw new UncheckedIOException(failure);
          }
        });
      }
    }
  }

  /**
   * Bytes of the resource's data file up to its last byte that is not zero. The file grows by extents
   * filled with zeros, so that its length says nothing about one commit.
   */
  static long dataBytes(final Path store) throws IOException {
    final Path data = store.resolve("resources").resolve(RESOURCE).resolve("data").resolve("sirix.data");
    try (RandomAccessFile file = new RandomAccessFile(data.toFile(), "r")) {
      final byte[] block = new byte[1 << 16];
      long end = file.length();
      while (end > 0) {
        final int length = (int) Math.min(block.length, end);
        file.seek(end - length);
        file.readFully(block, 0, length);
        for (int at = length - 1; at >= 0; at--) {
          if (block[at] != 0) {
            return end - length + at + 1;
          }
        }
        end -= length;
      }
      return 0;
    }
  }

  // ==================== commits ====================

  /** A write transaction that stays open over its commits. */
  static final class Writer implements AutoCloseable {

    private final Database<JsonResourceSession> database;
    private final JsonResourceSession session;
    private final JsonNodeTrx wtx;
    /** Node key of each record. */
    private final long[] records;
    private long version;

    Writer(final Path store) {
      database = Databases.openJsonDatabase(store);
      session = database.beginResourceSession(RESOURCE);
      wtx = session.beginNodeTrx();
      long[] keys = new long[1 << 16];
      int count = 0;
      wtx.moveToDocumentRoot();
      wtx.moveToFirstChild();
      for (boolean more = wtx.moveToFirstChild(); more; more = wtx.moveToRightSibling()) {
        if (count == keys.length) {
          keys = Arrays.copyOf(keys, 2 * count);
        }
        keys[count++] = wtx.getNodeKey();
      }
      records = Arrays.copyOf(keys, count);
    }

    /**
     * Give {@code count} records spread over the document new values in {@code field}, or in every
     * field but the row number when it is {@code all}, and commit.
     */
    long commit(final String field, final int count) {
      version++;
      final int step = records.length / count;
      final int first = (int) Math.floorMod(mix(version), (long) step);
      for (int change = 0; change < count; change++) {
        final int row = first + change * step;
        wtx.moveTo(records[row]);
        wtx.moveToFirstChild();
        for (final String name : FIELDS) {
          if (!name.equals("key") && (field.equals("all") || field.equals(name))) {
            final long value = value(name, row, version);
            if (isTimestamp(name)) {
              wtx.setStringValue(timestamp(value));
            } else {
              wtx.setNumberValue(value);
            }
          }
          wtx.moveToRightSibling();
        }
      }
      wtx.commit();
      return wtx.getRevisionNumber();
    }

    @Override
    public void close() {
      wtx.close();
      session.close();
      database.close();
    }
  }

  // ==================== queries ====================

  /**
   * The queries by name, {@code <operation>-<field>}: {@code sum}, {@code minmax}, {@code range}
   * (half of the rows), {@code none} (no row, decided by the zone maps), {@code sumwhere} (the rows
   * are chosen by another column), {@code point} (one row, found by its number) and {@code group}.
   */
  static Map<String, String> queries(final int rows) {
    final Map<String, String> queries = new LinkedHashMap<>();
    for (final String field : FIELDS) {
      if (isTimestamp(field)) {
        continue;
      }
      final long[] sample = new long[4_096];
      for (int i = 0; i < sample.length; i++) {
        sample[i] = value(field, (long) i * rows / sample.length, 0);
      }
      Arrays.sort(sample);
      final long low = sample[sample.length / 4];
      final long high = sample[3 * sample.length / 4];
      final String all = "for $r in $records[] ";
      queries.put("sum-" + field, "sum(" + all + "return $r." + field + ")");
      queries.put("minmax-" + field,
          "(min(" + all + "return $r." + field + "),max(" + all + "return $r." + field + "))");
      queries.put("range-" + field,
          "count(" + all + "where $r." + field + " ge " + low + " and $r." + field + " lt " + high + " return $r)");
      queries.put("none-" + field, "count(" + all + "where $r." + field + " gt " + (1L << 60) + " return $r)");
      queries.put("sumwhere-" + field, "sum(" + all + "where $r.small gt 7 return $r." + field + ")");
      queries.put("point-" + field, "sum(" + all + "where $r.key eq " + rows / 2 + " return $r." + field + ")");
      if (Set.of("day", "status", "dict", "small", "one").contains(field)) {
        queries.put("group-" + field, all + "let $g := $r." + field
            + " group by $g order by $g return {\"g\":$g,\"n\":count($r),\"s\":sum($r.amount)}");
      }
    }
    return queries;
  }

  /** One revision of the store, open for queries that the projection has to answer. */
  static final class Reading implements AutoCloseable {

    private static final QNm DOCUMENT = new QNm("records");

    private final BasicJsonDBStore store;
    private final SirixQueryContext context;
    private final SirixCompileChain chain;
    private final JsonResourceSession session;
    private final SirixVectorizedExecutor executor;
    private final Map<String, Query> compiled = new LinkedHashMap<>();

    Reading(final Path path, final boolean lastRevision) {
      store = BasicJsonDBStore.newBuilder().location(path.getParent()).build();
      context = SirixQueryContext.createWithJsonStore(store);
      chain = SirixCompileChain.createWithJsonStore(store);
      final String name = path.getFileName().toString();
      final JsonDBCollection collection = (JsonDBCollection) store.lookup(name);
      session = collection.getDatabase().beginResourceSession(RESOURCE);
      final int revision = lastRevision
          ? session.getMostRecentRevisionNumber()
          : 1;
      executor = new SirixVectorizedExecutor(session, revision, Integer.getInteger("sirix.formsBench.threads", 1));
      SequentialPipelineStrategy.setVectorizedExecutor(executor);
      // Bound once: each jn:doc keeps a read transaction open until the store closes, and a measurement
      // of
      // some seconds would run out of them.
      context.bind(DOCUMENT, collection.getDocument(RESOURCE, revision));
    }

    /** The serialized answer, computed anew: the executor's memo of whole answers is emptied first. */
    String answer(final String query) {
      executor.clearAggregateResultCachesForBenchmarks();
      final var text = IOUtils.createBuffer();
      try (StringSerializer serializer = new StringSerializer(text)) {
        serializer.serialize(
            compiled.computeIfAbsent(query, body -> new Query(chain, "declare variable $records external; " + body))
                    .execute(context));
      }
      return text.toString();
    }

    @Override
    public void close() {
      SequentialPipelineStrategy.setVectorizedExecutor(null);
      executor.close();
      session.close();
      chain.close();
      store.close();
    }
  }
}
