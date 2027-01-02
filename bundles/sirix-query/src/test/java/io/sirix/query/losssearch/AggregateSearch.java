/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.query.losssearch;

import io.brackit.query.Query;
import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.Path;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.access.trx.node.json.JsonIndexController;
import io.sirix.access.trx.node.json.ParallelBulkJsonImporter;
import io.sirix.access.trx.node.json.objectvalue.BooleanValue;
import io.sirix.access.trx.node.json.objectvalue.NullValue;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.access.trx.node.json.objectvalue.ObjectRecordValue;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.IndexType;
import io.sirix.index.changelog.ChangeLogSlab;
import io.sirix.index.changelog.ChangeLogStorage;
import io.sirix.index.aggregate.DerivedIndexTestSupport;
import io.sirix.index.aggregate.TemporalAggregateDeclarations;
import io.sirix.io.StorageType;
import io.sirix.losssearch.BitFlips;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.compiler.translator.TemporalAggregateRoute;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.json.ValidTimeIndexes;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.VersioningType;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.PrintStream;
import java.io.StringReader;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.BiConsumer;

/**
 * Random histories of records with fields that are missing, of the wrong type or out of range. Each
 * history is written twice, into a resource with a projection, a valid-time index and temporal
 * aggregates, and into one without any index. Every query has to give the same answer on both.
 *
 * <p>
 * Arguments: a directory, the first seed, the number of seeds. {@code -Dloss.odd=percent} sets how many
 * values are not plain ones.
 */
public final class AggregateSearch {

  private static final List<String> FIELDS = List.of("zone", "tier", "price", "units", "from", "to");
  private static final String DATABASE = "aggregates";
  private static final long DAY = 86_400_000L;
  private static final long START = Instant.parse("2024-01-01T00:00:00Z").toEpochMilli();
  private static final int TRACED = Integer.getInteger("loss.trace", -1);

  private final Random random;
  private final File directory;
  private final VersioningType versioning;
  private final int window;
  private final StorageType storage;
  private final int odd;
  private final boolean lag;
  private final boolean bulk;
  private final List<Long> committed = new ArrayList<>();
  private final List<Long> records = new ArrayList<>();
  private final JsonResourceSession[] sessions = new JsonResourceSession[2];
  private final JsonNodeTrx[] writers = new JsonNodeTrx[2];
  private final List<String> steps = new ArrayList<>();
  private Database<JsonResourceSession> database;
  private int projections;
  private int compared;
  private int refused;
  private int slabs;
  private int changes;

  private AggregateSearch(final File directory, final long seed) {
    this.random = new Random(seed * 1_000_003L + 11);
    this.directory = directory;
    versioning = VersioningType.values()[random.nextInt(VersioningType.values().length)];
    window = new int[] {1, 2, 3, 8, 32}[random.nextInt(5)];
    storage = random.nextInt(3) == 0
        ? StorageType.MEMORY_MAPPED
        : StorageType.FILE_CHANNEL;
    odd = Integer.getInteger("loss.odd", new int[] {0, 0, 3, 20}[random.nextInt(4)]);
    lag = random.nextBoolean();
    bulk = Boolean.parseBoolean(System.getProperty("loss.bulk", String.valueOf(random.nextInt(3) == 0)));
  }

  public static void main(final String[] args) throws IOException {
    final long first = Long.parseLong(args[1]);
    boolean failed = false;
    for (long seed = first; seed < first + Long.parseLong(args[2]); seed++) {
      final File directory = new File(args[0], "a" + seed);
      delete(directory);
      Files.createDirectories(directory.toPath());
      final AggregateSearch search = new AggregateSearch(directory, seed);
      final String plan = "seed " + seed + ' ' + search.versioning + '/' + search.window + ' ' + search.storage
          + " odd " + search.odd + " lag " + search.lag + " bulk " + search.bulk;
      final long served = TemporalAggregateRoute.servedCount();
      try {
        search.run();
        final int flips = Integer.getInteger("loss.flips", 0);
        final String damage = flips == 0
            ? ""
            : ' ' + search.flips(flips);
        System.out.println("OK " + (flips == 0
            ? "aggregates"
            : "aggregateFlips") + " histories=1 commits=" + search.committed.size() + " queries="
            + search.compared + " refused=" + search.refused + " slabs=" + search.slabs
            + " changes=" + search.changes + " served=" + (TemporalAggregateRoute.servedCount() - served) + damage + " | " + plan);
      } catch (final Throwable e) {
        failed = true;
        System.out.println("FAILED aggregates | " + plan);
        e.printStackTrace(System.out);
        System.out.println("steps: " + String.join("; ", search.steps));
        search.abandon();
      }
      Databases.clearGlobalCaches();
      delete(directory);
    }
    System.exit(failed
        ? 1
        : 0);
  }

  private static void delete(final File directory) throws IOException {
    if (directory.exists()) {
      try (var paths = Files.walk(directory.toPath())) {
        for (final var path : paths.sorted(Comparator.reverseOrder()).toList()) {
          Files.deleteIfExists(path);
        }
      }
    }
  }

  // ------------------------------------------------------------------------------------- writing

  private void run() throws IOException {
    Databases.createJsonDatabase(new DatabaseConfiguration(directory.toPath().resolve(DATABASE)));
    try (Database<JsonResourceSession> fresh = Databases.openJsonDatabase(directory.toPath().resolve(DATABASE))) {
      for (final String name : List.of("with", "without")) {
        fresh.createResource(ResourceConfiguration.newBuilder(name)
                                                  .validTimePaths("from", "to")
                                                  .storageType(storage)
                                                  .customCommitTimestamps(true)
                                                  .buildPathSummary(true)
                                                  .hashType(bulk
                                                      ? HashType.NONE
                                                      : HashType.ROLLING)
                                                  .versioningApproach(versioning)
                                                  .maxNumberOfRevisionsToRestore(window)
                                                  .storeDiffs(false)
                                                  .build());
      }
    }
    open();
    final StringBuilder first = new StringBuilder("[");
    final int size = random.nextInt(3) == 0
        ? 0
        : random.nextInt(random.nextBoolean()
            ? 12
            : 400);
    for (int i = 0; i < size; i++) {
      first.append(i == 0
          ? ""
          : ",").append(record());
    }
    final String text = first.append(']').toString();
    if (bulk) {
      // The projection is filled by the threads of the bulk import.
      steps.add("bulk load");
      final JsonNodeTrx writer = writers[0];
      final JsonIndexController controller = sessions[0].getWtxIndexController(writer.getRevisionNumber());
      controller.createProjectionIndexAtLoadStart(projection(FIELDS), writer, random.nextBoolean()
          ? size
          : -1);
      ParallelBulkJsonImporter.assemble(writer, new StringReader(text), 50 + random.nextInt(5_000),
          1 + random.nextInt(4));
      writers[1].insertSubtreeAsFirstChild(JsonShredder.createStringReader(text), JsonNodeTrx.Commit.NO);
    } else {
      both(
          (writer, _) -> writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(text), JsonNodeTrx.Commit.NO));
    }
    collect();
    commit("load " + size);
    declare();
    final int rounds = 10 + random.nextInt(60);
    for (int round = 0; round < rounds; round++) {
      step();
      if (random.nextInt(25) == 0) {
        close();
        compare(6);
        open();
      }
    }
    commit("last");
    close();
    compare(60);
    changeLog();
  }

  private void open() {
    Databases.clearGlobalCaches();
    begin();
  }

  private void begin() {
    database = Databases.openJsonDatabase(directory.toPath().resolve(DATABASE));
    sessions[0] = database.beginResourceSession("with");
    sessions[1] = database.beginResourceSession("without");
    for (int i = 0; i < 2; i++) {
      writers[i] = sessions[i].beginNodeTrx();
    }
  }

  private void close() {
    if (!lag) {
      DerivedIndexTestSupport.await(sessions[0]);
    }
    for (int i = 0; i < 2; i++) {
      writers[i].rollback();
      writers[i].close();
      sessions[i].close();
    }
    database.close();
    database = null;
    collectLater = true;
  }

  private boolean collectLater;

  private void abandon() {
    try {
      if (database != null) {
        for (int i = 0; i < 2; i++) {
          writers[i].rollback();
          writers[i].close();
          sessions[i].close();
        }
        database.close();
      }
    } catch (final RuntimeException e) {
      System.out.println("while closing: " + e);
    }
  }

  private void both(final BiConsumer<JsonNodeTrx, JsonResourceSession> change) {
    for (int i = 0; i < 2; i++) {
      change.accept(writers[i], sessions[i]);
    }
  }

  /** The keys of the records, read from the resource without indexes. */
  private void collect() {
    records.clear();
    final JsonNodeTrx writer = writers[1];
    writer.moveTo(1);
    if (writer.moveToFirstChild()) {
      do {
        records.add(writer.getNodeKey());
      } while (writer.moveToRightSibling());
    }
    collectLater = false;
  }

  private void commit(final String what) {
    final long time = (committed.isEmpty()
        ? START
        : committed.getLast()) + 1_000 + random.nextInt(1_000_000);
    steps.add(what + " -> " + (committed.size() + 1));
    both((writer, _) -> writer.commit("m", Instant.ofEpochMilli(time)));
    committed.add(time);
    if (!lag) {
      DerivedIndexTestSupport.await(sessions[0]);
    }
  }

  private void declare() {
    final JsonNodeTrx writer = writers[0];
    final JsonIndexController controller = sessions[0].getWtxIndexController(writer.getRevisionNumber());
    if (controller.getIndexes().getNrOfIndexDefsWithType(IndexType.VALIDTIME) == 0) {
      ValidTimeIndexes.createValidTimeIndexesIfConfigured(sessions[0], writer, DATABASE);
    }
    if (controller.getIndexes().getNrOfIndexDefsWithType(IndexType.PROJECTION) == 0) {
      final List<String> fields = new ArrayList<>(FIELDS);
      if (random.nextInt(3) == 0) {
        fields.add("other");
      }
      controller.createIndexes(Set.of(projection(fields)), writer);
      commit("projection " + fields.size());
    }
    final JsonIndexController next = sessions[0].getWtxIndexController(writer.getRevisionNumber());
    final List<String> all =
        List.of("count(*)", "sum(units)", "sum(price)", "sum(price*units)", "min(price)", "max(price)", "min(units)");
    TemporalAggregateDeclarations.declare(next, writer, "/[]", random.nextBoolean()
        ? List.of("zone")
        : List.of("zone", "tier"), all);
    if (random.nextBoolean()) {
      TemporalAggregateDeclarations.declare(next, writer, "/[]", List.of("tier"), all);
    }
    if (random.nextBoolean()) {
      commit("aggregates");
    }
  }

  private IndexDef projection(final List<String> fields) {
    final List<Path<QNm>> paths = fields.stream().map(field -> path("/[]/" + field)).toList();
    final List<Type> types = fields.stream()
                                   .map(field -> List.of("tier", "price", "units").contains(field)
                                       ? Type.LON
                                       : Type.STR)
                                   .toList();
    return IndexDefs.createProjectionIdxDef(path("/[]"), paths, types, projections++, IndexDef.DbType.JSON);
  }

  private void drop() {
    final JsonNodeTrx writer = writers[0];
    final JsonIndexController controller = sessions[0].getWtxIndexController(writer.getRevisionNumber());
    final List<IndexDef> projection = controller.getIndexes()
                                                .getIndexDefs()
                                                .stream()
                                                .filter(definition -> definition.getType() == IndexType.PROJECTION)
                                                .toList();
    if (projection.isEmpty()) {
      return;
    }
    controller.dropIndexes(Set.copyOf(projection), writer);
    commit("drop");
  }

  private void step() {
    if (collectLater) {
      collect();
    }
    final int kind = random.nextInt(40);
    if (kind == 0) {
      commit("empty or pending");
    } else if (kind == 1) {
      edits(1 + random.nextInt(20));
      steps.add("rollback");
      both((writer, _) -> writer.rollback());
      collect();
    } else if (kind == 2) {
      final int target = 1 + random.nextInt(committed.size());
      steps.add("revert to " + target);
      both((writer, _) -> writer.rollback());
      both((writer, _) -> writer.revertTo(target));
      collect();
      edits(random.nextInt(4));
      commit("reverted to " + target);
    } else if (kind == 3 && committed.size() > 6) {
      final int target = committed.size() - 1 - random.nextInt(3);
      steps.add("truncate to " + target);
      both((writer, _) -> writer.rollback());
      // A truncation is refused while the derived index has not been told of every commit.
      DerivedIndexTestSupport.await(sessions[0]);
      both((writer, _) -> writer.truncateTo(target));
      committed.subList(target, committed.size()).clear();
      close();
      Databases.getGlobalBufferManager().getPathSummaryCache().clear();
      begin();
    } else if (kind == 4) {
      drop();
      edits(random.nextInt(10));
      commit("without indexes");
      declare();
    } else if (kind == 5) {
      edits(300);
      commit("many");
    } else {
      edits(1 + random.nextInt(kind < 20
          ? 2
          : 12));
      commit("edits");
    }
  }

  private void edits(final int count) {
    for (int i = 0; i < count; i++) {
      edit();
    }
  }

  private void edit() {
    final int kind = random.nextInt(10);
    if (records.isEmpty() || kind == 0) {
      final String text = record();
      final int place = random.nextInt(3);
      final long beside = records.isEmpty()
          ? -1
          : records.get(random.nextInt(records.size()));
      both((writer, _) -> {
        if (place == 0 && beside >= 0) {
          writer.moveTo(beside);
          writer.insertSubtreeAsRightSibling(JsonShredder.createStringReader(text), JsonNodeTrx.Commit.NO);
        } else if (place == 1) {
          writer.moveTo(1);
          writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(text), JsonNodeTrx.Commit.NO);
        } else {
          writer.moveTo(1);
          writer.insertSubtreeAsLastChild(JsonShredder.createStringReader(text), JsonNodeTrx.Commit.NO);
        }
      });
      records.add(writers[1].getNodeKey());
      if (writers[0].getNodeKey() != writers[1].getNodeKey()) {
        throw new IllegalStateException("the two writers are at different nodes");
      }
      return;
    }
    final int which = random.nextInt(records.size());
    final long record = records.get(which);
    if (kind == 1) {
      both((writer, _) -> {
        writer.moveTo(record);
        writer.remove();
      });
      records.remove(which);
      return;
    }
    final String field = FIELDS.get(random.nextInt(FIELDS.size()));
    final Object value = value(field);
    final boolean replace = random.nextInt(3) == 0;
    final String renamed = random.nextInt(12) == 0
        ? FIELDS.get(random.nextInt(FIELDS.size()))
        : null;
    both((writer, _) -> {
      final boolean there = find(writer, record, field);
      if (there && renamed != null) {
        if (!find(writer, record, renamed)) {
          find(writer, record, field);
          writer.setObjectKeyName(renamed);
        }
        return;
      }
      if (there && !replace && value instanceof Number number && writer.isNumberValue()) {
        writer.setNumberValue(number);
      } else if (there && !replace && value instanceof String string && writer.isStringValue()) {
        writer.setStringValue(string);
      } else {
        if (there) {
          writer.remove();
        }
        if (value != MISSING) {
          writer.moveTo(record);
          writer.insertObjectRecordAsLastChild(field, wrapped(value));
        }
      }
    });
  }

  private static ObjectRecordValue<?> wrapped(final Object value) {
    return switch (value) {
      case Number number -> new NumberValue(number);
      case String string -> new StringValue(string);
      case Boolean bool -> new BooleanValue(bool);
      default -> new NullValue();
    };
  }

  private static boolean find(final JsonNodeTrx writer, final long record, final String field) {
    writer.moveTo(record);
    if (!writer.moveToFirstChild()) {
      return false;
    }
    do {
      if (field.equals(writer.getName().getLocalName())) {
        return true;
      }
    } while (writer.moveToRightSibling());
    return false;
  }

  // -------------------------------------------------------------------------------------- values

  private static final Object MISSING = new Object();
  private static final Object NULL = new Object();

  private Object value(final String field) {
    final boolean strange = random.nextInt(100) < odd;
    return switch (field) {
      case "zone" -> strange
          ? pick(NULL, 7, true, "", "n\u00f6rdlich \uD83C\uDF0D", "z".repeat(300), MISSING, "1", 1.5)
          : pick("north", "south", "east", "west", MISSING);
      case "tier" -> strange
          ? pick(NULL, "2", 2.5, false, Long.MAX_VALUE, Long.MIN_VALUE, MISSING, 2.0)
          : pick(1, 2, 3, MISSING);
      case "price", "units" -> strange
          ? pick(NULL, "12", 1.5, true, Long.MAX_VALUE, Long.MIN_VALUE, 1L << 62, new BigInteger("99999999999999999999"),
              MISSING, 3.0, 1e300)
          : random.nextInt(12) == 0
              ? MISSING
              : (Object) (random.nextInt(200) - 50);
      default -> strange
          ? pick(NULL, "", "never", 20240101, MISSING, "2024-02-01", "2024-02-01T00:00:00.123456Z",
              "0001-01-01T00:00:00Z", "9999-12-31T23:59:59Z", "2024-02-01T00:00:00+05:00", true)
          : Instant.ofEpochMilli(START + DAY * random.nextInt(60) + (random.nextInt(4) == 0
              ? random.nextInt(86_400_000)
              : 0) + (field.equals("to")
                  ? 20 * DAY
                  : 0))
                   .toString();
    };
  }

  private Object pick(final Object... values) {
    return values[random.nextInt(values.length)];
  }

  private String record() {
    final StringBuilder text = new StringBuilder("{");
    final List<String> order = new ArrayList<>(FIELDS);
    if (random.nextInt(6) == 0) {
      order.add("other");
    }
    for (final String field : order) {
      final Object value = field.equals("other")
          ? "o" + random.nextInt(5)
          : value(field);
      if (value == MISSING) {
        continue;
      }
      text.append(text.length() == 1
          ? "\""
          : ",\"").append(field).append("\":").append(value == NULL
              ? "null"
              : value instanceof String
                  ? '"' + value.toString() + '"'
                  : value.toString());
    }
    return text.append('}').toString();
  }

  private static Path<QNm> path(final String text) {
    return Path.parse(text, PathParser.Type.JSON);
  }

  // ------------------------------------------------------------------------------------- reading

  private void compare(final int queries) throws IOException {
    Databases.clearGlobalCaches();
    try (var store = BasicJsonDBStore.newBuilder().location(directory.toPath()).storageType(storage).build();
        var context = SirixQueryContext.createWithJsonStore(store);
        var chain = SirixCompileChain.createWithJsonStore(store)) {
      for (int i = 0; i < queries; i++) {
        final String text = query();
        final String right = answer(chain, context, text.replace("RESOURCE", "without"));
        final String given = answer(chain, context, text.replace("RESOURCE", "with"));
        compared++;
        if (right.startsWith("error ")) {
          // An error need not be raised where its expression is not needed, so there is nothing to compare.
          refused++;
          continue;
        }
        if (compared == TRACED) {
          System.out.println(text + "\n  " + right + "\n  " + given);
        }
        if (!right.equals(given)) {
          throw new IllegalStateException("query " + compared + "\n  " + text
              + "\n  without: " + right + "\n  with:    " + given);
        }
      }
    }
  }

  private String query() {
    final int revision = 1 + random.nextInt(committed.size());
    final String group = random.nextInt(3) == 0
        ? "tier"
        : "zone";
    final String point = Instant.ofEpochMilli(START + DAY * random.nextInt(90) + (random.nextInt(3) == 0
        ? random.nextInt(86_400_000)
        : 0)).toString();
    final String source = random.nextInt(4) == 0
        ? "jn:doc('" + DATABASE + "','RESOURCE'," + revision + ")[]"
        : "jn:open-bitemporal('" + DATABASE + "','RESOURCE',xs:dateTime('"
            + Instant.ofEpochMilli(committed.get(revision - 1) + 1) + "'),xs:dateTime('" + point + "'))";
    final List<String> lanes = new ArrayList<>(List.of("\"n\":count($r)"));
    final List<String> lets = new ArrayList<>();
    for (final String lane : List.of("sum(U)", "sum(P)", "sum(A)", "min(P)", "max(P)", "min(U)", "count(P)")) {
      if (random.nextInt(3) == 0) {
        final String call = lane.replace("U", "$u").replace("P", "$p").replace("A", "$a");
        lets.add(call);
        lanes.add("\"" + lane.toLowerCase().replaceAll("[()]", "") + "\":$v" + lets.size());
      }
    }
    final StringBuilder query = new StringBuilder("for $r in ").append(source)
                                                               .append(" let $g := $r.")
                                                               .append(group)
                                                               .append(
                                                                   ", $p := $r.price, $u := $r.units")
                                                               .append(lets.contains("sum($a)")
                                                                   ? ", $a := $r.price * $r.units"
                                                                   : "")
                                                               .append(" group by $g ");
    for (int lane = 0; lane < lets.size(); lane++) {
      query.append("let $v").append(lane + 1).append(" := ").append(lets.get(lane)).append(' ');
    }
    query.append("order by $g return {\"g\":$g,").append(String.join(",", lanes)).append('}');
    return query.toString();
  }

  // ---------------------------------------------------------------------------------- change log

  /** The records of a revision with the values of their fields, read from the resource without indexes. */
  private static Map<Long, Map<String, Object>> rows(final JsonResourceSession session, final int revision) {
    final Map<Long, Map<String, Object>> rows = new TreeMap<>();
    try (JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
      reader.moveTo(1);
      if (!reader.moveToFirstChild()) {
        return rows;
      }
      do {
        final long record = reader.getNodeKey();
        final Map<String, Object> row = new HashMap<>();
        if (reader.moveToFirstChild()) {
          do {
            row.put(reader.getName().getLocalName(), reader.isNumberValue()
                ? reader.getNumberValue()
                : reader.isStringValue()
                    ? reader.getValue()
                    : NULL);
          } while (reader.moveToRightSibling());
        }
        rows.put(record, row);
        reader.moveTo(record);
      } while (reader.moveToRightSibling());
    }
    return rows;
  }

  private static boolean same(final Object one, final Object other) {
    return Objects.equals(one instanceof Number number
        ? whole(number)
        : one, other instanceof Number number
            ? whole(number)
            : other);
  }

  /** The number 3.0 is the number 3. */
  private static Number whole(final Number number) {
    final BigDecimal decimal = new BigDecimal(number.toString());
    return decimal.stripTrailingZeros().scale() <= 0 && decimal.abs().compareTo(BigDecimal.valueOf(Long.MAX_VALUE)) < 0
        ? (Number) decimal.longValue()
        : number;
  }

  /** The projection that temporal aggregates of a revision are kept from, with its fields. */
  private static Map<Integer, List<String>> sources(final JsonResourceSession session, final int revision) {
    final Map<Integer, List<String>> sources = new TreeMap<>();
    final Set<IndexDef> definitions = session.getRtxIndexController(revision).getIndexes().getIndexDefs();
    for (final IndexDef aggregate : definitions) {
      if (aggregate.isTemporalAggregateIndex()) {
        final int projection = aggregate.getTemporalAggregateSpec().projectionId();
        for (final IndexDef definition : definitions) {
          if (definition.getType() == IndexType.PROJECTION && definition.getID() == projection) {
            sources.put(projection,
                definition.getProjectionFields()
                          .stream()
                          .map(field -> field.toString().substring("/[]/".length()))
                          .toList());
          }
        }
      }
    }
    return sources;
  }

  /** Each slab of the change log against the records of its revision and of the revision before it. */
  private void changeLog() {
    Databases.clearGlobalCaches();
    try (Database<JsonResourceSession> store = Databases.openJsonDatabase(directory.toPath().resolve(DATABASE));
         JsonResourceSession indexed = store.beginResourceSession("with");
         JsonResourceSession plain = store.beginResourceSession("without")) {
      final int newest = indexed.getMostRecentRevisionNumber();
      // For each projection and revision the rows as the log has told them last.
      final Map<Integer, Map<Integer, Map<Long, ChangeLogSlab.Row>>> told = new HashMap<>();
      for (int revision = 2; revision <= newest; revision++) {
        for (final Map.Entry<Integer, List<String>> source : sources(indexed, revision).entrySet()) {
          final ChangeLogSlab slab;
          try (JsonNodeReadOnlyTrx reader = indexed.beginNodeReadOnlyTrx(revision)) {
            // The revision before it is not always the one it was made from.
            final int parent = revision - 1;
            if (!sources(indexed, parent).containsKey(source.getKey())) {
              continue;
            }
            slab = ChangeLogStorage.read(reader.getStorageEngineReader(), source.getKey(), revision);
          }
          if (!sources(indexed, slab.baseRevision()).containsKey(source.getKey())) {
            continue;
          }
          slabs++;
          slab(slab, source.getValue(), rows(plain, slab.baseRevision()), rows(plain, revision));
          final Map<Integer, Map<Long, ChangeLogSlab.Row>> states =
              told.computeIfAbsent(source.getKey(), _ -> new HashMap<>());
          states.put(revision, chained(slab, states.getOrDefault(slab.baseRevision(), Map.of())));
        }
      }
    }
  }

  /** What an entry says about the past has to be what the log said last about the record. */
  private static Map<Long, ChangeLogSlab.Row> chained(final ChangeLogSlab slab,
      final Map<Long, ChangeLogSlab.Row> base) {
    final Map<Long, ChangeLogSlab.Row> rows = new HashMap<>(base);
    for (final ChangeLogSlab.Entry entry : slab.entries()) {
      final ChangeLogSlab.Row last = base.get(entry.record());
      final ChangeLogSlab.Row before = entry.before();
      final String place = "change log of revision " + slab.revision() + " from " + slab.baseRevision() + ", record "
          + entry.record();
      if (last != null && (before == null || before.object != last.object || !Arrays.equals(before.flags, last.flags)
          || !Arrays.equals(before.numbers, last.numbers))) {
        throw new IllegalStateException(place + ": before " + (before == null
            ? "nothing"
            : Arrays.toString(before.flags) + Arrays.toString(before.numbers)) + ", and the log said last "
            + Arrays.toString(last.flags) + Arrays.toString(last.numbers));
      }
      final ChangeLogSlab.Row after = entry.after();
      if (after == null) {
        rows.remove(entry.record());
        continue;
      }
      rows.put(entry.record(), after);
      for (int column = 0; before != null && column < after.flags.length; column++) {
        if ((before.flags[column] != after.flags[column] || before.numbers[column] != after.numbers[column]
            || !Objects.deepEquals(before.text[column], after.text[column]))
            && (entry.changed()[column >>> 6] & 1L << column) == 0) {
          throw new IllegalStateException(place + ": column " + column + " differs and is not marked");
        }
      }
    }
    return rows;
  }

  private void slab(final ChangeLogSlab slab, final List<String> fields, final Map<Long, Map<String, Object>> before,
      final Map<Long, Map<String, Object>> after) {
    final Map<Long, ChangeLogSlab.Entry> entries = new HashMap<>();
    for (final ChangeLogSlab.Entry entry : slab.entries()) {
      entries.put(entry.record(), entry);
      final String place = "change log of revision " + slab.revision() + " from " + slab.baseRevision() + ", record "
          + entry.record();
      cells(place + " before", fields, entry.before(), before.get(entry.record()));
      cells(place + " after", fields, entry.after(), after.get(entry.record()));
      changes++;
    }
    final Set<Long> keys = new TreeSet<>(before.keySet());
    keys.addAll(after.keySet());
    for (final Long key : keys) {
      final Map<String, Object> old = before.get(key);
      final Map<String, Object> now = after.get(key);
      for (int column = 0; column < fields.size(); column++) {
        final String field = fields.get(column);
        final boolean same = old != null && now != null && same(old.get(field), now.get(field));
        final ChangeLogSlab.Entry entry = entries.get(key);
        if (!same && (entry == null || old != null && now != null
            && (entry.changed()[column >>> 6] & 1L << column) == 0)) {
          throw new IllegalStateException("change log of revision " + slab.revision() + " from " + slab.baseRevision()
              + ": record " + key + " changed in " + field + " from " + old + " to " + now + ", and the log "
              + (entry == null
                  ? "does not hold it"
                  : "does not mark the cell"));
        }
      }
    }
  }

  private static void cells(final String place, final List<String> fields, final ChangeLogSlab.Row row,
      final Map<String, Object> record) {
    if ((row == null) != (record == null)) {
      throw new IllegalStateException(place + ": the log has " + (row == null
          ? "no row"
          : "a row") + ", the document " + record);
    }
    if (row == null) {
      return;
    }
    for (int column = 0; column < fields.size(); column++) {
      final Object value = record.get(fields.get(column));
      final boolean number = List.of("tier", "price", "units").contains(fields.get(column));
      final boolean clean = number
          ? value instanceof Integer || value instanceof Long
          : value instanceof String;
      final boolean right;
      if (value == null) {
        right = !row.present(column);
      } else if (number && value instanceof Number given && whole(given) instanceof Long whole) {
        // 3.0 may be marked as a number of another kind, and is the number 3 if it is not.
        right = row.present(column) && row.numbers[column] == whole
            && (!clean || row.flags[column] == ChangeLogSlab.PRESENT);
      } else if (clean) {
        right = row.flags[column] == ChangeLogSlab.PRESENT && (number
            || value.equals(row.text[column]));
      } else {
        // A value that the column cannot hold has to be marked as such.
        right = row.flags[column] != ChangeLogSlab.PRESENT;
      }
      if (!right) {
        throw new IllegalStateException(place + ": " + fields.get(column) + " is " + value + ", and the log has flags "
            + row.flags[column] + ", number " + row.numbers[column] + ", text " + row.text[column]);
      }
    }
  }

  /** Turns single bits of the store and asks the same queries again. */
  private String flips(final int flips) throws IOException {
    final List<String> queries = new ArrayList<>();
    final List<String> answers = new ArrayList<>();
    while (queries.size() < Integer.getInteger("loss.flipQueries", 100)) {
      final String text = query();
      for (final String name : List.of("with", "without")) {
        queries.add(text.replace("RESOURCE", name));
      }
    }
    answers.addAll(answers(queries));
    final boolean log = Boolean.getBoolean("loss.flipLog");
    return new BitFlips(directory.toPath().resolve(DATABASE)).run(flips, random, () -> {
      if (log) {
        readLog();
      }
      final List<String> now = answers(queries);
      String reported = null;
      for (int i = 0; i < now.size(); i++) {
        if (!now.get(i).equals(answers.get(i))) {
          if (!now.get(i).startsWith("error ")) {
            throw new BitFlips.WrongAnswer(queries.get(i) + " gives " + now.get(i) + " and not " + answers.get(i));
          }
          reported = now.get(i);
        }
      }
      if (reported != null) {
        throw new IOException(reported);
      }
    });
  }

  /** Reads the whole change log; what this class itself finds wrong in it is a wrong answer. */
  private void readLog() {
    try {
      changeLog();
    } catch (final IllegalStateException e) {
      if (e.getStackTrace()[0].getClassName().equals(AggregateSearch.class.getName())) {
        throw new BitFlips.WrongAnswer(e.getMessage());
      }
      throw e;
    }
  }

  private List<String> answers(final List<String> queries) throws IOException {
    final List<String> answers = new ArrayList<>();
    try (var store = BasicJsonDBStore.newBuilder().location(directory.toPath()).storageType(storage).build();
        var context = SirixQueryContext.createWithJsonStore(store);
        var chain = SirixCompileChain.createWithJsonStore(store)) {
      for (final String query : queries) {
        answers.add(answer(chain, context, query));
      }
    }
    return answers;
  }

  private static String answer(final SirixCompileChain chain, final SirixQueryContext context, final String query)
      throws IOException {
    try (ByteArrayOutputStream bytes = new ByteArrayOutputStream(); PrintStream out = new PrintStream(bytes)) {
      new Query(chain, query).serialize(context, out);
      out.flush();
      return bytes.toString(StandardCharsets.UTF_8);
    } catch (final RuntimeException e) {
      Throwable cause = e;
      while (cause.getCause() != null) {
        cause = cause.getCause();
      }
      return "error " + cause.getClass().getSimpleName() + Arrays.stream(new Object[] {
          cause.getMessage()}).map(String::valueOf).map(text -> ' ' + text).findFirst().orElse("");
    }
  }
}
