package io.sirix.query;

import io.brackit.query.Query;
import io.brackit.query.atomic.Int64;
import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.Path;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.JsonIndexController;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.access.DatabaseType;
import io.sirix.axis.DescendantAxis;
import io.sirix.axis.temporal.RecordRevisionsLookup;
import io.sirix.durability.Phrases;
import io.sirix.format.corpus.FormsOfResource;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.IndexType;
import io.sirix.index.SearchMode;
import io.sirix.index.aggregate.DerivedIndexTestSupport;
import io.sirix.index.aggregate.TemporalAggregateDeclarations;
import io.sirix.index.changelog.ChangeLogSlab;
import io.sirix.index.changelog.ChangeLogStorage;
import io.sirix.index.path.json.JsonPCRCollector;
import io.sirix.index.path.summary.PathSummaryReader;
import io.sirix.index.redblacktree.keyvalue.NodeReferences;
import io.sirix.index.vector.VectorIndex;
import io.sirix.index.vector.VectorSearchResult;
import io.sirix.index.vector.json.JsonVectorIndexImpl;
import io.sirix.node.NodeKind;
import io.sirix.page.PageConstants;
import io.sirix.query.compiler.translator.TemporalAggregateRoute;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.json.ValidTimeIndexes;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.StringCompressionType;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.roaringbitmap.longlong.LongIterator;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.PrintStream;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.Predicate;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * All page forms of the 1.0 format in one store: a random history of edits, large and small
 * commits, changed names, empty commits, rollbacks, reverts, truncates and reopened databases is written with
 * every index kind declared, and every revision is compared with a plain model of it. The model
 * knows records and values only, no page. The writer chooses every form by its own rule, and at the
 * end the stored bytes say whether the store has the forms that the history is there for.
 */
final class WholeFormatHistoryDifferentialTest {
  private static final String DATABASE = "whole-format";
  private static final String RESOURCE = "records";
  private static final int RECORDS = 260;
  private static final int STEPS = 22;
  private static final int DIMENSION = 4;
  private static final long START = Instant.parse("2024-01-01T07:11:13Z").getEpochSecond();
  private static final long VALID_SPAN = 200L * 86_400;
  private static final List<String> FIELDS = List.of("id", "zone", "hits", "price", "lo", "hi");
  private static final int ZONE = 1;
  private static final int HITS = 2;
  private static final int PRICE = 3;
  private static final int HI = 5;
  /** Fields that no index has. Their values are of the kinds that the columns of a page pack (FMT-278), or leave the page. */
  private static final List<String> MORE =
      List.of("digest", "account", "steps", "amount", "group", "branch", "rate", "note", "area");
  private static final String LONGER = " \u00e4\u4e16\ud83d\ude00";
  private static final int AMOUNT = 3;
  private static final int RATE = 6;
  private static final int BRANCH = 5;
  private static final int NOTE = 7;
  /** The zone of a record whose field has this name instead, so that no index finds it. Few records have it. */
  private static final int AREA = 8;
  /** A text that has no room in its page. One record of the first revision has it, so that every history has such a text. */
  private static final String LARGE_NOTE = "note" + LONGER.repeat(1_200);
  /** What every history has to have stored, whatever its versioning. */
  private static final Set<String> FORMS = Set.of("PageKind.KEYVALUELEAFPAGE", "PageKind.OVERFLOWPAGE",
      "PageKind.HOT_LEAF_PAGE", "PageKind.HOT_INDIRECT_PAGE", "PageKind.NODE_HISTORY_PAGE");
  /** What each one has beside it whose records have no order labels. */
  private static final Set<String> FORMS_OF_ROWS = Set.of("PageKind.ROW_PAGE", "PageKind.SHAPE_TABLE_PAGE",
      "ValueClass.OVERFLOW_TEXT", "row-text:letters", "row-text:letters-in-dictionary", "row-text:numbers",
      "row-text:numbers-in-dictionary", "row-text:decimals", "row-text:decimals-in-dictionary", "row-text:divisor",
      "row-text:own", "row-text:dictionary");

  @TempDir
  File directory;

  /** One record as the model sees it: the node keys and the values of its fields. */
  private record Rec(long[] keys, long id, @Nullable String zone, long hits, long price, long lo, long hi,
      @Nullable String[] more) {
    Rec {
      keys = keys.clone();
      more = more.clone();
    }

    Rec with(final int field, final String value) {
      final @Nullable String[] others = more.clone();
      others[field] = value;
      return new Rec(keys, id, zone, hits, price, lo, hi, others);
    }

    boolean validAt(final long second) {
      return lo <= second && second < hi;
    }

    boolean sameValues(final @Nullable Rec other) {
      return other != null && id == other.id && Objects.equals(zone, other.zone) && hits == other.hits
          && price == other.price && lo == other.lo && hi == other.hi && Arrays.equals(keys, other.keys);
    }
  }

  /** The content of one revision; records in document order by the node key of their object. */
  private record State(LinkedHashMap<Long, Rec> records, TreeMap<Long, float[]> vectors, long committed) {
    State copy() {
      return new State(new LinkedHashMap<>(records), new TreeMap<>(vectors), committed);
    }
  }

  static Stream<Arguments> stores() {
    final List<Arguments> stores = new ArrayList<>();
    for (final VersioningType versioning : VersioningType.values()) {
      for (final int window : new int[] {1, 2, 3, 8}) {
        stores.add(Arguments.of(versioning, window));
      }
    }
    return stores.stream();
  }

  private final VectorIndex vectors = new JsonVectorIndexImpl();
  private final IndexDef vectorDefinition = IndexDefs.createVectorIdxDef(DIMENSION, "L2", Set.of(path("/[]/embedding")),
      16, 200, 200, 0, IndexDef.DbType.JSON);
  /** Index 0 is the empty revision that no reader is asked for. */
  private final List<State> history = new ArrayList<>();
  private long arrayKey;
  private int priceIndex;
  private long clock;
  private long unique = 1_000_000;

  @ParameterizedTest(name = "{0}, window {1}")
  @MethodSource("stores")
  @Verifies("FMT-265")
  @Verifies("FMT-273")
  @Verifies("FMT-274")
  @Verifies("FMT-278")
  @Verifies("VER-101")
  @Verifies("VER-201")
  @Verifies("VER-301")
  @Verifies("TXN-313")
  void everyRevisionEqualsTheModel(final VersioningType versioning, final int window) throws Exception {
    // Another -Dsirix.history.seed gives other histories; a failure names the revision it found.
    final long seed = 1_000L * versioning.ordinal() + window + 1_000_000L * Integer.getInteger("sirix.history.seed", 0);
    final SplittableRandom random = new SplittableRandom(seed);
    final boolean orders = random.nextBoolean();
    // The texts of the projection in dictionaries of the whole resource, or in those of its leaves.
    final boolean dictionaries = random.nextBoolean();
    final StringCompressionType compression = random.nextBoolean()
        ? StringCompressionType.FSST
        : StringCompressionType.NONE;
    clock = START;
    final var location = directory.toPath().resolve(DATABASE);
    Databases.createJsonDatabase(new DatabaseConfiguration(location));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(location)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                   .validTimePaths("lo", "hi")
                                                   .customCommitTimestamps(true)
                                                   .buildPathSummary(true)
                                                   .buildPathStatistics(true)
                                                   .useDeweyIDs(orders)
                                                   .stringCompressionType(compression)
                                                   .versioningApproach(versioning)
                                                   .maxNumberOfRevisionsToRestore(window)
                                                   .storeDiffs(false)
                                                   .build());
      Phrases.withDictionaries(dictionaries, () -> load(database, random));
    }
    int step = 0;
    // Longer if the truncates have left few revisions.
    while (step < STEPS || history.size() <= STEPS / 2) {
      Databases.clearGlobalCaches();
      try (Database<JsonResourceSession> database = Databases.openJsonDatabase(location)) {
        step = write(database, random, step);
        readBack(database);
      }
      queries(random);
    }
    assertTrue(
        history.stream().anyMatch(state -> state.records.values().stream().anyMatch(rec -> rec.more[AREA] != null)),
        "a history without a changed name proves nothing about names");
    final Set<String> missing = new TreeSet<>(FORMS);
    if (!orders) {
      missing.addAll(FORMS_OF_ROWS); // a row has no place for the order label of a record (FMT-265)
    }
    if (dictionaries) {
      missing.add("PageKind.VALUE_PAGE");
    }
    missing.removeAll(FormsOfResource.of(location.resolve("resources").resolve(RESOURCE)));
    assertEquals(Set.of(), missing, "forms that the writer did not choose");
  }

  // ---------------------------------------------------------------------------------------------
  // Writing
  // ---------------------------------------------------------------------------------------------

  private void load(final Database<JsonResourceSession> database, final SplittableRandom random) {
    try (JsonResourceSession session = database.beginResourceSession(RESOURCE);
        JsonNodeTrx writer = session.beginNodeTrx()) {
      final StringBuilder json = new StringBuilder("[");
      final List<Rec> values = new ArrayList<>();
      for (int recordIndex = 0; recordIndex < RECORDS; recordIndex++) {
        final Rec chosen = value(random);
        final Rec value = recordIndex == RECORDS / 2
            ? chosen.with(NOTE, LARGE_NOTE)
            : chosen;
        values.add(value);
        json.append(recordIndex == 0
            ? ""
            : ",").append(json(value));
      }
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json.append(']').toString()),
          JsonNodeTrx.Commit.NO);
      writer.moveToDocumentRoot();
      writer.moveToFirstChild();
      arrayKey = writer.getNodeKey();
      final State state = new State(new LinkedHashMap<>(), new TreeMap<>(), 0);
      writer.moveToFirstChild();
      for (final Rec value : values) {
        final long key = writer.getNodeKey();
        state.records.put(key, withKeys(writer, key, value));
        writer.moveTo(key);
        writer.moveToRightSibling();
      }
      ValidTimeIndexes.createValidTimeIndexesIfConfigured(session, writer, DATABASE);
      final JsonIndexController controller = session.getWtxIndexController(writer.getRevisionNumber());
      final List<Path<QNm>> fields = FIELDS.stream().map(field -> path("/[]/" + field)).toList();
      // The valid-time index brings value indexes of its two fields with it.
      priceIndex = controller.getIndexes().getNrOfIndexDefsWithType(IndexType.CAS);
      controller.createIndexes(
          Set.of(IndexDefs.createNameIdxDef(0, IndexDef.DbType.JSON),
              IndexDefs.createPathIdxDef(Set.of(path("/[]/price"), path("/[]/zone")), 0, IndexDef.DbType.JSON),
              IndexDefs.createCASIdxDef(false, Type.LON, Set.of(path("/[]/price")), priceIndex, IndexDef.DbType.JSON),
              IndexDefs.createProjectionIdxDef(path("/[]"), fields,
                  List.of(Type.LON, Type.STR, Type.LON, Type.LON, Type.STR, Type.STR), 0, IndexDef.DbType.JSON)),
          writer);
      TemporalAggregateDeclarations.declare(controller, writer, "/[]", List.of("zone"),
          List.of("count(*)", "sum(price)", "min(price)", "max(price)"));
      vectors.createIndex(writer.getStorageEngineWriter(), vectorDefinition, DatabaseType.JSON);
      for (int vector = 0; vector < 12; vector++) {
        addVector(writer, state, random);
      }
      history.add(new State(new LinkedHashMap<>(), new TreeMap<>(), 0));
      commit(writer, state);
    }
  }

  /** Writes steps until the database is to be opened again; returns the number of the next step. */
  private int write(final Database<JsonResourceSession> database, final SplittableRandom random, final int firstStep) {
    int step = firstStep;
    boolean truncated = false;
    try (JsonResourceSession session = database.beginResourceSession(RESOURCE);
        JsonNodeTrx writer = session.beginNodeTrx()) {
      do {
        step++;
        State state = history.getLast().copy();
        final int kind = random.nextInt(12);
        if (kind == 0 && history.size() > 6) {
          final int target = history.size() - 1 - random.nextInt(1, 4);
          writer.truncateTo(target);
          history.subList(target + 1, history.size()).clear();
          truncated = true;
          break;
        }
        if (kind == 1) {
          edit(writer, state.copy(), random, 1 + random.nextInt(40));
          session.<JsonIndexController>getWtxIndexController(writer.getRevisionNumber()).applyPendingIndexMaintenance();
          writer.rollback();
        }
        if (kind == 2 || kind == 3) {
          final int target = 1 + random.nextInt(history.size() - 1);
          writer.revertTo(target);
          state = history.get(target).copy();
        }
        final int edits = switch (kind) {
          case 2, 4 -> 0;
          case 5 -> 400;
          case 6, 7, 8 -> 1;
          default -> 1 + random.nextInt(60);
        };
        edit(writer, state, random, edits);
        if (random.nextInt(3) == 0) {
          addVector(writer, state, random);
        }
        commit(writer, state);
        if (random.nextBoolean()) {
          DerivedIndexTestSupport.await(session);
        }
      } while (step < STEPS && random.nextInt(4) != 0);
      if (truncated) {
        writer.rollback();
      } else {
        DerivedIndexTestSupport.await(session);
      }
    }
    return step;
  }

  private void commit(final JsonNodeTrx writer, final State state) {
    clock += 3_607;
    writer.commit("revision", Instant.ofEpochSecond(clock));
    history.add(new State(state.records, state.vectors, clock));
  }

  private void edit(final JsonNodeTrx writer, final State state, final SplittableRandom random, final int edits) {
    for (int edit = 0; edit < edits; edit++) {
      final List<Long> keys = new ArrayList<>(state.records.keySet());
      final long key = keys.get(random.nextInt(keys.size()));
      final Rec rec = state.records.get(key);
      switch (random.nextInt(17)) {
        case 15, 16 -> state.records.put(key, rename(writer, rec));
        case 12, 13, 14 -> {
          final int field = random.nextInt(AREA);
          final String value = more(field, random);
          writer.moveTo(rec.keys[FIELDS.size() + field]);
          if (isNumber(field)) {
            writer.setNumberValue(new BigDecimal(value));
          } else {
            writer.setStringValue(value);
          }
          state.records.put(key, rec.with(field, value));
        }
        case 0 -> {
          writer.moveTo(key);
          writer.remove();
          state.records.remove(key);
        }
        case 1 -> {
          final Rec value = value(random);
          writer.moveTo(arrayKey);
          writer.insertSubtreeAsLastChild(JsonShredder.createStringReader(json(value)), JsonNodeTrx.Commit.NO);
          final long inserted = writer.getNodeKey();
          state.records.put(inserted, withKeys(writer, inserted, value));
        }
        case 2, 3 -> state.records.put(key, zone(writer, key, rec, random));
        case 4, 5 -> {
          final long hi = rec.lo + 1 + random.nextLong(VALID_SPAN);
          writer.moveTo(rec.keys[HI]);
          writer.setStringValue(time(hi));
          state.records.put(key, new Rec(rec.keys, rec.id, rec.zone, rec.hits, rec.price, rec.lo, hi, rec.more));
        }
        case 6, 7 -> {
          final long price = random.nextLong(-40, 40);
          writer.moveTo(rec.keys[PRICE]);
          writer.setNumberValue(price);
          state.records.put(key, new Rec(rec.keys, rec.id, rec.zone, rec.hits, price, rec.lo, rec.hi, rec.more));
        }
        default -> {
          writer.moveTo(rec.keys[HITS]);
          writer.setNumberValue(++unique);
          state.records.put(key, new Rec(rec.keys, rec.id, rec.zone, unique, rec.price, rec.lo, rec.hi, rec.more));
        }
      }
    }
  }

  /** Gives the field with the zone its other name. A record that has both fields, or none, stays as it is. */
  private static Rec rename(final JsonNodeTrx writer, final Rec rec) {
    final int area = FIELDS.size() + AREA;
    final boolean isZone = rec.zone != null;
    if (isZone == (rec.more[AREA] != null)) {
      return rec;
    }
    final long[] keys = rec.keys.clone();
    writer.moveTo(keys[isZone
        ? ZONE
        : area]);
    writer.setObjectKeyName(isZone
        ? "area"
        : "zone");
    keys[isZone
        ? area
        : ZONE] = writer.getNodeKey();
    keys[isZone
        ? ZONE
        : area] = -1;
    final @Nullable String[] more = rec.more.clone();
    more[AREA] = rec.zone;
    return new Rec(keys, rec.id, rec.more[AREA], rec.hits, rec.price, rec.lo, rec.hi, more);
  }

  /** Changes the zone of a record; removes the field, or inserts it where it is absent. */
  private static Rec zone(final JsonNodeTrx writer, final long key, final Rec rec, final SplittableRandom random) {
    final long[] keys = rec.keys.clone();
    final String zone = zoneName(random);
    if (rec.zone == null) {
      writer.moveTo(key);
      writer.insertObjectRecordAsFirstChild("zone", new StringValue(zone));
      return withKeys(writer, key, new Rec(keys, rec.id, zone, rec.hits, rec.price, rec.lo, rec.hi, rec.more));
    }
    writer.moveTo(keys[ZONE]);
    if (random.nextInt(4) == 0) {
      writer.remove();
      keys[ZONE] = -1;
      return new Rec(keys, rec.id, null, rec.hits, rec.price, rec.lo, rec.hi, rec.more);
    }
    writer.setStringValue(zone);
    return new Rec(keys, rec.id, zone, rec.hits, rec.price, rec.lo, rec.hi, rec.more);
  }

  private void addVector(final JsonNodeTrx writer, final State state, final SplittableRandom random) {
    final float[] vector = new float[DIMENSION];
    for (int lane = 0; lane < DIMENSION; lane++) {
      vector[lane] = (float) random.nextDouble(-1, 1);
    }
    final long document = ++unique;
    vectors.insertVector(writer.getStorageEngineWriter(), vectorDefinition, document, vector);
    state.vectors.put(document, vector);
  }

  private Rec value(final SplittableRandom random) {
    final long lo = START + random.nextLong(VALID_SPAN);
    final @Nullable String[] more = new String[MORE.size()];
    for (int field = 0; field < AREA; field++) {
      more[field] = more(field, random);
    }
    return new Rec(new long[FIELDS.size() + MORE.size()], ++unique, random.nextInt(8) == 0
        ? null
        : zoneName(random), ++unique, random.nextLong(-40, 40), lo, lo + 1 + random.nextLong(VALID_SPAN), more);
  }

  private static boolean isNumber(final int field) {
    return field == AMOUNT || field == RATE;
  }

  private static String more(final int field, final SplittableRandom random) {
    final int repeated = random.nextInt(3);
    return switch (field) {
      case 0 -> "%016x%016x".formatted(random.nextLong(), random.nextLong());
      case 1 -> Long.toString(10_000_000_000_000L + random.nextInt(1 << 30));
      case 2 -> Long.toString(random.nextInt(1, 1 << 20) * 1_000L);
      case AMOUNT -> BigDecimal.valueOf(random.nextLong(1L << 40), 2).toString();
      case 4 -> "%016x%016x".formatted(Long.rotateLeft(VALID_SPAN * 1_000_003, repeated), repeated);
      case BRANCH -> Long.toString(9_876_543_210_123L >>> repeated);
      case RATE -> BigDecimal.valueOf(9_876_543_210_123L >>> repeated, 4).toString();
      // Now and then the text is too long for its page.
      default -> "note " + random.nextInt() + (random.nextInt(60) == 0
          ? LONGER.repeat(900 + random.nextInt(900))
          : "");
    };
  }

  private static String zoneName(final SplittableRandom random) {
    return "zone-" + random.nextInt(7);
  }

  private static String json(final Rec value) {
    return "{\"id\":" + value.id + (value.zone == null
        ? ""
        : ",\"zone\":\"" + value.zone + "\"") + ",\"hits\":" + value.hits + ",\"price\":" + value.price + ",\"lo\":\""
        + time(value.lo) + "\",\"hi\":\"" + time(value.hi) + '"' + jsonOfMore(value.more) + '}';
  }

  private static String jsonOfMore(final @Nullable String[] more) {
    final StringBuilder json = new StringBuilder();
    for (int field = 0; field < AREA; field++) {
      final String quote = isNumber(field)
          ? ""
          : "\"";
      json.append(",\"").append(MORE.get(field)).append("\":").append(quote).append(more[field]).append(quote);
    }
    return json.toString();
  }

  private static Rec withKeys(final JsonNodeReadOnlyTrx reader, final long key, final Rec value) {
    final long[] keys = new long[FIELDS.size() + MORE.size()];
    Arrays.fill(keys, -1);
    reader.moveTo(key);
    for (boolean more = reader.moveToFirstChild(); more; more = reader.moveToRightSibling()) {
      final String name = reader.getName().getLocalName();
      final int indexed = FIELDS.indexOf(name);
      keys[indexed >= 0
          ? indexed
          : FIELDS.size() + MORE.indexOf(name)] = reader.getNodeKey();
    }
    return new Rec(keys, value.id, value.zone, value.hits, value.price, value.lo, value.hi, value.more);
  }

  // ---------------------------------------------------------------------------------------------
  // Reading through the node and index readers
  // ---------------------------------------------------------------------------------------------

  private void readBack(final Database<JsonResourceSession> database) throws Exception {
    try (JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
      assertEquals(history.size() - 1, session.getMostRecentRevisionNumber());
      for (int revision = 1; revision < history.size(); revision++) {
        final State state = history.get(revision);
        final String at = "revision " + revision + " of " + (history.size() - 1);
        try (JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
          document(reader, state, at);
          indexes(session.getRtxIndexController(revision), reader, state, at);
          nodeHistory(reader, revision, at);
          paths(session, state, revision, at);
          for (final Map.Entry<Long, float[]> vector : state.vectors.entrySet()) {
            final VectorSearchResult nearest =
                vectors.searchKnn(reader.getStorageEngineReader(), vectorDefinition, vector.getValue(), 1);
            assertEquals(1, nearest.count(), at);
            assertEquals(vector.getKey(), nearest.nodeKeyAt(0), at);
          }
          changeLog(reader.getStorageEngineReader(), revision, at);
        }
      }
    }
  }

  private void document(final JsonNodeReadOnlyTrx reader, final State state, final String at) {
    assertTrue(reader.moveTo(arrayKey), at);
    assertEquals(state.records.size(), reader.getChildCount(), at);
    boolean more = reader.moveToFirstChild();
    for (final Map.Entry<Long, Rec> entry : state.records.entrySet()) {
      assertTrue(more, at);
      final long key = entry.getKey();
      final Rec rec = entry.getValue();
      assertEquals(key, reader.getNodeKey(), at);
      assertArrayEquals(rec.keys, withKeys(reader, key, rec).keys, at);
      reader.moveTo(rec.keys[HITS]);
      assertEquals(rec.hits, reader.getNumberValue().longValue(), at);
      reader.moveTo(rec.keys[PRICE]);
      assertEquals(rec.price, reader.getNumberValue().longValue(), at);
      reader.moveTo(rec.keys[HI]);
      assertEquals(time(rec.hi), reader.getValue(), at);
      if (rec.zone != null) {
        reader.moveTo(rec.keys[ZONE]);
        assertEquals(rec.zone, reader.getValue(), at);
      }
      for (int field = 0; field < MORE.size(); field++) {
        if (rec.more[field] == null) {
          continue;
        }
        reader.moveTo(rec.keys[FIELDS.size() + field]);
        assertEquals(rec.more[field], isNumber(field)
            ? reader.getNumberValue().toString()
            : reader.getValue(), at + ", " + MORE.get(field));
      }
      reader.moveTo(key);
      more = reader.moveToRightSibling();
    }
  }

  /** The path summary counts the fields by the name that they have in this revision. */
  private static void paths(final JsonResourceSession session, final State state, final int revision, final String at) {
    final Map<String, Long> expected = new TreeMap<>();
    for (final Rec rec : state.records.values()) {
      for (int field = 0; field < rec.keys.length; field++) {
        if (rec.keys[field] >= 0) {
          expected.merge(field < FIELDS.size()
              ? FIELDS.get(field)
              : MORE.get(field - FIELDS.size()), 1L, Long::sum);
        }
      }
    }
    final Map<String, Long> stored = new TreeMap<>();
    try (PathSummaryReader summary = session.openPathSummary(revision)) {
      summary.moveToDocumentRoot();
      for (final var axis = new DescendantAxis(summary); axis.hasNext();) {
        axis.nextLong();
        if (summary.getPathKind() != NodeKind.ARRAY) {
          stored.merge(summary.getName().getLocalName(), (long) summary.getReferences(), Long::sum);
        }
      }
    }
    assertEquals(expected, stored, at + ", the path summary");
  }

  private void indexes(final JsonIndexController controller, final JsonNodeReadOnlyTrx reader, final State state,
      final String at) throws Exception {
    final StorageEngineReader storage = reader.getStorageEngineReader();
    final IndexDef names = controller.getIndexes().getIndexDef(PageConstants.JSON_NAME_INDEX_OFFSET, IndexType.NAME);
    final IndexDef paths = controller.getIndexes().getIndexDef(0, IndexType.PATH);
    final IndexDef values = controller.getIndexes().getIndexDef(priceIndex, IndexType.CAS);
    assertEquals(keys(state, ZONE, rec -> rec.zone != null),
        collect(controller.openNameIndex(storage, names, controller.createNameFilter(Set.of("zone")))), at);
    assertEquals(keys(state, FIELDS.size() + AREA, rec -> rec.more[AREA] != null),
        collect(controller.openNameIndex(storage, names, controller.createNameFilter(Set.of("area")))), at);
    assertEquals(keys(state, ZONE, rec -> rec.zone != null),
        collect(controller.openPathIndex(storage, paths, controller.createPathFilter(Set.of("/[]/zone"), reader))), at);
    assertEquals(keys(state, HITS, rec -> true),
        collect(controller.openNameIndex(storage, names, controller.createNameFilter(Set.of("hits")))), at);
    assertEquals(keys(state, PRICE, rec -> true),
        collect(controller.openPathIndex(storage, paths, controller.createPathFilter(Set.of("/[]/price"), reader))),
        at);
    for (final long price : new long[] {-40, -17, 0, 23, 39}) {
      assertEquals(keys(state, PRICE, rec -> rec.price == price),
          collect(controller.openCASIndex(storage, values, controller.createCASFilter(Set.of("/[]/price"),
              new Int64(price), SearchMode.EQUAL, new JsonPCRCollector(reader)))),
          at + ", price " + price);
    }
    assertEquals(keys(state, PRICE, rec -> rec.price > 20),
        collect(controller.openCASIndex(storage, values, controller.createCASFilter(Set.of("/[]/price"), new Int64(20),
            SearchMode.GREATER, new JsonPCRCollector(reader)))),
        at);
  }

  /** The revisions of a record's number are those in which the model sees it change, appear or go. */
  private void nodeHistory(final JsonNodeReadOnlyTrx reader, final int revision, final String at) {
    int checked = 0;
    for (final Map.Entry<Long, Rec> entry : history.get(revision).records.entrySet()) {
      if (checked++ % 7 != revision % 7) {
        continue;
      }
      final long key = entry.getKey();
      final List<Integer> expected = new ArrayList<>();
      Long before = null;
      for (int past = 1; past <= revision; past++) {
        final Rec rec = history.get(past).records.get(key);
        final Long now = rec == null
            ? null
            : rec.hits;
        if (!Objects.equals(before, now)) {
          expected.add(past);
        }
        before = now;
      }
      final int[] stored = RecordRevisionsLookup.revisionsFor(reader, entry.getValue().keys[HITS]);
      assertNotNull(stored, at);
      assertEquals(expected, Arrays.stream(stored).boxed().toList(), at + ", record " + key);
    }
  }

  /**
   * A slab lists at least the records that differ from its base revision. A record that a commit
   * touched and left as it was may be listed too; every row has the values of its revision.
   */
  private void changeLog(final StorageEngineReader storage, final int revision, final String at) {
    final ChangeLogSlab slab = ChangeLogStorage.read(storage, 0, revision);
    if (revision == 1) {
      assertEquals(List.of(), slab.entries(), at + ": the revision that declares the log starts it");
      return;
    }
    final Map<Long, Rec> before = history.get(slab.baseRevision()).records;
    final Map<Long, Rec> after = history.get(revision).records;
    final Set<Long> expected = new TreeSet<>(before.keySet());
    expected.addAll(after.keySet());
    expected.removeIf(key -> after.containsKey(key)
        ? after.get(key).sameValues(before.get(key))
        : !before.containsKey(key));
    final Set<Long> logged = new TreeSet<>();
    for (final ChangeLogSlab.Entry entry : slab.entries()) {
      logged.add(entry.record());
      row(before.get(entry.record()), entry.before(), at);
      row(after.get(entry.record()), entry.after(), at);
    }
    expected.removeAll(logged);
    assertEquals(Set.of(), expected, at + ", not in the change log on " + slab.baseRevision());
  }

  private static void row(final @Nullable Rec rec, final ChangeLogSlab.@Nullable Row row, final String at) {
    if (rec == null || row == null) {
      assertTrue(rec == null && row == null, at + ", a row on one side only");
      return;
    }
    assertEquals(rec.id, row.numbers[0], at);
    assertEquals(rec.zone, row.text[ZONE], at);
    assertEquals(rec.hits, row.numbers[HITS], at);
    assertEquals(rec.price, row.numbers[PRICE], at);
    assertEquals(time(rec.hi), row.text[HI], at);
  }

  // ---------------------------------------------------------------------------------------------
  // Reading through queries
  // ---------------------------------------------------------------------------------------------

  private void queries(final SplittableRandom random) {
    Databases.clearGlobalCaches();
    final long served = TemporalAggregateRoute.servedCount();
    try (var store = BasicJsonDBStore.newBuilder().location(directory.toPath()).build();
        var context = SirixQueryContext.createWithJsonStore(store);
        var chain = SirixCompileChain.createWithJsonStore(store)) {
      for (int revision = 1; revision < history.size(); revision++) {
        final State state = history.get(revision);
        final long point = START + random.nextLong(2 * VALID_SPAN);
        final String at = "revision " + revision + ", valid at " + time(point);
        final String slice = "jn:open-bitemporal('" + DATABASE + "','" + RESOURCE + "',xs:dateTime('"
            + time(state.committed + 5) + "'),xs:dateTime('" + time(point) + "'))";
        assertEquals(
            new TreeSet<>(state.records.values().stream().filter(rec -> rec.validAt(point)).map(Rec::id).toList()),
            numbers(run(chain, context, "for $r in " + slice + " return $r.id")), at);
        assertEquals(groups(state, rec -> rec.validAt(point)), run(chain, context, grouped(slice)), at);
        final String document = "jn:doc('" + DATABASE + "','" + RESOURCE + "'," + revision + ")[]";
        assertEquals(groups(state, rec -> true), run(chain, context, grouped(document)), at);
        assertEquals(
            new TreeSet<>(state.records.values()
                                       .stream()
                                       .filter(rec -> rec.price > 30 && "zone-3".equals(rec.zone))
                                       .map(Rec::hits)
                                       .toList()),
            numbers(run(chain, context,
                "for $r in " + document + " where $r.price gt 30 and $r.zone eq 'zone-3' return $r.hits")),
            at);
        moreQueries(chain, context, state, document, random, at);
      }
    }
    assertTrue(TemporalAggregateRoute.servedCount() > served, "The stored aggregates must answer");
  }

  /** Scans that compare the packed columns, and one that reads a text out of its page. */
  private static void moreQueries(final SirixCompileChain chain, final SirixQueryContext context, final State state,
      final String document, final SplittableRandom random, final String at) {
    final List<Rec> records = List.copyOf(state.records.values());
    final Rec one = records.get(random.nextInt(records.size()));
    for (int field = 0; field < MORE.size(); field++) {
      if (one.more[field] == null) {
        continue;
      }
      final int asked = field;
      final String literal = isNumber(field)
          ? one.more[field]
          : "'" + one.more[field] + "'";
      assertEquals(ids(records, rec -> Objects.equals(rec.more[asked], one.more[asked])), numbers(run(chain, context,
          "for $r in " + document + " where $r." + MORE.get(field) + " eq " + literal + " return $r.id")),
          at + ", " + MORE.get(field));
    }
    final BigDecimal amount = new BigDecimal(one.more[AMOUNT]);
    assertEquals(ids(records, rec -> new BigDecimal(rec.more[AMOUNT]).compareTo(amount) > 0),
        numbers(run(chain, context, "for $r in " + document + " where $r.amount gt " + amount + " return $r.id")), at);
    assertEquals(ids(records, rec -> rec.more[1].compareTo(one.more[1]) < 0 && rec.more[BRANCH].equals(one.more[BRANCH])),
        numbers(run(chain, context, "for $r in " + document + " where $r.account lt '" + one.more[1]
            + "' and $r.branch eq '" + one.more[BRANCH] + "' return $r.id")),
        at);
    assertEquals(records.stream().mapToLong(rec -> rec.more[NOTE].codePoints().count()).sum(),
        Long.parseLong(run(chain, context, "sum(for $r in " + document + " return string-length($r.note))").trim()), at);
  }

  private static Set<Long> ids(final List<Rec> records, final Predicate<Rec> filter) {
    return new TreeSet<>(records.stream().filter(filter).map(Rec::id).toList());
  }

  private static String grouped(final String source) {
    return "for $r in " + source + " let $z := $r.zone, $p := $r.price group by $z "
        + "let $n := count($r), $s := sum($p), $l := min($p), $h := max($p) order by $z "
        + "return {\"z\":$z,\"n\":$n,\"s\":$s,\"l\":$l,\"h\":$h}";
  }

  private static String groups(final State state, final Predicate<Rec> filter) {
    final TreeMap<String, long[]> groups = new TreeMap<>();
    for (final Rec rec : state.records.values()) {
      if (filter.test(rec)) {
        final long[] group = groups.computeIfAbsent(rec.zone == null
            ? ""
            : rec.zone, ignored -> new long[] {0, 0, Long.MAX_VALUE, Long.MIN_VALUE});
        group[0]++;
        group[1] += rec.price;
        group[2] = Math.min(group[2], rec.price);
        group[3] = Math.max(group[3], rec.price);
      }
    }
    final List<String> rows = new ArrayList<>();
    groups.forEach((zone, group) -> rows.add("{\"z\":" + (zone.isEmpty()
        ? "null"
        : "\"" + zone + "\"") + ",\"n\":" + group[0] + ",\"s\":" + group[1] + ",\"l\":" + group[2] + ",\"h\":"
        + group[3] + "}"));
    return String.join(" ", rows);
  }

  private static Set<Long> numbers(final String text) {
    final Set<Long> numbers = new TreeSet<>();
    if (!text.isBlank()) {
      for (final String number : text.trim().split("\\s+")) {
        assertTrue(numbers.add(Long.parseLong(number)), "a value twice");
      }
    }
    return numbers;
  }

  private static String run(final SirixCompileChain chain, final SirixQueryContext context, final String text) {
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    try (PrintStream printer = new PrintStream(out, true, StandardCharsets.UTF_8)) {
      new Query(chain, text).serialize(context, printer);
    }
    return out.toString(StandardCharsets.UTF_8);
  }

  private static Set<Long> keys(final State state, final int field, final Predicate<Rec> filter) {
    return new TreeSet<>(state.records.values().stream().filter(filter).map(rec -> rec.keys[field]).toList());
  }

  private static Set<Long> collect(final Iterator<NodeReferences> hits) {
    final Set<Long> keys = new TreeSet<>();
    while (hits.hasNext()) {
      final LongIterator postings = hits.next().getNodeKeys().getLongIterator();
      while (postings.hasNext()) {
        keys.add(postings.next());
      }
    }
    return keys;
  }

  private static Path<QNm> path(final String text) {
    return Path.parse(text, PathParser.Type.JSON);
  }

  private static String time(final long second) {
    return Instant.ofEpochSecond(second).toString();
  }
}
