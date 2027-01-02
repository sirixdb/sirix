package io.sirix.durability;

import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.Path;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.DatabaseType;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.JsonIndexController;
import io.sirix.access.trx.node.json.objectvalue.ArrayValue;
import io.sirix.access.trx.node.json.objectvalue.BooleanValue;
import io.sirix.access.trx.node.json.objectvalue.NullValue;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.access.trx.node.json.objectvalue.ObjectRecordValue;
import io.sirix.access.trx.node.json.objectvalue.ObjectValue;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.durability.JsonModel.Kind;
import io.sirix.durability.JsonModel.Node;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.aggregate.DerivedIndexTestSupport;
import io.sirix.index.aggregate.TemporalAggregateDeclarations;
import io.sirix.index.vector.VectorIndex;
import io.sirix.index.vector.json.JsonVectorIndexImpl;
import io.sirix.io.StorageType;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.StringCompressionType;
import io.sirix.settings.VersioningType;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.file.Files;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.TreeMap;

/**
 * A resource with an index of every kind, written by a random history, and beside it a model of
 * every revision in plain Java objects. The seed decides everything that is written, so a failure
 * is repeated by its seed.
 */
public final class StoredHistory implements ModelledHistory {

  /**
   * What decides a history. {@code records} are there after the first commit. With
   * {@code symbolTables} the texts are compressed, and each record has phrases that give a table
   * something to learn. The dictionaries of the projection are switched by
   * {@link Phrases#withDictionaries}.
   */
  public record Plan(VersioningType versioning, int window, long seed, int records, int longestText,
      boolean symbolTables) {
    public Plan(final VersioningType versioning, final int window, final long seed, final int records,
        final int longestText) {
      this(versioning, window, seed, records, longestText, false);
    }

    @Override
    public String toString() {
      return "seed " + seed + ", " + versioning + ", window " + window + ", " + records + " records, text up to "
          + longestText + (symbolTables
              ? ", with symbol tables"
              : "");
    }
  }

  /** The content of one revision. */
  static final class State {
    final Node document;
    final TreeMap<Long, float[]> vectors;

    State(final Node document, final TreeMap<Long, float[]> vectors) {
      this.document = document;
      this.vectors = vectors;
    }

    State copy() {
      return new State(document.copy(), new TreeMap<>(vectors));
    }
  }

  public static final String RESOURCE = "records";
  static final int DIMENSION = 4;
  static final long START = Instant.parse("2024-01-01T07:11:13Z").getEpochSecond();
  static final long VALID_SPAN = 200L * 86_400;
  static final List<String> COLUMNS =
      List.of("id", "zone", "hits", "price", "num", "text", "note", "stamp", "lo", "hi");
  private static final List<Type> COLUMN_TYPES =
      List.of(Type.LON, Type.STR, Type.LON, Type.LON, Type.DEC, Type.STR, Type.STR, Type.DATI, Type.STR, Type.STR);
  static final int PRICE_INDEX = 0;
  static final int TEXT_INDEX = 1;
  static final int NUM_INDEX = 2;
  static final VectorIndex VECTORS = new JsonVectorIndexImpl();
  static final IndexDef VECTOR_DEFINITION = IndexDefs.createVectorIdxDef(DIMENSION, "L2", Set.of(path("/[]/embedding")),
      16, 200, 200, 0, IndexDef.DbType.JSON);

  final Plan plan;
  final java.nio.file.Path location;
  final String resource;
  /** Without vectors the history can be exported (FMT-702). */
  private final boolean withVectors;
  /** Index 0 is the empty revision of the bootstrap. */
  final List<State> revisions = new ArrayList<>();
  private final SplittableRandom random;
  private long unique = 1_000_000;
  private long write;

  public StoredHistory(final Plan plan, final java.nio.file.Path location) {
    this(plan, location, RESOURCE);
  }

  /** The history of one resource; {@link #create} makes the database unless another one did. */
  public StoredHistory(final Plan plan, final java.nio.file.Path location, final String resource) {
    this(plan, location, resource, true);
  }

  private StoredHistory(final Plan plan, final java.nio.file.Path location, final String resource,
      final boolean withVectors) {
    this.withVectors = withVectors;
    this.plan = plan;
    this.location = location;
    this.resource = resource;
    random = new SplittableRandom(plan.seed);
  }

  /** The same history without the vector index, before it is created. */
  public StoredHistory withoutVectors() {
    return new StoredHistory(plan, location, resource, false);
  }

  /** This history up to {@code newest}, to be continued in a copy of the store at another place. */
  @Override
  public StoredHistory continuedAt(final java.nio.file.Path copy, final int newest) {
    final StoredHistory continued = new StoredHistory(plan, copy, resource, withVectors);
    continued.revisions.addAll(revisions.subList(0, newest + 1));
    continued.unique = unique + 1_000_000;
    continued.write = write + 1_000_000;
    return continued;
  }

  static Path<QNm> path(final String text) {
    return Path.parse(text, PathParser.Type.JSON);
  }

  @Override
  public void revertedElsewhere(final int revision) {
    revisions.add(revisions.get(revision).copy());
  }

  @Override
  public int newestRevision() {
    return revisions.size() - 1;
  }

  // ---------------------------------------------------------------------------------------------
  // Writing
  // ---------------------------------------------------------------------------------------------

  @Override
  public void create() {
    if (!Files.exists(location)) {
      Databases.createJsonDatabase(new DatabaseConfiguration(location));
    }
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(location)) {
      database.createResource(ResourceConfiguration.newBuilder(resource)
                                                   .storageType(StorageType.FILE_CHANNEL)
                                                   .versioningApproach(plan.versioning)
                                                   .stringCompressionType(plan.symbolTables
                                                       ? StringCompressionType.FSST
                                                       : StringCompressionType.NONE)
                                                   .maxNumberOfRevisionsToRestore(plan.window)
                                                   .useDeweyIDs(random.nextBoolean())
                                                   .storeNodeHistory(true)
                                                   .storeChildCount(true)
                                                   .buildPathSummary(true)
                                                   .buildPathStatistics(random.nextBoolean())
                                                   .validTimePaths("lo", "hi")
                                                   .storeDiffs(false)
                                                   .build());
      try (JsonResourceSession session = database.beginResourceSession(resource);
          JsonNodeTrx writer = session.beginNodeTrx()) {
        final Node array = new Node(null, Kind.ARRAY, null);
        for (int recordIndex = 0; recordIndex < plan.records; recordIndex++) {
          array.children.add(record());
        }
        final Node document = new Node(null, Kind.ARRAY, null);
        document.key = 0;
        document.children.add(array);
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(array.json()), JsonNodeTrx.Commit.NO);
        writer.moveToDocumentRoot();
        writer.moveToFirstChild();
        learn(writer, array);
        final State state = new State(document, new TreeMap<>());
        declareIndexes(session, writer);
        for (int vector = 0; vector < 6; vector++) {
          addVector(writer, state);
        }
        revisions.add(new State(new Node(null, Kind.ARRAY, null), new TreeMap<>()));
        writer.commit();
        revisions.add(state);
        DerivedIndexTestSupport.await(session);
      }
    }
  }

  private void declareIndexes(final JsonResourceSession session, final JsonNodeTrx writer) {
    final JsonIndexController controller = session.getWtxIndexController(writer.getRevisionNumber());
    controller.createIndexes(Set.of(IndexDefs.createNameIdxDef(0, IndexDef.DbType.JSON),
        IndexDefs.createPathIdxDef(Set.of(path("/[]/price"), path("/[]/zone"), path("/[]/tags/[]")), 0,
            IndexDef.DbType.JSON),
        IndexDefs.createCASIdxDef(false, Type.LON, Set.of(path("/[]/price")), PRICE_INDEX, IndexDef.DbType.JSON),
        IndexDefs.createCASIdxDef(false, Type.STR, Set.of(path("/[]/text")), TEXT_INDEX, IndexDef.DbType.JSON),
        IndexDefs.createCASIdxDef(false, Type.DEC, Set.of(path("/[]/num")), NUM_INDEX, IndexDef.DbType.JSON),
        IndexDefs.createValidTimeIdxDef(Set.of(path("/[]/lo"), path("/[]/hi")), 0, IndexDef.DbType.JSON),
        IndexDefs.createProjectionIdxDef(path("/[]"), COLUMNS.stream().map(name -> path("/[]/" + name)).toList(),
            COLUMN_TYPES, 0, IndexDef.DbType.JSON)),
        writer);
    TemporalAggregateDeclarations.declare(controller, writer, "/[]", List.of("zone"),
        List.of("count(*)", "sum(price)", "min(price)", "max(price)"));
    if (withVectors) {
      VECTORS.createIndex(writer.getStorageEngineWriter(), VECTOR_DEFINITION, DatabaseType.JSON);
    }
  }

  @Override
  public long everyRevision(final java.nio.file.Path store, final int newest, final String what,
      final boolean recovered) {
    return StoredHistoryCheck.everyRevision(this, store, newest, what, recovered);
  }

  @Override
  public Phrases.Use valuePageUse() {
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(location);
        JsonResourceSession session = database.beginResourceSession(resource);
        JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
      return Phrases.Use.of(reader.getStorageEngineReader());
    }
  }

  /** Opens a store after a crash, which repairs it, and lets the derived indexes catch up. */
  @Override
  public int recoveredRevision(final java.nio.file.Path crashed) {
    Databases.clearGlobalCaches();
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(crashed);
        JsonResourceSession session = database.beginResourceSession(resource)) {
      DerivedIndexTestSupport.await(session);
      return session.getMostRecentRevisionNumber();
    }
  }

  /**
   * Opens the store, writes what leads to one more revision, or takes revisions away, and closes it.
   *
   * @return what it did, for the report of a failure
   */
  @Override
  public String step() {
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(location);
        JsonResourceSession session = database.beginResourceSession(resource);
        JsonNodeTrx writer = session.beginNodeTrx()) {
      return step(session, writer);
    }
  }

  String step(final JsonResourceSession session, final JsonNodeTrx writer) {
    State state = revisions.getLast().copy();
    final int kind = random.nextInt(14);
    if (kind == 0 && revisions.size() > 5) {
      final int target = newestRevision() - random.nextInt(1, 4);
      writer.truncateTo(target);
      revisions.subList(target + 1, revisions.size()).clear();
      // The derived resource is truncated in the background, and a reader that comes meanwhile has none.
      DerivedIndexTestSupport.await(session);
      return "truncate to " + target;
    }
    final StringBuilder what = new StringBuilder();
    if (kind == 1) {
      edit(writer, state.copy(), 1 + random.nextInt(30));
      writer.rollback();
      what.append("rollback, ");
    }
    if (kind == 2 || kind == 3) {
      final int target = 1 + random.nextInt(newestRevision());
      writer.revertTo(target);
      state = revisions.get(target).copy();
      what.append("revert to ").append(target).append(", ");
    }
    final int edits = switch (kind) {
      case 2, 4 -> 0;
      case 5 -> 2 * plan.records;
      case 6, 7, 8 -> 1;
      default -> 1 + random.nextInt(40);
    };
    edit(writer, state, edits);
    if (plan.symbolTables && kind != 2 && kind != 4) {
      phrases(writer, state);
      what.append("new phrases, ");
    }
    if (random.nextInt(4) == 0) {
      addVector(writer, state);
    }
    writer.commit();
    revisions.add(state);
    DerivedIndexTestSupport.await(session);
    return what.append("commit of ").append(edits).append(" edits").toString();
  }

  private void edit(final JsonNodeTrx writer, final State state, final int edits) {
    final Node array = state.document.children.getFirst();
    for (int edit = 0; edit < edits; edit++) {
      if (array.children.size() < 2) {
        insert(writer, array);
        continue;
      }
      final Node recordNode = array.children.get(random.nextInt(array.children.size()));
      switch (random.nextInt(16)) {
        case 0 -> {
          writer.moveTo(recordNode.key);
          writer.remove();
          array.children.remove(recordNode);
        }
        case 1 -> insert(writer, array);
        case 2 -> move(writer, array, recordNode);
        case 3, 4 -> zone(writer, recordNode);
        case 5 -> {
          final long lo = Instant.parse(recordNode.always("lo").text()).getEpochSecond();
          text(writer, recordNode.always("hi"), time(lo + 1 + random.nextLong(VALID_SPAN)));
        }
        case 6 -> number(writer, recordNode.always("price"), Long.toString(random.nextLong(-40, 40)));
        case 7, 8 -> number(writer, recordNode.always("num"), OddValues.number(random));
        case 9, 10 -> text(writer, recordNode.always("text"), OddValues.text(random));
        case 11 -> note(writer, recordNode);
        case 12 -> tags(writer, recordNode.always("tags"));
        case 13 -> text(writer, recordNode.always("stamp"), stamp());
        default -> number(writer, recordNode.always("hits"), Long.toString(++unique));
      }
    }
  }

  /** Puts phrases of the era into some records, or into all of them. */
  private void phrases(final JsonNodeTrx writer, final State state) {
    final int share = 1 + random.nextInt(3);
    for (final Node recordNode : state.document.children.getFirst().children) {
      if (random.nextInt(share) == 0) {
        for (final Node phrase : recordNode.always("phrases").children) {
          text(writer, phrase, Phrases.of(random, era()));
        }
      }
    }
  }

  /** The vocabulary changes with every second revision. */
  private int era() {
    return revisions.size() / 2;
  }

  private void insert(final JsonNodeTrx writer, final Node array) {
    final Node recordNode = record();
    final int at = array.children.isEmpty()
        ? 0
        : random.nextInt(4) == 0
            ? random.nextInt(array.children.size())
            : array.children.size();
    if (at == 0) {
      writer.moveTo(array.key);
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(recordNode.json()), JsonNodeTrx.Commit.NO);
    } else {
      writer.moveTo(array.children.get(at - 1).key);
      writer.insertSubtreeAsRightSibling(JsonShredder.createStringReader(recordNode.json()), JsonNodeTrx.Commit.NO);
    }
    array.children.add(at, recordNode);
    learn(writer, recordNode);
  }

  private void move(final JsonNodeTrx writer, final Node array, final Node recordNode) {
    final Node neighbour = array.children.get(random.nextInt(array.children.size()));
    if (random.nextInt(4) == 0) {
      if (array.children.getFirst() == recordNode) {
        return;
      }
      writer.moveTo(array.key);
      writer.moveSubtreeToFirstChild(recordNode.key);
      array.children.remove(recordNode);
      array.children.addFirst(recordNode);
    } else {
      final int of = array.children.indexOf(recordNode);
      final int to = array.children.indexOf(neighbour);
      if (to == of || to == of - 1) {
        return;
      }
      writer.moveTo(neighbour.key);
      writer.moveSubtreeToRightSibling(recordNode.key);
      array.children.remove(recordNode);
      array.children.add(array.children.indexOf(neighbour) + 1, recordNode);
    }
  }

  private void zone(final JsonNodeTrx writer, final Node recordNode) {
    final Node zone = recordNode.member("zone");
    if (zone == null) {
      final Node inserted = JsonModel.string("zone", zoneName());
      writer.moveTo(recordNode.key);
      writer.insertObjectRecordAsFirstChild("zone", new StringValue(inserted.value));
      recordNode.children.addFirst(inserted);
      learn(writer, recordNode);
    } else if (random.nextInt(4) == 0) {
      writer.moveTo(zone.key);
      writer.remove();
      recordNode.children.remove(zone);
    } else {
      text(writer, zone, zoneName());
    }
  }

  /** A member whose text has any size; now and then its value is not a text. */
  private void note(final JsonNodeTrx writer, final Node recordNode) {
    final Node note = recordNode.member("note");
    if (note != null && note.kind == Kind.STRING && random.nextInt(4) != 0) {
      text(writer, note, OddValues.anySize(random, plan.longestText));
      return;
    }
    if (note != null) {
      writer.moveTo(note.key);
      writer.remove();
      recordNode.children.remove(note);
    }
    if (random.nextInt(8) != 0) {
      final Node inserted = noteValue();
      inserted.binary = false;
      inserted.children.forEach(member -> member.binary = false);
      writer.moveTo(recordNode.key);
      writer.insertObjectRecordAsLastChild("note", value(inserted));
      if (inserted.kind == Kind.OBJECT) {
        final long object = writer.getNodeKey();
        for (final Node member : inserted.children) {
          writer.moveTo(object);
          writer.insertObjectRecordAsLastChild(member.name, value(member));
        }
      }
      recordNode.children.add(inserted);
      learn(writer, recordNode);
    }
  }

  private void tags(final JsonNodeTrx writer, final Node tags) {
    final int size = tags.children.size();
    final int choice = random.nextInt(4);
    if (size < 2 || choice == 0) {
      final Node inserted = JsonModel.string(null, OddValues.text(random));
      writer.moveTo(tags.key);
      writer.insertStringValueAsLastChild(inserted.value);
      tags.children.add(inserted);
      inserted.key = writer.getNodeKey();
      inserted.write = ++write;
    } else if (choice == 1) {
      final Node removed = tags.children.remove(random.nextInt(size));
      writer.moveTo(removed.key);
      writer.remove();
    } else if (choice == 2) {
      final Node last = tags.children.removeLast();
      writer.moveTo(tags.key);
      writer.moveSubtreeToFirstChild(last.key);
      tags.children.addFirst(last);
    } else {
      final Node changed = tags.children.get(random.nextInt(size));
      if (changed.kind == Kind.STRING) {
        text(writer, changed, OddValues.text(random));
      } else if (changed.kind == Kind.NUMBER) {
        number(writer, changed, OddValues.number(random));
      }
    }
  }

  private void text(final JsonNodeTrx writer, final Node node, final String value) {
    if (value.equals(node.value)) {
      return;
    }
    writer.moveTo(node.key);
    writer.setStringValue(value);
    node.value = value;
    node.write = ++write;
  }

  private void number(final JsonNodeTrx writer, final Node node, final String literal) {
    if (node.number().compareTo(new BigDecimal(literal)) == 0) {
      return;
    }
    writer.moveTo(node.key);
    writer.setNumberValue(numberOf(literal));
    node.value = literal;
    node.binary = false;
    node.write = ++write;
  }

  private void addVector(final JsonNodeTrx writer, final State state) {
    if (!withVectors) {
      return;
    }
    final float[] vector = new float[DIMENSION];
    for (int lane = 0; lane < DIMENSION; lane++) {
      vector[lane] = (float) random.nextDouble(-1, 1);
    }
    final long document = ++unique;
    VECTORS.insertVector(writer.getStorageEngineWriter(), VECTOR_DEFINITION, document, vector);
    state.vectors.put(document, vector);
  }

  private static ObjectRecordValue<?> value(final Node node) {
    return switch (node.kind) {
      case STRING -> new StringValue(node.text());
      case NUMBER -> new NumberValue(numberOf(node.text()));
      case BOOLEAN -> new BooleanValue(Boolean.parseBoolean(node.text()));
      case NULL -> new NullValue();
      case OBJECT -> new ObjectValue();
      case ARRAY -> new ArrayValue();
    };
  }

  /** The smallest type that holds the literal exactly. */
  static Number numberOf(final String literal) {
    if (literal.chars().anyMatch(c -> c == '.' || c == 'e' || c == 'E')) {
      return new BigDecimal(literal);
    }
    final BigInteger integer = new BigInteger(literal);
    if (integer.bitLength() < Integer.SIZE) {
      return integer.intValue();
    }
    return integer.bitLength() < Long.SIZE
        ? (Number) integer.longValue()
        : integer;
  }

  /**
   * Takes the keys the store gave to the new nodes of {@code node}, at which the reader stands or to
   * which it can move, and leaves the keys of the others for the check of the revision.
   */
  private void learn(final JsonNodeReadOnlyTrx reader, final Node node) {
    if (node.key >= 0) {
      reader.moveTo(node.key);
    } else {
      node.key = reader.getNodeKey();
      node.write = ++write;
    }
    final long key = node.key;
    boolean more = reader.moveToFirstChild();
    for (final Node child : node.children) {
      if (!more) {
        throw new AssertionError(plan + ": node " + key + " has fewer children than were written");
      }
      final long at = reader.getNodeKey();
      learn(reader, child);
      reader.moveTo(at);
      more = reader.moveToRightSibling();
    }
    reader.moveTo(key);
  }

  // ---------------------------------------------------------------------------------------------
  // Values
  // ---------------------------------------------------------------------------------------------

  private Node record() {
    final Node recordNode = new Node(null, Kind.OBJECT, null);
    if (random.nextInt(8) != 0) {
      recordNode.children.add(JsonModel.string("zone", zoneName()));
    }
    recordNode.children.add(JsonModel.number("id", Long.toString(++unique)));
    recordNode.children.add(JsonModel.number("hits", Long.toString(++unique)));
    recordNode.children.add(JsonModel.number("price", Long.toString(random.nextLong(-40, 40))));
    recordNode.children.add(JsonModel.number("num", OddValues.number(random)));
    recordNode.children.add(JsonModel.string("text", OddValues.text(random)));
    recordNode.children.add(JsonModel.string("stamp", stamp()));
    final long lo = START + random.nextLong(VALID_SPAN);
    recordNode.children.add(JsonModel.string("lo", time(lo)));
    recordNode.children.add(JsonModel.string("hi", time(lo + 1 + random.nextLong(VALID_SPAN))));
    final Node tags = new Node("tags", Kind.ARRAY, null);
    for (int tag = random.nextInt(4); tag > 0; tag--) {
      tags.children.add(switch (random.nextInt(5)) {
        case 0 -> JsonModel.number(null, OddValues.number(random));
        case 1 -> new Node(null, Kind.BOOLEAN, Boolean.toString(random.nextBoolean()));
        case 2 -> new Node(null, Kind.NULL, null);
        default -> JsonModel.string(null, OddValues.text(random));
      });
    }
    recordNode.children.add(tags);
    if (plan.symbolTables) {
      final Node phrases = new Node("phrases", Kind.ARRAY, null);
      for (int phrase = 0; phrase < Phrases.PER_RECORD; phrase++) {
        phrases.children.add(JsonModel.string(null, Phrases.of(random, era())));
      }
      recordNode.children.add(phrases);
    }
    if (random.nextInt(3) == 0) {
      recordNode.children.add(noteValue());
    }
    return recordNode;
  }

  private Node noteValue() {
    return switch (random.nextInt(9)) {
      case 0 -> JsonModel.number("note", OddValues.number(random));
      case 1 -> new Node("note", Kind.BOOLEAN, Boolean.toString(random.nextBoolean()));
      case 2 -> new Node("note", Kind.NULL, null);
      case 3 -> {
        final Node object = new Node("note", Kind.OBJECT, null);
        object.children.add(JsonModel.string("text", OddValues.text(random)));
        object.children.add(JsonModel.number("num", OddValues.number(random)));
        yield object;
      }
      default -> JsonModel.string("note", OddValues.anySize(random, plan.longestText));
    };
  }

  private String zoneName() {
    return "zone-" + random.nextInt(7);
  }

  /** The two spellings that a column of times takes: without a zone and in UTC. */
  private String stamp() {
    final String utc = time(START + random.nextLong(VALID_SPAN));
    return random.nextInt(3) == 0
        ? utc
        : utc.substring(0, utc.length() - 1);
  }

  static String time(final long second) {
    return Instant.ofEpochSecond(second).toString();
  }
}
