/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.crash;

import io.brackit.query.atomic.Int32;
import io.brackit.query.atomic.QNm;
import io.brackit.query.atomic.Str;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.Path;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.Databases;
import io.sirix.access.trx.node.json.JsonIndexController;
import io.sirix.access.trx.node.json.objectvalue.ArrayValue;
import io.sirix.access.trx.node.json.objectvalue.BooleanValue;
import io.sirix.access.trx.node.json.objectvalue.NullValue;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.access.trx.node.json.objectvalue.ObjectRecordValue;
import io.sirix.access.trx.node.json.objectvalue.ObjectValue;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.crash.ModelDocument.Kind;
import io.sirix.crash.ModelDocument.Node;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.IndexType;
import io.sirix.index.SearchMode;
import io.sirix.index.path.json.JsonPCRCollector;
import io.sirix.index.redblacktree.keyvalue.NodeReferences;
import io.sirix.page.ForcedForms;
import io.sirix.page.row.ShapeFixture;
import io.sirix.page.row.ShapeFixture.Shape;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.VersioningType;
import it.unimi.dsi.fastutil.longs.LongOpenHashSet;
import it.unimi.dsi.fastutil.longs.LongSet;
import org.jspecify.annotations.Nullable;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.atomic.LongAdder;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertNotNull;

/**
 * A random history of a resource and the model of all its revisions. Every step is made in the store
 * and in the model; the model never reads content from the store.
 */
final class ModelHistory {

  /** How often a revision was read completely, for the line that a run ends with. */
  static final LongAdder REVISIONS_READ = new LongAdder();

  /** Where the pages go that a transaction writes ahead of its commit. */
  enum Epochs {
    /** It writes none. */
    NONE,
    /** Into the data file, with the numbers that they keep. */
    DATA_FILE,
    /** Into the spill file, from which the commit takes those that were not changed again. */
    SPILL_FILE;

    /** Each history has one of them, and each setting gets all of them. */
    static Epochs of(final int window, final long seed) {
      return values()[Math.floorMod(seed + window, values().length)];
    }
  }

  /** Which texts and numbers a history has. */
  enum Values {
    /** Of every kind, and few of them alike. */
    ANY,
    /** Such that most columns of a page can be packed (FMT-278), and some that take a column out of its form again. */
    PACKED,
    /** Sentences of a few words, which a store compresses with FSST, beside decimals and numbers of every kind. */
    WORDS
  }

  /** Before one of so many changes the pages are written into the spill file. */
  private static final int CHANGES_OF_A_SPILL = 4;

  /** A committed revision: the document, its shapes and what the first complete read said beside that. */
  static final class Revision {
    final ModelDocument document;
    /** The shapes of the history by their numbers; pages stored as rows add theirs between them. */
    final Map<Integer, Shape> shapes;
    private @Nullable List<String> notes;
    private @Nullable List<Shape> table;

    Revision(final ModelDocument document, final Map<Integer, Shape> shapes) {
      this.document = document;
      this.shapes = Map.copyOf(shapes);
    }
  }

  private static final String[] NAMES = {"a", "b", "c", "d", "e", "f"};
  /** Always a text, and in the index of texts. */
  private static final String TEXT = "s";
  /** Always an Integer, and in the index of numbers. */
  private static final String NUMBER = "n";
  private static final String[] ODD_TEXTS = {"", " ", "0", "-0", "1e5", "007", "2024-02-30", "2024-1-01", "0000-01-01",
      "2023-02-29T00:00:00", "2024-01-01T24:00:00Z", "2024-01-01T00:00:60Z", "2024-01-01T00:00:00.000Z", "2024-02-29",
      "2024-02-29T23:59:59", "2024-02-29T23:59:59Z", "9999-12-31T23:59:59.999Z", "2024-01-01t00:00:00Z", "null", "true",
      "\u0000", "\u4f60\u597d", "\uD83D\uDE00", "a\"b\\c\n\t", "9223372036854775808", "NaN"};
  private static final Number[] ODD_NUMBERS = {0, -1, Integer.MIN_VALUE, Integer.MAX_VALUE, 0L, -1L, Long.MIN_VALUE,
      Long.MAX_VALUE, 1L << 56, (1L << 56) - 1, 0.0, -0.0, 0.1, Double.MIN_VALUE, Double.MAX_VALUE, 1.5f, -0.0f,
      Float.MIN_VALUE, new BigDecimal("1.50"), new BigDecimal("1.5"), new BigDecimal("1E+400"), new BigDecimal("-1E-400"),
      new BigInteger("9223372036854775808"), BigInteger.TWO.pow(700).negate(), BigInteger.TEN.pow(3_000)};

  /** Of so many values one does not fit the others of its field. */
  private static final int VALUES_OF_AN_ODD_ONE = 12;
  private static final String[] FEW = {"0f3a9c5e", "77b1d204", "c0ffee00", "deadbeef"};
  private static final String[] WORDS = {"revision", "commit", "the page of", "a record", "stored", "is read", "again", "after"};
  private static final String LOWER = "abcdefghijklmnopqrstuvwxyz234567";

  private final Values values;
  private @Nullable Map<String, List<String>> repeatedTexts;
  private boolean repeatsTexts;
  private final Random random;
  private final Epochs epochs;
  /** On its own, so that a history has the same changes wherever its pages go. */
  private final Random spills;
  /** Element r is revision r; element 0 is the empty resource. */
  final List<@Nullable Revision> revisions = new ArrayList<>();
  final List<String> log = new ArrayList<>();
  private ModelDocument document = new ModelDocument(new Node(Kind.ARRAY, null, null));
  private Map<Integer, Shape> shapes = new HashMap<>();
  private int nextShape;

  ModelHistory(final long seed, final VersioningType versioning, final int window, final Epochs epochs,
      final Values values) {
    this.values = values;
    random = new Random(seed * 1_000 + versioning.ordinal() * 100L + window);
    this.epochs = epochs;
    spills = new Random(seed);
    revisions.add(null);
  }

  int newest() {
    return revisions.size() - 1;
  }

  /** The first revision: an array, the declared indexes and some records. */
  void begin(final JsonResourceSession session, final JsonNodeTrx writer) {
    writer.insertArrayAsFirstChild();
    document.root.key = writer.getNodeKey();
    final JsonIndexController controller = session.getWtxIndexController(writer.getRevisionNumber());
    controller.createIndexes(indexes(0), writer);
    for (int i = 0; i < 30; i++) {
      insertSubtree(writer, document.root);
    }
    if (random.nextBoolean()) {
      insertTable(writer);
    }
    commit(writer);
  }

  /** A list of more records than a page holds, with columns of near and of evenly spaced numbers. */
  private void insertTable(final JsonNodeTrx writer) {
    final Node table = new Node(Kind.ARRAY, null, null);
    final StringBuilder json = new StringBuilder("[");
    for (int row = 0; row < 200; row++) {
      final Node object = new Node(Kind.OBJECT, null, null);
      final int amount = random.nextInt(1_000) * 5_000;
      final String time = "2024-06-0" + (1 + row % 9) + "T10:00:00." + (100 + random.nextInt(900)) + "Z";
      object.add(0, new Node(Kind.STRING, "a", "row " + row));
      object.add(1, new Node(Kind.NUMBER, "b", 7_000_000 + row));
      object.add(2, new Node(Kind.NUMBER, "c", amount));
      object.add(3, new Node(Kind.STRING, "d", time));
      object.add(4, new Node(Kind.BOOLEAN, "e", row % 3 == 0));
      table.add(row, object);
      json.append(row == 0
          ? "{\"a\":\"row "
          : ",{\"a\":\"row ").append(row).append("\",\"b\":").append(7_000_000 + row).append(",\"c\":").append(amount)
          .append(",\"d\":\"").append(time).append("\",\"e\":").append(row % 3 == 0).append('}');
    }
    moveTo(writer, document.root);
    writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json.append(']').toString()),
        JsonNodeTrx.Commit.NO);
    moveTo(writer, document.root);
    ModelDocument.learnKeys(writer, table, writer.getFirstChildKey());
    document.root.add(0, table);
    log.add("insert a table of 200 rows");
  }

  private static Path<QNm> path(final String path) {
    return Path.parse(path, PathParser.Type.JSON);
  }

  /** Change something and commit; the store has at most one more revision afterwards. */
  void step(final JsonNodeTrx writer) {
    switch (random.nextInt(12)) {
      case 0 -> {
        log.add("empty commit");
        commit(writer);
      }
      case 1 -> revert(writer);
      case 2 -> {
        log.add("rollback");
        final ModelDocument before = document.copy();
        final Map<Integer, Shape> shapesBefore = new HashMap<>(shapes);
        for (int i = random.nextInt(8); i > 0; i--) {
          change(writer);
        }
        addShapes(writer);
        writer.rollback();
        document = before;
        shapes = shapesBefore;
      }
      default -> changeSome(writer);
    }
  }

  /** Change a few records or many, and commit. */
  void changeSome(final JsonNodeTrx writer) {
    for (int i = random.nextInt(4) == 0
        ? 60
        : 1 + random.nextInt(12); i > 0; i--) {
      change(writer);
    }
    addShapes(writer);
    commit(writer);
  }

  /** Go back to an older revision, change something and commit. */
  void revert(final JsonNodeTrx writer) {
    final int target = 1 + random.nextInt(newest());
    log.add("revert to " + target);
    writer.revertTo(target);
    final Revision revision = Objects.requireNonNull(revisions.get(target));
    // The table stays that of the newest revision, whose pages name its numbers (FMT-267).
    document = revision.document.copy();
    for (int i = random.nextInt(4); i > 0; i--) {
      change(writer);
    }
    commit(writer);
  }

  /** Change the value of every field of an object that has more than one, and commit. */
  void changeWholeRow(final JsonNodeTrx writer) {
    final List<Node> rows = document.nodes().stream().filter(node -> node.kind == Kind.OBJECT && values(node).size() > 1).toList();
    if (!rows.isEmpty()) {
      final Node row = rows.get(random.nextInt(rows.size()));
      log.add("whole row " + row);
      values(row).forEach(field -> update(writer, field));
    }
    commit(writer);
  }

  private static List<Node> values(final Node row) {
    return row.children.stream().filter(field -> !field.kind.isContainer() && field.kind != Kind.NULL).toList();
  }

  /** Build the indexes of {@link #begin} once more, from the pages that the store has now, and commit. A revert may drop them again. */
  void buildIndexes(final JsonResourceSession session, final JsonNodeTrx writer) {
    session.getWtxIndexController(writer.getRevisionNumber()).createIndexes(indexes(1), writer);
    commit(writer);
  }

  private static Set<IndexDef> indexes(final int round) {
    return Set.of(IndexDefs.createNameIdxDef(round, IndexDef.DbType.JSON),
        IndexDefs.createPathIdxDef(Set.of(), round, IndexDef.DbType.JSON),
        IndexDefs.createCASIdxDef(false, Type.STR, Set.of(path("//" + TEXT)), 2 * round, IndexDef.DbType.JSON),
        IndexDefs.createCASIdxDef(false, Type.INR, Set.of(path("//" + NUMBER)), 2 * round + 1, IndexDef.DbType.JSON));
  }

  /** The newest revision as the indexes of {@link #buildIndexes} tell it. */
  void requireBuiltIndexes(final JsonResourceSession session) {
    try (final JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(newest())) {
      requireIndexes(session, reader, Objects.requireNonNull(revisions.get(newest())).document, 1);
    }
  }

  /** Drop the newest revisions. No reader may be open. */
  void truncate(final JsonNodeTrx writer) {
    final int target = 1 + random.nextInt(newest());
    log.add("truncate to " + target);
    writer.truncateTo(target);
    // What a process keeps in memory about the dropped revisions is not what a history looks at.
    Databases.clearGlobalCaches();
    revisions.subList(target + 1, revisions.size()).clear();
    final Revision revision = Objects.requireNonNull(revisions.get(target));
    document = revision.document.copy();
    shapes = new HashMap<>(revision.shapes);
  }

  private void commit(final JsonNodeTrx writer) {
    writer.commit();
    revisions.add(new Revision(document.copy(), shapes));
    log.add("commit " + newest());
  }

  private void addShapes(final JsonNodeTrx writer) {
    for (int i = random.nextInt(3); i > 0; i--) {
      final Shape shape = ShapeFixture.named(nextShape++);
      final int number = ShapeFixture.add(writer.getStorageEngineWriter().shapeAppender(), shape);
      assertNull(shapes.put(number, shape), () -> "number " + number + " was given twice");
    }
  }

  private void change(final JsonNodeTrx writer) {
    if (epochs == Epochs.SPILL_FILE && spills.nextInt(CHANGES_OF_A_SPILL) == 0) {
      log.add("spill");
      writer.getStorageEngineWriter().asyncFlushStorageEpoch();
    }
    final List<Node> nodes = document.nodes();
    final Node node = nodes.get(random.nextInt(nodes.size()));
    final int action = random.nextInt(10);
    if (action == 0 && node.parent != null) {
      log.add("remove " + node);
      moveTo(writer, node);
      writer.remove();
      node.parent.children.remove(node);
    } else if (action == 1 && node.parent != null) {
      move(writer, node, nodes.get(random.nextInt(nodes.size())));
    } else if (action == 2 && isFree(node)) {
      rename(writer, node);
    } else if (action == 3 && node.kind == Kind.ARRAY) {
      insertSubtree(writer, node);
    } else if (node.kind.isContainer()) {
      insert(writer, node);
    } else if (node.kind != Kind.NULL) {
      update(writer, node);
    }
  }

  /** A field whose name stands for no index. */
  private static boolean isFree(final Node node) {
    return node.name != null && !node.name.equals(TEXT) && !node.name.equals(NUMBER);
  }

  private static void moveTo(final JsonNodeTrx writer, final Node node) {
    if (!writer.moveTo(node.key)) {
      throw new AssertionError(node + " is not in the store");
    }
  }

  private void rename(final JsonNodeTrx writer, final Node node) {
    final String name = NAMES[random.nextInt(NAMES.length)];
    if (!Objects.requireNonNull(node.parent).hasField(name)) {
      log.add("rename " + node + " to " + name);
      moveTo(writer, node);
      writer.setObjectKeyName(name);
      node.name = name;
    }
  }

  private void update(final JsonNodeTrx writer, final Node node) {
    final Object value = NUMBER.equals(node.name)
        ? (Object) random.nextInt(20)
        : TEXT.equals(node.name)
            ? key()
            : switch (node.kind) {
              case STRING -> text(node.name);
              case NUMBER -> number();
              default -> !(boolean) Objects.requireNonNull(node.value);
            };
    moveTo(writer, node);
    final String before = node.toString();
    node.value = value;
    log.add("update " + before + " to " + node);
    switch (value) {
      case String text -> writer.setStringValue(text);
      case Number number -> writer.setNumberValue(number);
      default -> writer.setBooleanValue((boolean) value);
    }
  }

  private void insert(final JsonNodeTrx writer, final Node parent) {
    final int position = random.nextInt(parent.children.size() + 1);
    final Node node;
    if (parent.kind == Kind.OBJECT) {
      final int name = random.nextInt(NAMES.length + 2);
      node = name == NAMES.length
          ? new Node(Kind.STRING, TEXT, key())
          : name > NAMES.length
              ? new Node(Kind.NUMBER, NUMBER, random.nextInt(20))
              : any(NAMES[name]);
      if (parent.hasField(Objects.requireNonNull(node.name))) {
        return;
      }
      final ObjectRecordValue<?> value = recordValue(node);
      if (position == 0) {
        moveTo(writer, parent);
        writer.insertObjectRecordAsFirstChild(node.name, value);
      } else if (position == parent.children.size() && random.nextBoolean()) {
        moveTo(writer, parent);
        writer.insertObjectRecordAsLastChild(node.name, value);
      } else {
        moveTo(writer, parent.children.get(position - 1));
        writer.insertObjectRecordAsRightSibling(node.name, value);
      }
    } else {
      node = any(null);
      if (position == 0) {
        moveTo(writer, parent);
        insertFirst(writer, node);
      } else {
        moveTo(writer, parent.children.get(position - 1));
        insertRight(writer, node);
      }
    }
    node.key = writer.getNodeKey();
    parent.add(position, node);
    log.add("insert " + node + " at " + position + " of " + parent);
  }

  private Node any(final @Nullable String name) {
    return switch (random.nextInt(8)) {
      case 0 -> new Node(Kind.OBJECT, name, null);
      case 1 -> new Node(Kind.ARRAY, name, null);
      case 2 -> new Node(Kind.BOOLEAN, name, random.nextBoolean());
      case 3 -> new Node(Kind.NULL, name, null);
      case 4, 5 -> new Node(Kind.NUMBER, name, number());
      default -> new Node(Kind.STRING, name, text(name));
    };
  }

  private static ObjectRecordValue<?> recordValue(final Node node) {
    return switch (node.kind) {
      case OBJECT -> new ObjectValue();
      case ARRAY -> new ArrayValue();
      case STRING -> new StringValue((String) Objects.requireNonNull(node.value));
      case NUMBER -> new NumberValue((Number) Objects.requireNonNull(node.value));
      case BOOLEAN -> new BooleanValue((boolean) Objects.requireNonNull(node.value));
      case NULL -> new NullValue();
    };
  }

  private static void insertFirst(final JsonNodeTrx writer, final Node node) {
    switch (node.kind) {
      case OBJECT -> writer.insertObjectAsFirstChild();
      case ARRAY -> writer.insertArrayAsFirstChild();
      case STRING -> writer.insertStringValueAsFirstChild((String) Objects.requireNonNull(node.value));
      case NUMBER -> writer.insertNumberValueAsFirstChild((Number) Objects.requireNonNull(node.value));
      case BOOLEAN -> writer.insertBooleanValueAsFirstChild((boolean) Objects.requireNonNull(node.value));
      case NULL -> writer.insertNullValueAsFirstChild();
    }
  }

  private static void insertRight(final JsonNodeTrx writer, final Node node) {
    switch (node.kind) {
      case OBJECT -> writer.insertObjectAsRightSibling();
      case ARRAY -> writer.insertArrayAsRightSibling();
      case STRING -> writer.insertStringValueAsRightSibling((String) Objects.requireNonNull(node.value));
      case NUMBER -> writer.insertNumberValueAsRightSibling((Number) Objects.requireNonNull(node.value));
      case BOOLEAN -> writer.insertBooleanValueAsRightSibling((boolean) Objects.requireNonNull(node.value));
      case NULL -> writer.insertNullValueAsRightSibling();
    }
  }

  /** A record like many others: the form has rows of one shape only with these. */
  private void insertSubtree(final JsonNodeTrx writer, final Node array) {
    if (values != Values.ANY) {
      // A store has no symbol table before a transaction has 64 texts to make it from.
      final int least = values == Values.WORDS
          ? 17
          : 1;
      for (int i = least + random.nextInt(12); i > 0; i--) {
        insertPackedRecord(writer, array);
      }
      return;
    }
    final String key = key();
    final int number = random.nextInt(20);
    final String time = "2024-0" + (1 + random.nextInt(9)) + "-01T0" + random.nextInt(10) + ":00:0" + random.nextInt(10)
        + "Z";
    final Node object = new Node(Kind.OBJECT, null, null);
    object.add(0, new Node(Kind.STRING, TEXT, key));
    object.add(1, new Node(Kind.NUMBER, NUMBER, number));
    object.add(2, new Node(Kind.STRING, "a", time));
    final Node inner = new Node(Kind.OBJECT, "b", null);
    inner.add(0, new Node(Kind.BOOLEAN, "c", true));
    inner.add(1, new Node(Kind.NULL, "d", null));
    final Node list = new Node(Kind.ARRAY, "e", null);
    list.add(0, new Node(Kind.STRING, null, "x"));
    list.add(1, new Node(Kind.STRING, null, "y" + number));
    inner.add(2, list);
    object.add(3, inner);
    moveTo(writer, array);
    writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"" + TEXT + "\":\"" + key + "\",\"" + NUMBER
        + "\":" + number + ",\"a\":\"" + time + "\",\"b\":{\"c\":true,\"d\":null,\"e\":[\"x\",\"y" + number + "\"]}}"),
        JsonNodeTrx.Commit.NO);
    moveTo(writer, array);
    ModelDocument.learnKeys(writer, object, writer.getFirstChildKey());
    array.add(0, object);
    log.add("insert subtree " + object.key + " into " + array);
  }

  /** A record whose fields have values as the others of their name. */
  private void insertPackedRecord(final JsonNodeTrx writer, final Node array) {
    final Node object = new Node(Kind.OBJECT, null, null);
    final StringBuilder json = new StringBuilder("{\"" + TEXT + "\":\"");
    final String key = key();
    final int number = random.nextInt(20);
    json.append(key).append("\",\"" + NUMBER + "\":").append(number);
    object.add(0, new Node(Kind.STRING, TEXT, key));
    object.add(1, new Node(Kind.NUMBER, NUMBER, number));
    for (final String name : new String[] {"a", "b", "c", "d"}) {
      final String text = values == Values.WORDS
          ? sentence()
          : fitting(name);
      json.append(",\"").append(name).append("\":\"").append(text).append('"');
      object.add(object.children.size(), new Node(Kind.STRING, name, text));
    }
    final BigDecimal price = price();
    json.append(",\"e\":").append(price.toPlainString()).append('}');
    object.add(object.children.size(), new Node(Kind.NUMBER, "e", price));
    moveTo(writer, array);
    writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json.toString()), JsonNodeTrx.Commit.NO);
    moveTo(writer, array);
    ModelDocument.learnKeys(writer, object, writer.getFirstChildKey());
    array.add(0, object);
    log.add("insert packed record " + object.key + " into " + array);
  }

  /**
   * A text like the others of a field with this name. In half of the histories three of the fields have one of
   * three texts each, so that their columns are shorter with a dictionary.
   */
  private String fitting(final @Nullable String name) {
    if (repeatedTexts == null) {
      repeatedTexts = new HashMap<>();
      repeatsTexts = random.nextBoolean();
    }
    if (repeatsTexts && name != null && !name.equals("d")) {
      final List<String> texts =
          repeatedTexts.computeIfAbsent(name, field -> List.of(newFitting(field), newFitting(field), newFitting(field)));
      return texts.get(random.nextInt(texts.size()));
    }
    return newFitting(name);
  }

  private String newFitting(final @Nullable String name) {
    return switch (name == null
        ? "f"
        : name) {
      case "a" -> letters("0123456789abcdef", 24);
      case "b" -> Long.toString(random.nextLong() >> random.nextInt(64));
      case "c" -> Long.toString(5_000_000_000L + 1_000L * random.nextInt(1_000_000));
      case "d" -> "did:plc:" + letters(LOWER, 9) + "/app.feed.post/" + letters(LOWER, 13);
      default -> FEW[random.nextInt(FEW.length)];
    };
  }

  private String letters(final String alphabet, final int count) {
    final StringBuilder text = new StringBuilder(count);
    for (int i = 0; i < count; i++) {
      text.append(alphabet.charAt(random.nextInt(alphabet.length())));
    }
    return text.toString();
  }

  /** The scale is never one that a document could write in another way. */
  private BigDecimal price() {
    return BigDecimal.valueOf((random.nextInt(200_000) - 100_000L) * 10 + 1 + random.nextInt(9), 1 + random.nextInt(3));
  }

  /** Move a node as first child of the target, or as its sibling. */
  private void move(final JsonNodeTrx writer, final Node node, final Node target) {
    final int way = random.nextInt(3);
    final Node parent = way == 0
        ? target
        : target.parent;
    if (parent == null || !parent.kind.isContainer() || target.isInside(node) || (node.name == null) != (parent.kind
        == Kind.ARRAY) || parent != node.parent && node.name != null && parent.hasField(node.name)) {
      return;
    }
    log.add("move " + node + (way == 0
        ? " into "
        : way == 1
            ? " right of "
            : " left of ") + target);
    moveTo(writer, target);
    switch (way) {
      case 0 -> writer.moveSubtreeToFirstChild(node.key);
      case 1 -> writer.moveSubtreeToRightSibling(node.key);
      default -> writer.moveSubtreeToLeftSibling(node.key);
    }
    Objects.requireNonNull(node.parent).children.remove(node);
    parent.add(way == 0
        ? 0
        : parent.children.indexOf(target) + (way == 1
            ? 1
            : 0), node);
  }

  private String text(final @Nullable String name) {
    if (values == Values.ANY || random.nextInt(VALUES_OF_AN_ODD_ONE) == 0) {
      return anyText();
    }
    return values == Values.WORDS
        ? sentence()
        : fitting(name);
  }

  private String sentence() {
    final StringBuilder text = new StringBuilder();
    while (text.length() < 40 || random.nextInt(4) != 0) {
      text.append(WORDS[random.nextInt(WORDS.length)]).append(' ');
    }
    return text.toString();
  }

  private String anyText() {
    return switch (random.nextInt(8)) {
      case 0, 1 -> ODD_TEXTS[random.nextInt(ODD_TEXTS.length)];
      case 2 -> "x".repeat(random.nextInt(20_000));
      // About as long as a record in its page may be.
      case 3 -> "z".repeat(1_000 + random.nextInt(50));
      default -> key();
    };
  }

  /** One of few texts, so that an index has several nodes for it. */
  private String key() {
    return "key " + random.nextInt(25);
  }

  private Number number() {
    return values == Values.PACKED && random.nextInt(VALUES_OF_AN_ODD_ONE) != 0
        ? price()
        : anyNumber();
  }

  private Number anyNumber() {
    return switch (random.nextInt(4)) {
      case 0 -> random.nextInt();
      case 1 -> random.nextLong() >> random.nextInt(64);
      case 2 -> random.nextInt(100_000) / 8.0;
      default -> ODD_NUMBERS[random.nextInt(ODD_NUMBERS.length)];
    };
  }

  /** Read every revision completely and compare it with the model, and with what an earlier read said. */
  void requireEveryRevision(final JsonResourceSession session) {
    assertEquals(newest(), session.getMostRecentRevisionNumber(), "newest revision");
    for (int number = 1; number <= newest(); number++) {
      requireRevision(session, number, Objects.requireNonNull(revisions.get(number)));
    }
  }

  static void requireRevision(final JsonResourceSession session, final int number, final Revision revision) {
    REVISIONS_READ.increment();
    try (final JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(number)) {
      final List<String> notes = revision.document.requireSame(reader);
      if (revision.notes == null) {
        revision.notes = notes;
      } else {
        assertEquals(revision.notes, notes, "revision numbers or paths of the nodes changed later");
      }
      requireShapes(revision, ShapeFixture.shapes(reader.getStorageEngineReader().shapes()));
      requireIndexes(session, reader, revision.document, 0);
    } catch (final AssertionError | RuntimeException e) {
      throw new AssertionError("revision " + number + ": " + e.getMessage(), e);
    }
  }

  private static void requireShapes(final Revision revision, final List<Shape> table) {
    revision.shapes.forEach((number, shape) -> assertEquals(shape, number < table.size()
        ? table.get(number)
        : null, () -> "shape " + number));
    if (ForcedForms.rowPages() == 0) {
      assertEquals(revision.shapes.size(), table.size(), "shapes that nobody added");
    }
    if (revision.table == null) {
      revision.table = table;
    } else {
      assertEquals(revision.table, table, "the shapes of the revision changed later");
    }
  }

  private static void requireIndexes(final JsonResourceSession session, final JsonNodeReadOnlyTrx reader,
      final ModelDocument document, final int round) {
    final JsonIndexController controller = session.getRtxIndexController(reader.getRevisionNumber());
    final Map<String, LongSet> names = document.byName();
    final IndexDef nameIndex = index(controller, IndexType.NAME, IndexDefs.createNameIdxDef(round, IndexDef.DbType.JSON).getID());
    for (final String name : new String[] {"a", "b", "c", "d", "e", "f", TEXT, NUMBER, "none"}) {
      assertEquals(names.getOrDefault(name, LongSet.of()), collect(controller.openNameIndex(
          reader.getStorageEngineReader(), nameIndex, controller.createNameFilter(Set.of(name)))), "index of name " + name);
    }
    final IndexDef pathIndex = index(controller, IndexType.PATH, round);
    for (final Map.Entry<String, LongSet> path : document.byPath().entrySet()) {
      assertEquals(path.getValue(), collect(controller.openPathIndex(reader.getStorageEngineReader(), pathIndex,
          controller.createPathFilter(Set.of(path.getKey()), reader))), "index of path " + path.getKey());
    }
    final Map<Object, LongSet> texts = document.byValue(TEXT);
    final IndexDef textIndex = index(controller, IndexType.CAS, 2 * round);
    for (int i = 0; i < 26; i++) {
      final String text = "key " + i;
      assertEquals(texts.getOrDefault(text, LongSet.of()), collect(controller.openCASIndex(
          reader.getStorageEngineReader(), textIndex, controller.createCASFilter(Set.of("//" + TEXT), new Str(text),
              SearchMode.EQUAL, new JsonPCRCollector(reader)))), "index of text " + text);
    }
    final Map<Object, LongSet> numbers = document.byValue(NUMBER);
    final IndexDef numberIndex = index(controller, IndexType.CAS, 2 * round + 1);
    for (int number = 0; number < 21; number++) {
      assertEquals(numbers.getOrDefault(number, LongSet.of()), collect(controller.openCASIndex(
          reader.getStorageEngineReader(), numberIndex, controller.createCASFilter(Set.of("//" + NUMBER),
              new Int32(number), SearchMode.EQUAL, new JsonPCRCollector(reader)))), "index of number " + number);
    }
  }

  private static IndexDef index(final JsonIndexController controller, final IndexType type, final int number) {
    IndexDef found = null;
    for (final IndexDef definition : controller.getIndexes().getIndexDefs()) {
      if (definition.getType() == type && definition.getID() == number) {
        found = definition;
      }
    }
    assertNotNull(found, () -> "no index " + type + " " + number);
    return found;
  }

  private static LongSet collect(final Iterator<NodeReferences> references) {
    final LongSet keys = new LongOpenHashSet();
    while (references.hasNext()) {
      final var next = references.next().getNodeKeys().getLongIterator();
      while (next.hasNext()) {
        keys.add(next.next());
      }
    }
    return keys;
  }

  /** The last steps, for a message. */
  String lastSteps() {
    return String.join("\n  ", log.subList(Math.max(0, log.size() - 25), log.size()));
  }
}
