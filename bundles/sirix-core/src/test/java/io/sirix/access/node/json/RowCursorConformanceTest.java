/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.node.json;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.access.trx.node.InternalNodeReadOnlyTrx;
import io.sirix.access.trx.node.json.InternalJsonNodeReadOnlyTrx;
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
import io.sirix.cache.BufferManager;
import io.sirix.exception.SirixIOException;
import io.sirix.index.IndexType;
import io.sirix.node.NodeKind;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.node.interfaces.FlyweightNode;
import io.sirix.node.interfaces.Node;
import io.sirix.node.json.ObjectNamedStringNode;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.ForcedForms;
import io.sirix.page.row.ShapeAppender;
import io.sirix.page.row.ShapeFixture;
import io.sirix.page.row.ShapeTable;
import io.sirix.spec.Verifies;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.VersioningType;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.EnumSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-272, rules 1, 4 and 6 to 9 over a store: the same operations make two stores, one with row pages and
 * one without, and a cursor gives the same answers on both, at every node of every revision.
 */
@Verifies("FMT-272")
@Isolated
final class RowCursorConformanceTest {

  static final String RESOURCE = "resource";

  private static final String[] TEXTS = {"", "x", "same", "same", "2024-02-29", "2024-02-29T23:59:59Z",
      "2024-02-29T23:59:59.123Z", "2023-02-29", "0001-01-01", "9999-12-31T23:59:59.999Z", "4711", "-0", "1e5",
      "\u4f60\u597d", "\uD83D\uDE00", "a\"b\\c\n", "long ".repeat(40), "stored apart ".repeat(400)};

  private static final Number[] NUMBERS = {0, -1, 7, Integer.MIN_VALUE, Integer.MAX_VALUE, 1L, Long.MIN_VALUE,
      Long.MAX_VALUE, 0.1, -0.0, Double.MIN_VALUE, 1.5f, new BigDecimal("1.50"), new BigDecimal("-1E-400"),
      BigInteger.TWO.pow(200).negate(), BigInteger.TEN.pow(5_000)};

  /** All kinds of FMT-261 but the document root, which every store has. */
  static final Set<NodeKind> KINDS = EnumSet.of(NodeKind.JSON_DOCUMENT, NodeKind.OBJECT, NodeKind.ARRAY,
      NodeKind.STRING_VALUE, NodeKind.NUMBER_VALUE, NodeKind.BOOLEAN_VALUE, NodeKind.NULL_VALUE,
      NodeKind.OBJECT_NAMED_OBJECT, NodeKind.OBJECT_NAMED_ARRAY, NodeKind.OBJECT_NAMED_STRING,
      NodeKind.OBJECT_NAMED_NUMBER, NodeKind.OBJECT_NAMED_BOOLEAN, NodeKind.OBJECT_NAMED_NULL);

  private static final Set<String> NOT_ABOUT_THE_NODE = Set.of("getId", "getClass", "getResourceSession",
      "getStorageEngineReader", "getNode", "getCommitCredentials", "getRevisionTimestamp", "getUser",
      "getUpdateOperations", "getNodeReadOnlyTrx", "hashCode");

  private static final List<Method> ACCESSORS = accessorsOf(JsonNodeReadOnlyTrx.class);
  private static final List<Method> MOVES = Stream.of(JsonNodeReadOnlyTrx.class.getMethods())
                                                  .filter(m -> m.getName().startsWith("moveTo")
                                                      && m.getParameterCount() == 0 && !m.isBridge())
                                                  .sorted(Comparator.comparing(Method::getName))
                                                  .toList();

  @TempDir
  Path directory;

  @AfterEach
  void clearGlobalCaches() {
    Databases.clearGlobalCaches();
  }

  static List<Method> accessorsOf(final Class<?> type) {
    return Stream.of(type.getMethods())
                 .filter(method -> method.getParameterCount() == 0 && !method.isBridge()
                     && !Modifier.isStatic(method.getModifiers()) && method.getReturnType() != void.class
                     && !NOT_ABOUT_THE_NODE.contains(method.getName())
                     && (method.getName().startsWith("get") || method.getName().startsWith("has")
                         || method.getName().startsWith("is")))
                 .sorted(Comparator.comparing(Method::getName))
                 .toList();
  }

  // ------------------------------------------------------------------------------------- the document

  private static Database<JsonResourceSession> create(final Path path, final VersioningType versioning,
      final HashType hashes, final boolean labels) {
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    final Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
    database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                 .versioningApproach(versioning)
                                                 .maxNumberOfRevisionsToRestore(3)
                                                 .hashType(hashes)
                                                 .useDeweyIDs(labels)
                                                 .build());
    return database;
  }

  private static ObjectRecordValue<?> value(final Random random) {
    return switch (random.nextInt(8)) {
      case 0 -> new ObjectValue();
      case 1 -> new ArrayValue();
      case 2 -> new BooleanValue(random.nextBoolean());
      case 3 -> new NullValue();
      case 4, 5 -> new NumberValue(NUMBERS[random.nextInt(NUMBERS.length)]);
      default -> new StringValue(TEXTS[random.nextInt(TEXTS.length)]);
    };
  }

  /** A record like its neighbours, with one field that is another in each fourth of them. */
  private static void insertRecord(final JsonNodeTrx writer, final int number) {
    writer.insertObjectAsFirstChild();
    final long object = writer.getNodeKey();
    writer.insertObjectRecordAsFirstChild("id", new NumberValue(1_000_000 - 7 * number)).moveTo(object);
    writer.insertObjectRecordAsLastChild("at", new StringValue(
        "2024-03-%02dT%02d:00:0%dZ".formatted(1 + number % 28, number % 24, number % 10))).moveTo(object);
    writer.insertObjectRecordAsLastChild("name", new StringValue("name " + number % 5)).moveTo(object);
    writer.insertObjectRecordAsLastChild("odd", number % 4 == 0
        ? new StringValue(TEXTS[number / 4 % TEXTS.length])
        : new NumberValue(NUMBERS[number % NUMBERS.length])).moveTo(object);
    writer.insertObjectRecordAsLastChild("on", new BooleanValue(number % 3 == 0)).moveTo(object);
    writer.insertObjectRecordAsLastChild("none", new NullValue()).moveTo(object);
    writer.insertObjectRecordAsLastChild("list", new ArrayValue());
    writer.insertNumberValueAsFirstChild(number).moveToParent();
    writer.insertStringValueAsLastChild("tag").moveToParent();
    writer.insertBooleanValueAsLastChild(true).moveToParent();
    writer.insertNullValueAsLastChild().moveToParent();
    writer.insertArrayAsLastChild().moveToParent();
    writer.moveTo(object);
    writer.insertObjectRecordAsLastChild("in", new ObjectValue());
    writer.insertObjectRecordAsFirstChild("deep", new NumberValue(number / 2.0));
  }

  static final int REVISIONS = 5;

  /** Revisions of a document over several pages, by operations that a seed decides. */
  static void write(final Path path, final VersioningType versioning, final long seed,
      final int revisions) {
    write(path, versioning, seed, revisions, HashType.NONE, false);
  }

  static void write(final Path path, final VersioningType versioning, final long seed, final int revisions,
      final HashType hashes, final boolean labels) {
    final Random random = new Random(seed);
    try (final Database<JsonResourceSession> database = create(path, versioning, hashes, labels);
        final JsonResourceSession session = database.beginResourceSession(RESOURCE);
        final JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.insertArrayAsFirstChild();
      final long root = writer.getNodeKey();
      for (int i = 0; i < 100; i++) {
        writer.moveTo(root);
        insertRecord(writer, i);
      }
      // An object with more fields than two pages have slots.
      writer.moveTo(root);
      writer.insertObjectAsFirstChild();
      final long wide = writer.getNodeKey();
      for (int i = 0; i < 2_200; i++) {
        writer.moveTo(wide);
        final String name = "f" + i % 50 + "_" + i;
        if (labels) {
          // A label in front of all others is longer than they are, and thousands of them fill the pages.
          writer.insertObjectRecordAsLastChild(name, value(random));
        } else {
          writer.insertObjectRecordAsFirstChild(name, value(random));
        }
      }
      writer.commit();
      for (int revision = 2; revision <= revisions; revision++) {
        for (int i = 0; i < 25; i++) {
          change(writer, random, root);
        }
        writer.commit();
      }
    }
    Databases.clearGlobalCaches();
  }

  private static void change(final JsonNodeTrx writer, final Random random, final long root) {
    final long key = 2 + random.nextLong(writer.getMaxNodeKey() - 1);
    if (!writer.moveTo(key)) {
      return;
    }
    switch (random.nextInt(4)) {
      case 0 -> {
        if (writer.getDescendantCount() < 40) {
          writer.remove();
        }
      }
      case 1 -> {
        writer.moveTo(root);
        insertRecord(writer, random.nextInt(1_000));
      }
      default -> {
        if (writer.isStringValue()) {
          writer.setStringValue(TEXTS[random.nextInt(TEXTS.length)]);
        } else if (writer.isNumberValue()) {
          writer.setNumberValue(NUMBERS[random.nextInt(NUMBERS.length)]);
        } else if (writer.isBooleanValue()) {
          writer.setBooleanValue(random.nextBoolean());
        }
      }
    }
  }

  // ------------------------------------------------------------------------------------- comparison

  static Object call(final Method method, final Object receiver) {
    try {
      final Object result = method.invoke(receiver);
      return switch (result) {
        case null -> "null";
        case byte[] bytes -> Arrays.toString(bytes);
        case Collection<?> values -> values.toString();
        case Number number -> number.getClass().getSimpleName() + ' ' + number;
        default -> result;
      };
    } catch (final InvocationTargetException e) {
      return e.getCause().getClass();
    } catch (final IllegalAccessException e) {
      throw new AssertionError(e);
    }
  }

  private static String answers(final JsonNodeReadOnlyTrx cursor) {
    final StringBuilder answers = new StringBuilder();
    for (final Method accessor : ACCESSORS) {
      answers.append(accessor.getName()).append('=').append(call(accessor, cursor)).append('\n');
    }
    return answers.toString();
  }

  /** What the record itself says, by all accessors of its type whose answers are values. */
  static String answers(final DataRecord dataRecord) {
    final StringBuilder answers = new StringBuilder(dataRecord.getClass().getSimpleName()).append('\n');
    for (final Method accessor : accessorsOf(dataRecord.getClass())) {
      if (isValue(accessor)) {
        answers.append(accessor.getName()).append('=').append(call(accessor, dataRecord)).append('\n');
      }
    }
    return answers.toString();
  }

  static Stream<Arguments> settings() {
    return Stream.of(VersioningType.values())
                 .flatMap(versioning -> Stream.of(Arguments.of(versioning, true, HashType.NONE, false),
                     Arguments.of(versioning, false, HashType.NONE, true), Arguments.of(versioning, false, HashType.ROLLING, false)));
  }

  private static ForcedForms rows(final boolean all) {
    return all
        ? ForcedForms.rows()
        : ForcedForms.on((pageKey, revision) -> (pageKey + revision) % 2 == 0);
  }

  @ParameterizedTest
  @MethodSource("settings")
  void aCursorGivesTheAnswersOfAStoreWithoutRowPages(final VersioningType versioning, final boolean all,
      final HashType hashes, final boolean labels) {
    final Path slotted = directory.resolve("slotted");
    final Path rows = directory.resolve("rows");
    try (final ForcedForms _ = ForcedForms.slotted()) {
      write(slotted, versioning, 7, REVISIONS, hashes, labels);
    }
    final long rowPages = ForcedForms.rowPages();
    try (final ForcedForms _ = rows(all)) {
      write(rows, versioning, 7, REVISIONS, hashes, labels);
    }
    assertTrue(ForcedForms.rowPages() > rowPages + 8, "too few row pages: " + ForcedForms.declined());
    final long expanded = ForcedForms.expandedPages();
    final Set<NodeKind> seen = EnumSet.noneOf(NodeKind.class);
    final Random random = new Random(11);
    try (final Database<JsonResourceSession> expectedDatabase = Databases.openJsonDatabase(slotted);
        final Database<JsonResourceSession> database = Databases.openJsonDatabase(rows);
        final JsonResourceSession expectedSession = expectedDatabase.beginResourceSession(RESOURCE);
        final JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
      for (int revision = 1; revision <= session.getMostRecentRevisionNumber(); revision++) {
        final List<DataRecord> kept = new ArrayList<>();
        final List<String> keptAnswers = new ArrayList<>();
        try (final JsonNodeReadOnlyTrx expected = expectedSession.beginNodeReadOnlyTrx(revision);
            final JsonNodeReadOnlyTrx cursor = session.beginNodeReadOnlyTrx(revision)) {
          final long last = expected.getMaxNodeKey();
          assertEquals(last, cursor.getMaxNodeKey());
          final Set<Object> expectedViews = Collections.newSetFromMap(new IdentityHashMap<>());
          final Set<Object> views = Collections.newSetFromMap(new IdentityHashMap<>());
          final long[] keys = random.longs(last / 4, 0, last + 70).toArray();
          for (int i = 0; i < last + 70 + keys.length; i++) {
            // First in the order of the keys, then in any order, where most moves go to another page.
            final long key = i < last + 70
                ? i
                : keys[i - (int) last - 70];
            final String where = "revision " + revision + ", node " + key;
            final boolean found = expected.moveTo(key);
            assertEquals(found, cursor.moveTo(key), where);
            if (found) {
              // The view of a kind is one object as long as the records are read in place.
              assertEquals(expectedViews.add(view(expected)), views.add(view(cursor)), where + ": a view made for it");
            }
            assertTrue(guards() <= 4, where + ": pages stay held");
            assertEquals(answers(expected), answers(cursor), where);
            final DataRecord expectedNode = (DataRecord) expected.getNode();
            final DataRecord node = (DataRecord) cursor.getNode();
            assertEquals(answers(expectedNode), answers(node), where);
            seen.add(cursor.getKind());
            if (random.nextInt(20) == 0) {
              kept.add(node);
              keptAnswers.add(answers(expectedNode));
            }
            requireSameValue(expected, cursor, where);
            requireSameRecord(expected, cursor, key, where);
            if (found) {
              requireSameAnswerToTheFirstQuestion(expected, cursor, key, where);
            }
            final Method move = MOVES.get(random.nextInt(MOVES.size()));
            assertEquals(call(move, expected), call(move, cursor), where + ": " + move.getName());
            assertEquals(answers(expected), answers(cursor), where + ": " + move.getName());
          }
        }
        for (int i = 0; i < kept.size(); i++) {
          assertEquals(keptAnswers.get(i), answers(kept.get(i)), "a node that was kept");
        }
      }
    }
    assertEquals(0, guards());
    assertEquals(KINDS, seen);
    assertEquals(expanded, ForcedForms.expandedPages(), "row pages that the cursor had to expand");
  }

  /** The texts and numbers of fields that a caller reads into its own memory, with too little of it, too. */
  private static void requireSameInBuffersOfTheCaller(final InternalJsonNodeReadOnlyTrx expected,
      final InternalJsonNodeReadOnlyTrx cursor, final Runnable beforeEach) {
    final String node = "node " + expected.getNodeKey();
    final int length = expected.getKind() == NodeKind.OBJECT_NAMED_STRING
        ? expected.getValueBytes().length
        : 0;
    beforeEach.run();
    final long[] number = {7, 7, 7};
    final long[] numberFound = number.clone();
    assertEquals(expected.readFusedPrimitiveNumber(number, 1), cursor.readFusedPrimitiveNumber(numberFound, 1), node);
    assertArrayEquals(number, numberFound, node);
    for (final int room : new int[] {0, Math.max(0, length - 1), length, length + 3}) {
      beforeEach.run();
      final byte[] bytes = new byte[room];
      Arrays.fill(bytes, (byte) 7);
      final byte[] found = bytes.clone();
      assertEquals(expected.readFusedStringUtf8(bytes), cursor.readFusedStringUtf8(found), node + " into " + room);
      assertArrayEquals(bytes, found, node + " into " + room);
    }
  }

  /** What is asked right after a move, before the cursor has a view of the node or has read its value. */
  private static void requireSameAnswerToTheFirstQuestion(final JsonNodeReadOnlyTrx expected,
      final JsonNodeReadOnlyTrx cursor, final long key, final String where) {
    final byte[] bytes = expected.getValueBytes();
    comeBackTo(cursor, key);
    assertFalse(cursor.valueEquals(null), where);
    comeBackTo(cursor, key);
    assertTrue(cursor.valueEquals(bytes), where);
    if (expected.getKind() == NodeKind.OBJECT_NAMED_STRING) {
      final byte[] text = new byte[bytes.length];
      comeBackTo(cursor, key);
      final ObjectNamedStringNode view = (ObjectNamedStringNode) view(cursor);
      assertEquals(bytes.length, view.readFusedStringUtf8(text), where);
      assertArrayEquals(bytes, text, where);
    }
  }

  private static void comeBackTo(final JsonNodeReadOnlyTrx cursor, final long key) {
    assertTrue(cursor.moveTo(key == 0
        ? 1
        : 0));
    assertTrue(cursor.moveTo(key));
  }

  private static void requireSameValue(final JsonNodeReadOnlyTrx expected, final JsonNodeReadOnlyTrx cursor,
      final String where) {
    requireSameInBuffersOfTheCaller((InternalJsonNodeReadOnlyTrx) expected, (InternalJsonNodeReadOnlyTrx) cursor,
        () -> {
        });
    // The first question for a value goes to the row and the next ones to the view.
    for (int question = 0; question < 3; question++) {
      assertEquals(expected.getValue(), cursor.getValue(), where);
    }
    final byte[] bytes = expected.getValueBytes();
    assertArrayEquals(bytes, cursor.getValueBytes(), where);
    assertArrayEquals(expected.getValue().getBytes(StandardCharsets.UTF_8), bytes, where);
    assertTrue(cursor.valueEquals(bytes), where);
    assertFalse(cursor.valueEquals(null), where);
    if (expected.isStringValue()) {
      final byte[] value = expected.getValue().getBytes(StandardCharsets.UTF_8);
      assertTrue(cursor.valueEquals(value), where);
      assertFalse(cursor.valueEquals(Arrays.copyOf(value, value.length + 1)), where);
      if (value.length > 0) {
        value[value.length - 1] ^= 1;
        assertFalse(cursor.valueEquals(value), where);
      }
    }
  }

  /** How often the document pages in the caches are held: by an open cursor and by its reader, once each. */
  private static int guards() {
    final BufferManager caches = Databases.getGlobalBufferManager();
    int guards = 0;
    for (final KeyValueLeafPage page : caches.getRecordPageCache().asMap().values()) {
      guards += page.getIndexType() == IndexType.DOCUMENT
          ? page.getGuardCount()
          : 0;
    }
    for (final KeyValueLeafPage page : caches.getRecordPageFragmentCache().asMap().values()) {
      guards += page.getIndexType() == IndexType.DOCUMENT
          ? page.getGuardCount()
          : 0;
    }
    return guards;
  }

  private static void requireSameRecord(final JsonNodeReadOnlyTrx expected, final JsonNodeReadOnlyTrx cursor,
      final long key, final String where) {
    final DataRecord expectedRecord = expected.getStorageEngineReader().getRecord(key, IndexType.DOCUMENT, -1);
    final DataRecord dataRecord = cursor.getStorageEngineReader().getRecord(key, IndexType.DOCUMENT, -1);
    assertEquals(expectedRecord == null, dataRecord == null, where);
    if (expectedRecord != null) {
      assertEquals(answers(expectedRecord), answers(dataRecord), where);
    }
  }

  /** An answer does not depend on what was asked before it: each question is the first one after a move. */
  @Test
  void eachAnswerIsTheSameWhenItIsAskedFirst() {
    final Path slotted = directory.resolve("slotted");
    final Path rows = directory.resolve("rows");
    try (final ForcedForms _ = ForcedForms.slotted()) {
      write(slotted, VersioningType.FULL, 7, 2);
    }
    try (final ForcedForms _ = ForcedForms.rows()) {
      write(rows, VersioningType.FULL, 7, 2);
    }
    final int[] asked = new int[256];
    final long[] sameKind = new long[256]; // the view of a kind is one object: another node leaves its answers there
    final Set<NodeKind> seen = EnumSet.noneOf(NodeKind.class);
    try (final Database<JsonResourceSession> expectedDatabase = Databases.openJsonDatabase(slotted);
        final Database<JsonResourceSession> database = Databases.openJsonDatabase(rows);
        final JsonResourceSession expectedSession = expectedDatabase.beginResourceSession(RESOURCE);
        final JsonResourceSession session = database.beginResourceSession(RESOURCE);
        final JsonNodeReadOnlyTrx expected = expectedSession.beginNodeReadOnlyTrx(2);
        final JsonNodeReadOnlyTrx cursor = session.beginNodeReadOnlyTrx(2)) {
      for (long key = 0; key <= expected.getMaxNodeKey(); key++) {
        if (!expected.moveTo(key) || asked[expected.getKind().getId() & 0xFF]++ >= 5) {
          continue;
        }
        seen.add(expected.getKind());
        final String where = expected.getKind() + " " + key + ": ";
        final int kind = expected.getKind().getId() & 0xFF;
        final long asKey = key;
        final long other = sameKind[kind];
        sameKind[kind] = key;
        for (final Method accessor : ACCESSORS) {
          expected.moveTo(key);
          askEverything(cursor, other);
          assertTrue(cursor.moveTo(key));
          assertEquals(call(accessor, expected), call(accessor, cursor), where + accessor.getName());
        }
        expected.moveTo(key);
        requireSameInBuffersOfTheCaller((InternalJsonNodeReadOnlyTrx) expected, (InternalJsonNodeReadOnlyTrx) cursor,
            () -> {
              askEverything(cursor, other);
              cursor.moveTo(asKey);
            });
        if (expected.isStringValue()) {
          final byte[] value = expected.getValue().getBytes(StandardCharsets.UTF_8);
          for (final boolean isSame : new boolean[] {true, false}) {
            final byte[] text = isSame
                ? value
                : Arrays.copyOf(value, value.length + 1);
            for (final JsonNodeReadOnlyTrx each : List.of(expected, cursor)) {
              askEverything(each, other);
              assertTrue(each.moveTo(key));
              assertEquals(isSame, each.valueEquals(text), where);
            }
          }
          expected.moveTo(key);
        }
        final Object expectedView = view(expected);
        for (final Method accessor : accessorsOf(expectedView.getClass())) {
          if (!isValue(accessor)) {
            continue;
          }
          expected.moveTo(key);
          askEverything(cursor, other);
          cursor.moveTo(key);
          assertEquals(call(accessor, view(expected)), call(accessor, view(cursor)), where + accessor.getName());
        }
      }
    }
    assertEquals(KINDS, seen);
  }

  private static void askEverything(final JsonNodeReadOnlyTrx cursor, final long key) {
    cursor.moveTo(key);
    answers((DataRecord) view(cursor));
  }

  private static Object view(final JsonNodeReadOnlyTrx cursor) {
    return ((InternalNodeReadOnlyTrx<?>) cursor).getStructuralNodeView();
  }

  static boolean isValue(final Method accessor) {
    final Class<?> type = accessor.getReturnType();
    return (type.isPrimitive() || type == String.class || type == byte[].class || type == Number.class
        || type.isEnum())
        && !Set.of("isBound", "isWriteSingleton", "getSlotIndex", "getOwnerPage").contains(accessor.getName());
  }

  /**
   * Rule 8: a view that the cursor hands out reads most of its record later. If the cursor has gone to
   * another record of the page by then, the view still speaks of its own; if it has left the page, the view
   * says so.
   */
  @Test
  void aViewSpeaksOfItsOwnRecordWhenTheCursorHasGoneOn() {
    final Path path = directory.resolve("views");
    try (final ForcedForms _ = ForcedForms.rows()) {
      write(path, VersioningType.FULL, 5, 1);
    }
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
        final JsonResourceSession session = database.beginResourceSession(RESOURCE);
        final JsonNodeReadOnlyTrx cursor = session.beginNodeReadOnlyTrx(1);
        final JsonNodeReadOnlyTrx expected = session.beginNodeReadOnlyTrx(1)) {
      final InternalNodeReadOnlyTrx<?> internal = (InternalNodeReadOnlyTrx<?>) cursor;
      final Set<NodeKind> seen = EnumSet.noneOf(NodeKind.class);
      int refused = 0;
      long far = 2_100;
      while (!expected.moveTo(far) || !expected.isBooleanValue()) {
        far++; // a kind that no overflow page has
      }
      for (long key = 2; key < 1_000; key++) {
        assertTrue(expected.moveTo(key));
        final DataRecord node = (DataRecord) ((InternalNodeReadOnlyTrx<?>) expected).getCurrentNode();
        final NodeKind kind = expected.getKind();
        final long other = keyOfAnotherKind(expected, key);
        assertTrue(cursor.moveTo(key));
        final DataRecord view = (DataRecord) internal.getStructuralNodeView();
        assertTrue(cursor.moveTo(other));
        assertEquals(answers(node), answers(view), "node " + key);
        assertTrue(expected.moveTo(other));
        assertEquals(answers(expected), answers(cursor), "node " + other + " after node " + key);
        assertTrue(cursor.moveTo(key));
        final boolean live = view == internal.getStructuralNodeView();
        assertTrue(cursor.moveTo(far));
        if (live && view instanceof Node revisioned && cursor.getKind() != kind) {
          assertThrows(IllegalStateException.class, revisioned::getPreviousRevisionNumber, "node " + key);
          refused++;
        }
        seen.add(kind);
      }
      assertTrue(seen.size() > 9, "only " + seen);
      assertTrue(refused > 100, "only " + refused);
    }
  }

  /** Wherever on another page the cursor goes, to a row or to a slot of an older fragment beside rows. */
  @Test
  void aViewSaysThatTheCursorHasLeftItsPage() {
    final Path path = directory.resolve("left");
    try (final ForcedForms _ = rows(false)) {
      write(path, VersioningType.INCREMENTAL, 5, REVISIONS);
    }
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
        final JsonResourceSession session = database.beginResourceSession(RESOURCE);
        final JsonNodeReadOnlyTrx cursor = session.beginNodeReadOnlyTrx(REVISIONS)) {
      final InternalNodeReadOnlyTrx<?> internal = (InternalNodeReadOnlyTrx<?>) cursor;
      final long last = cursor.getMaxNodeKey();
      final long pages = (last >> 10) + 1;
      assertTrue(pages > 2, "only " + pages + " pages");
      int refused = 0;
      for (long key = 2; key < last; key += 3) {
        if (!cursor.moveTo(key) || cursor.getKind() == NodeKind.JSON_DOCUMENT) {
          continue;
        }
        final NodeKind kind = cursor.getKind();
        final String right = String.valueOf(cursor.getPreviousRevisionNumber());
        final Node view = (Node) internal.getStructuralNodeView();
        // There is one view for a kind. A record of an overflow page is an object each time, which needs no page, and
        // a view of a slot is bound to the memory of its page.
        assertTrue(cursor.moveTo(1) && cursor.moveTo(key));
        final boolean ofRow = view == internal.getStructuralNodeView() && !((FlyweightNode) view).isBound();
        final long other = (key + 1_024 * (1 + key % (pages - 1))) % (pages << 10);
        if (!cursor.moveTo(other) || cursor.getKind() == kind) {
          continue; // a view of the same kind may be the one of the new record
        }
        final String answer = String.valueOf(previousRevision(view));
        if (answer.endsWith("IllegalStateException")) {
          refused++;
        } else {
          assertEquals(right, answer, "node " + key + " after node " + other);
          assertFalse(ofRow, "node " + key + " after node " + other);
        }
      }
      assertTrue(refused > 100, "only " + refused);
    }
  }

  private static Object previousRevision(final Node view) {
    try {
      return view.getPreviousRevisionNumber();
    } catch (final IllegalStateException left) {
      return left.getClass().getName();
    }
  }

  /**
   * The other tests compare two cursors, which one mistake can lead to the same wrong answer. Here the answers are
   * those of a small document: <code>{"list":[1,"text",true],"empty":[],"name":"x"}</code>, of which the second
   * revision has another text.
   */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void theAnswersAreThoseOfTheDocument(final boolean rows) {
    final Path path = directory.resolve("small");
    try (final ForcedForms _ = ForcedForms.on((_, _) -> rows);
        final Database<JsonResourceSession> database = create(path, VersioningType.FULL, HashType.NONE, false);
        final JsonResourceSession session = database.beginResourceSession(RESOURCE);
        final JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(
          JsonShredder.createStringReader("{\"list\":[1,\"text\",true],\"empty\":[],\"name\":\"x\"}"));
      assertTrue(writer.moveTo(4));
      writer.setStringValue("new");
      writer.commit();
    }
    Databases.clearGlobalCaches();
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
        final JsonResourceSession session = database.beginResourceSession(RESOURCE);
        final JsonNodeReadOnlyTrx cursor = session.beginNodeReadOnlyTrx(2)) {
      requireChildren(cursor, 1, 3, 6, 2, 7);
      requireChildren(cursor, 2, 3, 3, 3, 5);
      requireChildren(cursor, 6, 0, 0, -1, -1);
      assertTrue(cursor.moveTo(4));
      assertEquals("new", cursor.getValue());
      assertEquals(1, cursor.getPreviousRevisionNumber());
      assertEquals(2, cursor.getLastModifiedRevisionNumber());
      assertTrue(cursor.valueEquals("new".getBytes(StandardCharsets.UTF_8)));
      assertFalse(cursor.valueEquals("text".getBytes(StandardCharsets.UTF_8)));
      assertTrue(cursor.moveTo(7));
      assertTrue(cursor.valueEquals("x".getBytes(StandardCharsets.UTF_8)));
      assertFalse(cursor.valueEquals("y".getBytes(StandardCharsets.UTF_8)));
      assertEquals(1, cursor.getLastModifiedRevisionNumber());
      assertTrue(cursor.moveTo(3));
      assertFalse(cursor.valueEquals("2".getBytes(StandardCharsets.UTF_8)));
    }
  }

  /** A cursor reads texts through one buffer, which grows; a text is whole whatever was read before it. */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aTextOfAnyLengthIsReadWholeAfterAnyOther(final boolean rows) {
    final List<String> texts = new ArrayList<>();
    for (int length = 0; length <= 300; length++) {
      texts.add("a".repeat(length));
      texts.add("\u00fc".repeat(length / 2) + length); // two bytes for a character
    }
    final Path path = directory.resolve("texts");
    try (final ForcedForms _ = ForcedForms.on((_, _) -> rows);
        final Database<JsonResourceSession> database = create(path, VersioningType.FULL, HashType.NONE, false);
        final JsonResourceSession session = database.beginResourceSession(RESOURCE);
        final JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(
          texts.stream().map(text -> "{\"t\":\"" + text + "\"}").collect(Collectors.joining(",", "[", "]"))));
      writer.commit();
    }
    Databases.clearGlobalCaches();
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
        final JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
      for (final boolean rising : new boolean[] {true, false}) {
        try (final JsonNodeReadOnlyTrx cursor = session.beginNodeReadOnlyTrx()) {
          for (int i = 0; i < texts.size(); i++) {
            final int text = rising
                ? i
                : texts.size() - 1 - i;
            // An object with its one field after the array, which is node 1.
            assertTrue(cursor.moveTo(3 + 2L * text));
            assertEquals(texts.get(text), cursor.getValue());
          }
        }
      }
    }
  }

  private static void requireChildren(final JsonNodeReadOnlyTrx cursor, final long key, final long children,
      final long descendants, final long first, final long last) {
    assertTrue(cursor.moveTo(key));
    assertEquals(children, cursor.getChildCount(), "node " + key);
    assertEquals(descendants, cursor.getDescendantCount(), "node " + key);
    assertEquals(children > 0, cursor.hasFirstChild(), "node " + key);
    assertEquals(children > 0, cursor.hasLastChild(), "node " + key);
    assertEquals(first, cursor.getFirstChildKey(), "node " + key);
    assertEquals(last, cursor.getLastChildKey(), "node " + key);
    assertEquals(children > 0, cursor.moveToLastChild(), "node " + key);
    assertEquals(children > 0
        ? last
        : key, cursor.getNodeKey());
  }

  /** The page is not held on a record in an overflow page, so a view of another one answers right or not at all. */
  @Test
  void aViewDoesNotReadAPageThatTheCursorLeftForAnOverflowPage() {
    final Path path = directory.resolve("overflow");
    try (final ForcedForms _ = ForcedForms.rows()) {
      write(path, VersioningType.FULL, 5, 1);
    }
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
        final JsonResourceSession session = database.beginResourceSession(RESOURCE);
        final JsonNodeReadOnlyTrx cursor = session.beginNodeReadOnlyTrx(1);
        final JsonNodeReadOnlyTrx expected = session.beginNodeReadOnlyTrx(1)) {
      final InternalNodeReadOnlyTrx<?> internal = (InternalNodeReadOnlyTrx<?>) cursor;
      int refused = 0;
      int left = 0;
      for (long other = 1; other < cursor.getMaxNodeKey(); other++) {
        assertTrue(expected.moveTo(other));
        if (!expected.isStringValue() || expected.getValue().length() < 1_000) {
          continue;
        }
        left++;
        final long page = other & -1_024;
        for (long key = Math.max(1, page); key < page + 200 && key < cursor.getMaxNodeKey(); key++) {
          assertTrue(expected.moveTo(key));
          final Object right = ((InternalNodeReadOnlyTrx<?>) expected).getCurrentNode();
          assertTrue(cursor.moveTo(key));
          final DataRecord view = (DataRecord) internal.getStructuralNodeView();
          assertTrue(cursor.moveTo(other));
          for (final Method accessor : accessorsOf(view.getClass())) {
            if (!isValue(accessor)) {
              continue;
            }
            final String answer = String.valueOf(call(accessor, view));
            if (answer.endsWith("IllegalStateException")) {
              refused++;
            } else {
              assertEquals(String.valueOf(call(accessor, right)), answer,
                  accessor.getName() + " of node " + key + " after node " + other);
            }
          }
          assertTrue(cursor.moveTo(key));
          assertEquals(key, internal.getStructuralNodeView().getNodeKey());
        }
      }
      assertTrue(left > 0, "no record in an overflow page");
      assertTrue(refused > 100, "only " + refused);
    }
  }

  /** The next record of another kind that no overflow page has. */
  private static long keyOfAnotherKind(final JsonNodeReadOnlyTrx cursor, final long key) {
    final NodeKind kind = cursor.getKind();
    long other = key;
    do {
      other = other == 1_000
          ? 2
          : other + 1;
      assertTrue(cursor.moveTo(other));
    } while (cursor.getKind() == kind || cursor.isStringValue() || cursor.isNumberValue());
    return other;
  }

  // ------------------------------------------------------------------------------------- damage

  /** Rule 4: only the page with the number is refused, each time, and the cursor stays where it was. */
  @Test
  void aPageWithAnUnknownShapeIsRefusedAndTheOthersAreRead() {
    final Path path = directory.resolve("unknown");
    try (final ForcedForms _ = ForcedForms.on(new ForcedForms.Choice() {
      @Override
      public boolean takesRows(final long pageKey, final int revision) {
        return true;
      }

      @Override
      public ShapeAppender shapes(final long pageKey, final ShapeAppender ofTheStore) {
        if (pageKey != 1) {
          return ofTheStore;
        }
        final ShapeAppender others = new ShapeAppender(ShapeTable.EMPTY);
        for (int i = 0; i < 1_000; i++) {
          ShapeFixture.add(others, ShapeFixture.named(i));
        }
        return others;
      }
    })) {
      write(path, VersioningType.FULL, 3, 1);
    }
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
        final JsonResourceSession session = database.beginResourceSession(RESOURCE);
        final JsonNodeReadOnlyTrx cursor = session.beginNodeReadOnlyTrx(1)) {
      assertTrue(cursor.moveTo(5));
      final String before = answers(cursor);
      for (int i = 0; i < 2; i++) {
        final SirixIOException refused = assertThrows(SirixIOException.class, () -> cursor.moveTo(1_100));
        assertTrue(refused.getMessage().contains(" cannot be read: Damaged row page 1: "), refused.getMessage());
        assertTrue(refused.getMessage().contains("names shape 1000, the shape table has "), refused.getMessage());
        assertEquals(before, answers(cursor));
        assertThrows(SirixIOException.class,
            () -> cursor.getStorageEngineReader().getRecord(1_100, IndexType.DOCUMENT, -1));
      }
      assertTrue(cursor.moveTo(2_100));
      assertTrue(cursor.moveTo(6));
    }
  }

  /**
   * Rule 8: a page with a damaged link is refused whole. The move to each of its records fails, however often it is
   * tried, the cursor stays where it was with every answer that it had, and nothing stays held.
   */
  @Test
  void aDamagedLinkFailsTheMoveAndTheCursorStaysWhereItWas() {
    final Path path = directory.resolve("link");
    try (final ForcedForms _ = ForcedForms.on(new ForcedForms.Choice() {
      @Override
      public boolean takesRows(final long pageKey, final int revision) {
        return true;
      }

      @Override
      public byte[] image(final long pageKey, final int revision, final byte[] image, final ShapeTable shapes) {
        return pageKey == 1
            ? ForcedForms.withDamagedLink(pageKey, image, shapes)
            : image;
      }
    })) {
      write(path, VersioningType.FULL, 3, 1);
    }
    final Set<NodeKind> seen = EnumSet.noneOf(NodeKind.class);
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
        final JsonResourceSession session = database.beginResourceSession(RESOURCE);
        final JsonNodeReadOnlyTrx cursor = session.beginNodeReadOnlyTrx(1)) {
      for (long key = 0; key <= 120; key++) {
        final long damaged = 1_024 + key * 7;
        for (int asked = 0; asked < 3; asked++) {
          assertTrue(cursor.moveTo(key));
          seen.add(cursor.getKind());
          final String before = answers(cursor);
          assertTrue(cursor.moveTo(2_100) && cursor.moveTo(key));
          if (asked == 1) {
            assertEquals(key, cursor.getNode().getNodeKey());
          } else if (asked == 2) {
            assertEquals(key, ((InternalNodeReadOnlyTrx<?>) cursor).getCurrentNode().getNodeKey());
          }
          final SirixIOException refused = assertThrows(SirixIOException.class, () -> cursor.moveTo(damaged));
          assertTrue(refused.getMessage().contains(" cannot be read: Damaged row page 1: a link leads to node key -"),
              refused.getMessage());
          assertEquals(key, cursor.getNodeKey());
          assertEquals(before, answers(cursor), "node " + key);
          assertTrue(guards() <= 2, "pages stay held");
        }
      }
    }
    assertEquals(0, guards());
    assertTrue(seen.size() > 9, "only " + seen);
  }
}
