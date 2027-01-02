/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.node.json;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.access.trx.page.NodeStorageEngineReader;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.cache.Allocators;
import io.sirix.cache.MemorySegmentAllocator;
import io.sirix.index.IndexType;
import io.sirix.node.NodeKind;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.node.interfaces.FlyweightNode;
import io.sirix.node.interfaces.NameNode;
import io.sirix.node.interfaces.Node;
import io.sirix.node.interfaces.NumericValueNode;
import io.sirix.node.interfaces.StructNode;
import io.sirix.node.interfaces.ValueNode;
import io.sirix.node.json.ArrayNode;
import io.sirix.node.json.BooleanNode;
import io.sirix.node.json.NumberNode;
import io.sirix.node.json.ObjectNamedArrayNode;
import io.sirix.node.json.ObjectNamedBooleanNode;
import io.sirix.node.json.ObjectNamedNumberNode;
import io.sirix.node.json.ObjectNamedObjectNode;
import io.sirix.node.json.ObjectNamedStringNode;
import io.sirix.node.json.ObjectNode;
import io.sirix.node.json.StringNode;
import io.sirix.page.ForcedForms;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.row.RowFormDiagnostics;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.StringCompressionType;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import com.sun.management.ThreadMXBean;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.lang.management.ManagementFactory;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Consumer;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-272, rule 8, for copies: what {@link StorageEngineReader#getRecord} gives for a key of a row page is the node
 * that it gives for the same key of a slotted page, wherever the reader has gone since. It fails for what it has
 * not read when its page was given back, and has everything once it was unbound.
 */
@Verifies("FMT-272")
@Isolated
final class RowCopyConformanceTest {

  /** Two pages, with nodes of every kind, and a third to which the reader goes. */
  private static final long KEYS = 2_048;
  private static final int OF_A_KIND = 6;
  private static final long OTHER_BYTES = 0xA5A5_A5A5_A5A5_A5A5L;
  /** Bits of an entry for a text column that keep its places inside a frame and its codes short, so that it gives a length. */
  private static final long LEADS_INTO_THE_FRAME = ~(0x3F000L | 0xFL << 31);
  private static final long SMALL_PLACE_OF_A_CODE = Long.MAX_VALUE & ~(0xFL << 17);
  /** More than any page has, and than an error with its stack trace takes. */
  private static final long MORE_THAN_A_PAGE = 1 << 20;

  @TempDir
  Path directory;

  private Database<JsonResourceSession> slottedDatabase;
  private Database<JsonResourceSession> rowDatabase;
  private JsonResourceSession slottedSession;
  private JsonResourceSession rowSession;
  private JsonNodeReadOnlyTrx slotted;
  private JsonNodeReadOnlyTrx rows;

  @BeforeEach
  void open() {
    final Path slottedPath = directory.resolve("slotted");
    final Path rowPath = directory.resolve("rows");
    try (final ForcedForms _ = ForcedForms.slotted()) {
      RowCursorConformanceTest.write(slottedPath, VersioningType.FULL, 7, 3, HashType.ROLLING, true);
    }
    try (final ForcedForms _ = ForcedForms.rows()) {
      RowCursorConformanceTest.write(rowPath, VersioningType.FULL, 7, 3, HashType.ROLLING, true);
    }
    Databases.clearGlobalCaches();
    slottedDatabase = Databases.openJsonDatabase(slottedPath);
    rowDatabase = Databases.openJsonDatabase(rowPath);
    slottedSession = slottedDatabase.beginResourceSession(RowCursorConformanceTest.RESOURCE);
    rowSession = rowDatabase.beginResourceSession(RowCursorConformanceTest.RESOURCE);
    slotted = slottedSession.beginNodeReadOnlyTrx();
    rows = rowSession.beginNodeReadOnlyTrx();
    // A cursor holds the page that it stands on, from the start. The pages of the copies are to go, so it stands behind them.
    assertTrue(rows.moveTo(KEYS + 5));
  }

  @AfterEach
  void close() {
    slotted.close();
    rows.close();
    slottedSession.close();
    rowSession.close();
    slottedDatabase.close();
    rowDatabase.close();
    Databases.clearGlobalCaches();
  }

  private static DataRecord record(final JsonNodeReadOnlyTrx cursor, final long key) {
    return cursor.getStorageEngineReader().getRecord(key, IndexType.DOCUMENT, -1);
  }

  /** The node from the slotted form, which refers to no page. */
  private DataRecord expected(final long key) {
    final DataRecord node = record(slotted, key);
    if (node instanceof FlyweightNode copy) {
      copy.unbind();
    }
    return node;
  }

  /** A few nodes of each kind that a row has. */
  private List<Long> keys() {
    final int[] ofKind = new int[256];
    final List<Long> keys = new ArrayList<>();
    final Set<NodeKind> seen = EnumSet.noneOf(NodeKind.class);
    for (long key = 0; key < KEYS; key++) {
      if (record(rows, key) instanceof FlyweightNode copy && copy.isBound()
          && ofKind[((NodeKind) copy.getKind()).getId() & 0xFF]++ < OF_A_KIND) {
        keys.add(key);
        seen.add((NodeKind) copy.getKind());
      }
    }
    final Set<NodeKind> missing = EnumSet.copyOf(RowCursorConformanceTest.KINDS);
    missing.removeAll(seen);
    // The document root is no record of a row that changes: it has nothing that would be read later.
    assertEquals(EnumSet.of(NodeKind.JSON_DOCUMENT), missing);
    return keys;
  }

  /** The reader goes to another page, the page of the copies is given back, and its memory gets other bytes. */
  private void giveBackThePages() {
    final NodeStorageEngineReader reader = (NodeStorageEngineReader) rows.getStorageEngineReader();
    final Set<KeyValueLeafPage> pages = new HashSet<>();
    for (long key = 0; key < KEYS; key += 1_024) {
      record(rows, key + 1);
      pages.add(reader.getCurrentPage());
    }
    record(rows, KEYS + 5);
    giveBackAllPages(OTHER_BYTES);
    pages.forEach(page -> assertTrue(page.isClosed(), "page " + page.getPageKey() + " is still there"));
  }

  /** All pages but that of the last record are given back, and their memory gets other bytes. */
  private static void giveBackAllPages(final long content) {
    giveBackAllPages(content, content);
  }

  /** The same with two longs in turn, as an entry for a text column has them. */
  private static void giveBackAllPages(final long first, final long second) {
    Databases.clearGlobalCaches();
    final MemorySegmentAllocator allocator = Allocators.getInstance();
    final List<MemorySegment> frames = new ArrayList<>();
    for (int bytes = 1 << 12; bytes <= 1 << 18; bytes <<= 1) {
      for (int i = 0; i < 8; i++) {
        final MemorySegment frame = allocator.allocate(bytes);
        for (long at = 0; at < bytes; at += Long.BYTES) {
          frame.set(ValueLayout.JAVA_LONG_UNALIGNED, at, (at & Long.BYTES) == 0
              ? first
              : second);
        }
        frames.add(frame);
      }
    }
    frames.forEach(allocator::release);
  }

  private static List<Method> accessors(final DataRecord node) {
    return RowCursorConformanceTest.accessorsOf(node.getClass()).stream().filter(RowCursorConformanceTest::isValue).toList();
  }

  @Test
  void eachAccessorIsRightWhenItIsAskedFirstAndTheReaderHasGone() {
    for (final long key : keys()) {
      final DataRecord expected = expected(key);
      for (final long next : new long[] {key ^ 1, key + 1_024, KEYS + 5}) {
        for (final Method accessor : accessors(expected)) {
          final DataRecord copy = record(rows, key);
          assertTrue(((FlyweightNode) copy).isBound());
          assertNotSame(copy, record(rows, next));
          assertEquals(RowCursorConformanceTest.call(accessor, expected), RowCursorConformanceTest.call(accessor, copy),
              expected.getKind() + " " + key + ": " + accessor.getName() + " after " + next);
          assertEquals(RowCursorConformanceTest.call(accessor, expected), RowCursorConformanceTest.call(accessor, copy),
              expected.getKind() + " " + key + ": " + accessor.getName() + " once more");
        }
      }
    }
  }

  @Test
  void textsAndNumbersAreReadIntoTheMemoryOfTheCaller() {
    for (final long key : keys()) {
      final DataRecord expected = expected(key);
      final String node = expected.getKind() + " " + key;
      if (expected instanceof ValueNode text) {
        final byte[] value = text.getRawValue();
        if (expected instanceof StringNode) {
          assertTrue(((StringNode) record(rows, key)).rawValueEquals(value), node);
          final byte[] other = Arrays.copyOf(value, value.length + 1);
          assertFalse(((StringNode) record(rows, key)).rawValueEquals(other), node);
        } else {
          for (final int room : new int[] {0, Math.max(0, value.length - 1), value.length, value.length + 3}) {
            final byte[] bytes = new byte[room];
            final byte[] found = new byte[room];
            assertEquals(((ObjectNamedStringNode) expected).readFusedStringUtf8(bytes),
                ((ObjectNamedStringNode) record(rows, key)).readFusedStringUtf8(found), node + " into " + room);
            assertArrayEquals(bytes, found, node + " into " + room);
          }
        }
      }
      if (expected instanceof NumericValueNode) {
        final long[] number = {7, 7, 7};
        final long[] found = number.clone();
        assertEquals(primitive(expected, number), primitive(record(rows, key), found), node);
        assertArrayEquals(number, found, node);
      }
    }
  }

  private static byte primitive(final DataRecord node, final long[] target) {
    return node instanceof NumberNode number
        ? number.readPrimitiveNumber(target, 1)
        : ((ObjectNamedNumberNode) node).readPrimitiveNumber(target, 1);
  }

  /** The ways to make a copy free of its page, each of which gives the node to ask afterwards. */
  private static List<Function<FlyweightNode, DataRecord>> waysToFree() {
    return List.of(copy -> {
      copy.unbind();
      return copy;
    }, FlyweightNode::toSnapshot, copy -> {
      image(copy);
      return copy;
    }, copy -> {
      ((Node) copy).setPreviousRevision(((Node) copy).getPreviousRevisionNumber());
      return copy;
    }, copy -> {
      ((Node) copy).setLastModifiedRevision(((Node) copy).getLastModifiedRevisionNumber());
      return copy;
    });
  }

  private static byte[] image(final FlyweightNode node) {
    final MemorySegment image = MemorySegment.ofArray(new byte[64_000]);
    return image.asSlice(0, node.serializeToHeap(image, 0, true)).toArray(ValueLayout.JAVA_BYTE);
  }

  @Test
  void aCopyThatWasMadeFreeAnswersWhenItsPageIsGone() {
    final List<Long> keys = keys();
    final List<Function<FlyweightNode, DataRecord>> ways = waysToFree();
    final List<DataRecord> free = new ArrayList<>();
    for (final long key : keys) {
      for (final Function<FlyweightNode, DataRecord> way : ways) {
        final DataRecord node = way.apply((FlyweightNode) record(rows, key));
        assertFalse(((FlyweightNode) node).isBound(), node.getKind() + " " + key);
        free.add(node);
      }
    }
    giveBackThePages();
    for (int i = 0; i < free.size(); i++) {
      final long key = keys.get(i / ways.size());
      final String node = "node " + key + " made free by way " + i % ways.size();
      assertEquals(RowCursorConformanceTest.answers(expected(key)), RowCursorConformanceTest.answers(free.get(i)), node);
      assertArrayEquals(image((FlyweightNode) expected(key)), image((FlyweightNode) free.get(i)), node);
    }
  }

  @Test
  void aCopySaysThatItsPageWasGivenBackAndGivesNoOtherAnswer() {
    final List<Long> keys = keys();
    final List<DataRecord> copies = new ArrayList<>();
    keys.forEach(key -> copies.add(record(rows, key)));
    final List<Consumer<DataRecord>> late = List.of(copy -> ((Node) copy).getPreviousRevisionNumber(),
        copy -> ((Node) copy).getLastModifiedRevisionNumber(), copy -> ((Node) copy).getDeweyID(),
        copy -> ((FlyweightNode) copy).unbind(),
        copy -> ((FlyweightNode) copy).toSnapshot(), copy -> image((FlyweightNode) copy),
        copy -> ((Node) copy).setPreviousRevision(1), copy -> ((Node) copy).setLastModifiedRevision(1));
    giveBackThePages();
    // The memory may not even be there any more, so it is not looked at.
    RowFormDiagnostics.atPageRead(() -> {
      throw new AssertionError("reads the memory of a page that was given back");
    });
    try {
      requireRefused(keys, copies, late);
    } finally {
      RowFormDiagnostics.atPageRead(null);
    }
  }

  private void requireRefused(final List<Long> keys, final List<DataRecord> copies, final List<Consumer<DataRecord>> late) {
    for (int i = 0; i < copies.size(); i++) {
      final DataRecord copy = copies.get(i);
      final DataRecord expected = expected(keys.get(i));
      final String node = expected.getKind() + " " + keys.get(i);
      for (final Consumer<DataRecord> question : late) {
        refused(() -> question.accept(copy), node);
      }
      switch (copy) {
        case StringNode text -> {
          refused(text::getRawValue, node);
          refused(text::getValue, node);
          refused(() -> text.rawValueEquals(((StringNode) expected).getRawValue()), node);
        }
        case ObjectNamedStringNode text -> {
          refused(text::getRawValue, node);
          refused(() -> text.readFusedStringUtf8(new byte[9_000]), node);
        }
        case NumberNode number -> {
          refused(number::getValue, node);
          refused(() -> primitive(number, new long[3]), node);
        }
        case ObjectNamedNumberNode number -> {
          refused(number::getValue, node);
          refused(() -> primitive(number, new long[3]), node);
        }
        case BooleanNode value -> refused(value::getValue, node);
        case ObjectNamedBooleanNode value -> refused(value::getValue, node);
        default -> {
          // The other kinds have no value.
        }
      }
      final StructNode structure = (StructNode) copy;
      refused(structure::getParentKey, node);
      refused(structure::getLeftSiblingKey, node);
      refused(structure::getRightSiblingKey, node);
      if (isStructure(expected)) {
        refused(structure::getFirstChildKey, node);
        refused(structure::getLastChildKey, node);
        refused(structure::getChildCount, node);
        refused(structure::getDescendantCount, node);
      }
      if (copy instanceof NameNode named) {
        refused(named::getLocalNameKey, node);
        refused(named::getPathNodeKey, node);
      }
      assertEquals(keys.get(i), copy.getNodeKey());
      assertEquals(expected.getKind(), copy.getKind());
    }
  }

  /**
   * Another thread can give the page back while a copy reads it. The memory may have other bytes from then on, so whatever is
   * read is worth nothing. This gives it back at each place where a question reads the page, one after the other. Once the
   * memory gets other bytes, and once it still has those of the page, so that nothing but the page itself says that it is gone.
   */
  @Test
  void aCopySaysThatItsPageWasGivenBackWhileItWasRead() {
    assertTrue(RowFormDiagnostics.ENABLED, "nobody would be told of a read");
    final Set<Object> seen = new HashSet<>();
    for (final long key : keys()) {
      final DataRecord expected = expected(key);
      final Set<Object> interrupted = new HashSet<>();
      questions(expected).forEach((name, question) -> {
        final Object answer = question.apply(expected);
        for (int read = 2; read < 200; read++) {
          final boolean overwritten = (read & 1) == 0;
          final DataRecord copy = record(rows, key);
          record(rows, KEYS + 5);
          final int[] left = {read / 2};
          RowFormDiagnostics.atPageRead(() -> {
            if (--left[0] == 0) {
              if (overwritten) {
                giveBackAllPages(OTHER_BYTES);
              } else {
                Databases.clearGlobalCaches();
              }
            }
          });
          final String node = expected.getKind() + " " + key + ", " + name + ", given back at read " + read / 2 + ", overwritten " + overwritten;
          final Object found;
          try {
            found = question.apply(copy);
          } catch (final IllegalStateException refusal) {
            assertTrue(left[0] <= 0 && refusal.getMessage().contains("was given back"), node + ": " + refusal);
            interrupted.add(name);
            continue;
          } finally {
            RowFormDiagnostics.atPageRead(null);
          }
          assertTrue(left[0] > 0, node + " gave " + found);
          assertEquals(answer, found, node);
          return;
        }
        throw new AssertionError(expected.getKind() + " " + key + ", " + name + " reads without an end");
      });
      assertTrue(interrupted.containsAll(Set.of("getParentKey", "getRightSiblingKey", "getPreviousRevisionNumber", "unbind", "image")),
          expected.getKind() + ": " + interrupted);
      seen.addAll(interrupted);
    }
    assertTrue(seen.containsAll(Set.of("getFirstChildKey", "getLastChildKey", "getLeftSiblingKey", "getChildCount",
        "getDescendantCount", "getLastModifiedRevisionNumber", "getLocalNameKey", "getPathNodeKey", "getValue", "getRawValue",
        "primitive", "bytes", "same")), seen.toString());
  }

  /** A text is as long as its page says. When other memory says it, no array of that length is made before that is noticed. */
  @Test
  void aTextThatIsGivenBackWhileItWasReadMakesNoArrayOfAnyLength() {
    assertTrue(RowFormDiagnostics.ENABLED, "nobody would be told of a read");
    final ThreadMXBean threads = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    final Random random = new Random(11);
    for (final long key : keys()) {
      if (!(expected(key) instanceof ValueNode)) {
        continue;
      }
      for (int i = 0; i < 25; i++) {
        final long content = random.nextLong() & LEADS_INTO_THE_FRAME;
        // One long for all says that texts are packed. Every second time the entry is that of a dictionary, whose texts can be longer.
        final long where = (i & 1) == 0
            ? content
            : random.nextLong() & LEADS_INTO_THE_FRAME & SMALL_PLACE_OF_A_CODE;
        final long texts = (i & 1) == 0
            ? content
            : content | Long.MIN_VALUE;
        for (int read = 1; read < 100; read++) {
          final ValueNode copy = (ValueNode) record(rows, key);
          record(rows, KEYS + 5);
          final int[] left = {read};
          final long[] since = {0};
          RowFormDiagnostics.atPageRead(() -> {
            if (--left[0] == 0) {
              giveBackAllPages(texts, where);
              since[0] = threads.getCurrentThreadAllocatedBytes();
            }
          });
          try {
            copy.getRawValue();
          } catch (final IllegalStateException _) {
            // As it has to be.
          } finally {
            RowFormDiagnostics.atPageRead(null);
          }
          if (left[0] > 0) {
            break;
          }
          final long taken = threads.getCurrentThreadAllocatedBytes() - since[0];
          assertTrue(taken < MORE_THAN_A_PAGE, "node " + key + ", given back at read " + read + ", memory of " + texts + " and " + where
              + ": " + taken + " bytes");
        }
      }
    }
  }

  /** A reader that starts finds the pages that others brought into memory, and does not need another page for that. */
  @Test
  void aNewReaderFindsThePagesOfOthers() {
    final List<Long> keys = keys();
    for (final long key : keys) {
      try (final StorageEngineReader reader = rowSession.beginStorageEngineReader()) {
        final DataRecord copy = reader.getRecord(key, IndexType.DOCUMENT, -1);
        assertEquals(expected(key), copy);
        assertEquals(expected(key).toString(), copy.toString());
      }
    }
  }

  /** The strings of a page can be compressed with a table that lies on another page. */
  @Test
  void aNewReaderFindsTheCompressedTextsOnThePagesOfOthers() throws ReflectiveOperationException {
    final Path store = directory.resolve("compressed");
    Databases.createJsonDatabase(new DatabaseConfiguration(store));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(store)) {
      database.createResource(ResourceConfiguration.newBuilder("r").stringCompressionType(StringCompressionType.FSST).build());
      try (final JsonResourceSession session = database.beginResourceSession("r")) {
        try (final JsonNodeTrx writer = session.beginNodeTrx()) {
          final StringBuilder texts = new StringBuilder("[0");
          for (int i = 0; i < 3_000; i++) {
            texts.append(",\"a sentence that is much like the others, number ").append(i).append('"');
          }
          writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(texts.append(']').toString()));
        }
        Databases.clearGlobalCaches();
        try (final StorageEngineReader other = session.beginStorageEngineReader()) {
          assertEquals(NodeKind.ARRAY, other.getRecord(1, IndexType.DOCUMENT, -1).getKind());
          final KeyValueLeafPage page = ((NodeStorageEngineReader) other).getCurrentPage();
          assertNotEquals(KeyValueLeafPage.NO_FSST_SYMBOL_TABLE_ID, page.getFsstSymbolTableId(), "the texts are not compressed");
          // A page out of the file has only the number of its table until somebody needs a text.
          for (final String name : new String[] {"fsstSymbolTable", "parsedFsstSymbols"}) {
            final Field table = KeyValueLeafPage.class.getDeclaredField(name);
            table.setAccessible(true);
            table.set(page, null);
          }
          try (final StorageEngineReader reader = session.beginStorageEngineReader()) {
            for (int number = 0; number < 2; number++) {
              final StringNode text = (StringNode) reader.getRecord(3L + number, IndexType.DOCUMENT, -1);
              assertEquals("a sentence that is much like the others, number " + number,
                  new String(text.getRawValue(), StandardCharsets.UTF_8));
              reader.getRecord(2_000, IndexType.DOCUMENT, -1);
            }
            reader.getRecord(3, IndexType.DOCUMENT, -1);
            assertSame(page, ((NodeStorageEngineReader) reader).getCurrentPage(), "the reader holds the page of its record");
          }
        }
      }
    }
  }

  /**
   * A longer text in an array is read eight bytes at a time, and the page can go in the middle of it.
   */
  @Test
  void aLongerTextIsNotReadFromAPageThatIsGone() {
    final Path store = directory.resolve("texts");
    Databases.createJsonDatabase(new DatabaseConfiguration(store));
    try (final ForcedForms _ = ForcedForms.rows();
        final Database<JsonResourceSession> database = Databases.openJsonDatabase(store)) {
      database.createResource(ResourceConfiguration.newBuilder("r").build());
      try (final JsonResourceSession session = database.beginResourceSession("r")) {
        try (final JsonNodeTrx writer = session.beginNodeTrx()) {
          writer.insertSubtreeAsFirstChild(
              JsonShredder.createStringReader("[0" + ",\"a text with more than eight bytes\"".repeat(3_000) + ']'));
        }
        Databases.clearGlobalCaches();
        final byte[] text = "a text with more than eight bytes".getBytes(StandardCharsets.UTF_8);
        try (final JsonNodeReadOnlyTrx cursor = session.beginNodeReadOnlyTrx()) {
          assertTrue(cursor.moveTo(KEYS + 5));
          final StringNode compared = (StringNode) record(cursor, 100);
          assertTrue(compared.isBound());
          assertTrue(compared.rawValueEquals(text));
          int read = 0;
          final int[] left = new int[1];
          do {
            final StringNode copy = (StringNode) record(cursor, 100);
            record(cursor, KEYS + 5);
            left[0] = ++read;
            RowFormDiagnostics.atPageRead(() -> {
              if (--left[0] == 0) {
                Databases.clearGlobalCaches();
              }
            });
            try {
              copy.unbind();
              assertTrue(left[0] > 0, "the page was given back at read " + read);
              assertArrayEquals(text, copy.getRawValue());
            } catch (final IllegalStateException gone) {
              assertTrue(left[0] <= 0 && gone.getMessage().contains("was given back"), gone.getMessage());
            } finally {
              RowFormDiagnostics.atPageRead(null);
            }
          } while (left[0] <= 0);
          assertTrue(read > text.length / Long.BYTES, "the text was not read in parts");
        }
      }
    }
  }

  /** Rule 8: whoever has the text of a copy already is told too when the page is given back while the rest is read. */
  @Test
  void aCopyWhoseTextWasAskedSaysThatItsPageWasGivenBack() {
    assertTrue(RowFormDiagnostics.ENABLED, "nobody would be told of a read");
    int refused = 0;
    for (final long key : keys()) {
      if (!(expected(key) instanceof ValueNode)) {
        continue;
      }
      final byte[] text = ((ValueNode) expected(key)).getRawValue();
      final String image = Arrays.toString(image((FlyweightNode) expected(key)));
      for (int read = 1;; read++) {
        final DataRecord copy = record(rows, key);
        record(rows, KEYS + 5);
        assertArrayEquals(text, ((ValueNode) copy).getRawValue());
        final int[] left = {read};
        RowFormDiagnostics.atPageRead(() -> {
          if (--left[0] == 0) {
            giveBackAllPages(OTHER_BYTES);
          }
        });
        final String node = "node " + key + ", given back at read " + read;
        try {
          assertEquals(image, Arrays.toString(image((FlyweightNode) copy)), node);
          assertTrue(left[0] > 0, node);
          break;
        } catch (final IllegalStateException refusal) {
          assertTrue(left[0] <= 0 && refusal.getMessage().contains("was given back"), node + ": " + refusal);
          refused++;
        } finally {
          RowFormDiagnostics.atPageRead(null);
        }
      }
    }
    assertTrue(refused > 50, "only " + refused);
  }

  /** What can be asked of a node like this, each with an answer that has an equality. */
  private static Map<String, Function<DataRecord, Object>> questions(final DataRecord node) {
    final Map<String, Function<DataRecord, Object>> questions = new TreeMap<>();
    for (final Method accessor : accessors(node)) {
      questions.put(accessor.getName(), asked -> {
        try {
          final Object answer = accessor.invoke(asked);
          return answer instanceof byte[] bytes
              ? Arrays.toString(bytes)
              : String.valueOf(answer);
        } catch (final InvocationTargetException e) {
          if (e.getCause() instanceof IllegalStateException refusal) {
            throw refusal;
          }
          return e.getCause().getClass();
        } catch (final IllegalAccessException e) {
          throw new AssertionError(e);
        }
      });
    }
    questions.put("unbind", asked -> {
      ((FlyweightNode) asked).unbind();
      return "";
    });
    questions.put("image", asked -> Arrays.toString(image((FlyweightNode) asked)));
    if (node instanceof NumericValueNode) {
      questions.put("primitive", asked -> {
        final long[] target = new long[2];
        return primitive(asked, target) + Arrays.toString(target);
      });
    }
    if (node instanceof ObjectNamedStringNode text) {
      final int length = text.getRawValue().length;
      questions.put("bytes", asked -> {
        final byte[] target = new byte[length];
        return ((ObjectNamedStringNode) asked).readFusedStringUtf8(target) + Arrays.toString(target);
      });
    }
    if (node instanceof StringNode text) {
      final byte[] value = text.getRawValue();
      questions.put("same", asked -> ((StringNode) asked).rawValueEquals(value));
    }
    return questions;
  }

  /** A changed copy has its new value and all others of the page, which may be gone then. */
  @Test
  void aCopyIsFreeAfterEachChangeAndHasTheOtherFieldsOfItsPage() {
    final List<DataRecord> changed = new ArrayList<>();
    final List<DataRecord> expected = new ArrayList<>();
    final List<String> names = new ArrayList<>();
    for (final long key : keys()) {
      for (final Map.Entry<String, Consumer<DataRecord>> change : changes(expected(key)).entrySet()) {
        final String name = expected(key).getKind() + " " + key + ": " + change.getKey();
        final DataRecord slot = expected(key);
        final DataRecord copy = record(rows, key);
        assertEquals(refusalOf(change.getValue(), slot), refusalOf(change.getValue(), copy), name);
        assertEquals(RowCursorConformanceTest.answers(expected(key)), RowCursorConformanceTest.answers(record(rows, key)),
            name + " changed the page");
        expected.add(slot);
        changed.add(copy);
        names.add(name);
      }
    }
    // A change of what the kind does not have changes nothing, and the copy may still be one that reads its page.
    for (int i = 0; i < changed.size(); i++) {
      if (((FlyweightNode) changed.get(i)).isBound()) {
        final boolean mayHaveChildren = isStructure(changed.get(i));
        assertTrue(names.get(i).matches(mayHaveChildren
            ? ".*(Type|URI|Prefix).*"
            : ".*(Type|URI|Prefix|Child|Count|Hash).*"), names.get(i) + " left it bound");
        ((FlyweightNode) changed.get(i)).unbind();
      }
    }
    giveBackThePages();
    for (int i = 0; i < changed.size(); i++) {
      assertEquals(RowCursorConformanceTest.answers(expected.get(i)), RowCursorConformanceTest.answers(changed.get(i)), names.get(i));
      assertArrayEquals(image((FlyweightNode) expected.get(i)), image((FlyweightNode) changed.get(i)), names.get(i));
    }
  }

  private static boolean isStructure(final DataRecord node) {
    return node instanceof ObjectNode || node instanceof ArrayNode || node instanceof ObjectNamedObjectNode
        || node instanceof ObjectNamedArrayNode;
  }

  private static Object refusalOf(final Consumer<DataRecord> change, final DataRecord node) {
    try {
      change.accept(node);
      return "";
    } catch (final RuntimeException refusal) {
      return refusal.getClass();
    }
  }

  private static Map<String, Consumer<DataRecord>> changes(final DataRecord node) {
    final Map<String, Consumer<DataRecord>> changes = new TreeMap<>();
    for (final Method method : node.getClass().getMethods()) {
      if (!method.getName().startsWith("set") || method.getParameterCount() != 1 || method.isBridge()) {
        continue;
      }
      final Class<?> type = method.getParameterTypes()[0];
      final Object value;
      if (type == long.class) {
        value = node.getNodeKey() + 3;
      } else if (type == int.class) {
        value = 77;
      } else {
        continue;
      }
      changes.put(method.getName(), changed -> {
        try {
          method.invoke(changed, value);
        } catch (final InvocationTargetException e) {
          if (e.getCause() instanceof RuntimeException refusal) {
            throw refusal;
          }
          throw new AssertionError(e);
        } catch (final IllegalAccessException e) {
          throw new AssertionError(e);
        }
      });
    }
    if (node instanceof ValueNode || node instanceof NumericValueNode || node instanceof BooleanNode
        || node instanceof ObjectNamedBooleanNode) {
      changes.put("value", changed -> changeValue((Node) changed));
    }
    final byte[] plain = "plain".getBytes(StandardCharsets.UTF_8);
    if (node instanceof StringNode) {
      changes.put("value with a table", changed -> ((StringNode) changed).setRawValue(plain, false, null));
    } else if (node instanceof ObjectNamedStringNode) {
      changes.put("value with a table", changed -> ((ObjectNamedStringNode) changed).setRawValue(plain, false, null));
    }
    return changes;
  }

  /** Two nodes are the same whether their fields were read yet or not. */
  @Test
  void aCopyIsEqualToTheSameNodeAndSaysTheSameOfItself() {
    final List<Long> keys = keys();
    for (final long key : keys) {
      final DataRecord expected = expected(key);
      final String node = expected.getKind() + " " + key;
      assertEquals(expected.hashCode(), record(rows, key).hashCode(), node);
      assertEquals(expected.toString(), record(rows, key).toString(), node);
      assertTrue(record(rows, key).equals(expected), node);
      assertTrue(expected.equals(record(rows, key)), node);
      assertTrue(record(rows, key).equals(record(rows, key)), node);
      for (final long other : keys) {
        assertEquals(key == other, record(rows, key).equals(record(rows, other)), node + " and " + other);
      }
    }
  }

  /** What stays in the page of a value that went to an overflow page is made of the fields of the copy. */
  @Test
  void aCopyWritesTheDescriptorOfItsOverflowPage() {
    for (final long key : keys()) {
      final MemorySegment slot = MemorySegment.ofArray(new byte[1_024]);
      final MemorySegment row = MemorySegment.ofArray(new byte[1_024]);
      if (expected(key) instanceof ObjectNamedStringNode text) {
        text.serializeOverflowDescriptorToHeap(slot, 0);
        ((ObjectNamedStringNode) record(rows, key)).serializeOverflowDescriptorToHeap(row, 0);
      } else if (expected(key) instanceof ObjectNamedNumberNode number) {
        number.serializeOverflowDescriptorToHeap(slot, 0);
        ((ObjectNamedNumberNode) record(rows, key)).serializeOverflowDescriptorToHeap(row, 0);
      }
      assertArrayEquals(slot.toArray(ValueLayout.JAVA_BYTE), row.toArray(ValueLayout.JAVA_BYTE), "node " + key);
    }
  }

  private static void refused(final Runnable question, final String node) {
    final String message = assertThrows(IllegalStateException.class, question::run, node).getMessage();
    assertTrue(message.contains("was given back"), node + ": " + message);
  }

  @Test
  void aChangeOfACopyLeavesTheRestAsItWas() {
    for (final long key : keys()) {
      final Node expected = (Node) expected(key);
      final Node previous = (Node) record(rows, key);
      previous.setPreviousRevision(4_711);
      expected.setPreviousRevision(4_711);
      assertEquals(RowCursorConformanceTest.answers((DataRecord) expected), RowCursorConformanceTest.answers((DataRecord) previous),
          "node " + key);
      final Node last = (Node) record(rows, key);
      final Node expectedLast = (Node) expected(key);
      last.setLastModifiedRevision(4_712);
      expectedLast.setLastModifiedRevision(4_712);
      changeValue(last);
      changeValue(expectedLast);
      assertEquals(RowCursorConformanceTest.answers((DataRecord) expectedLast), RowCursorConformanceTest.answers((DataRecord) last),
          "node " + key);
      // The value first: the revisions are still those of the page.
      final Node changed = (Node) record(rows, key);
      final Node expectedChanged = (Node) expected(key);
      changeValue(changed);
      changeValue(expectedChanged);
      assertEquals(RowCursorConformanceTest.answers((DataRecord) expectedChanged),
          RowCursorConformanceTest.answers((DataRecord) changed), "node " + key);
      assertArrayEquals(image((FlyweightNode) expectedChanged), image((FlyweightNode) changed), "node " + key);
      // And the page has not changed.
      assertEquals(RowCursorConformanceTest.answers(expected(key)), RowCursorConformanceTest.answers(record(rows, key)), "node " + key);
    }
  }

  private static void changeValue(final Node node) {
    switch (node) {
      case ValueNode text -> text.setRawValue("another".getBytes(StandardCharsets.UTF_8));
      case NumericValueNode number -> number.setValue(12_345);
      case BooleanNode value -> value.setValue(!value.getValue());
      case ObjectNamedBooleanNode value -> value.setValue(!value.getValue());
      default -> {
        // The other kinds have no value.
      }
    }
  }

  /**
   * A record is found by its key whatever is in memory: the page of the last record or another, pages that were
   * evicted, keys that no page and no indirect page has. The reader of another revision has its own pages.
   */
  @Test
  void aRecordIsFoundWhateverIsInMemory() {
    final Random random = new Random(3);
    final long last = rows.getMaxNodeKey();
    final long[] nowhere = {last + 1, last + 2_000, 1L << 21, (1L << 31) + 7, 1L << 40, 1L << 62, Long.MAX_VALUE};
    try (final JsonNodeReadOnlyTrx olderSlots = slottedSession.beginNodeReadOnlyTrx(1);
        final JsonNodeReadOnlyTrx olderRows = rowSession.beginNodeReadOnlyTrx(1)) {
      int absent = 0;
      for (int i = 0; i < 6_000; i++) {
        if (random.nextInt(400) == 0) {
          Databases.clearGlobalCaches();
        }
        final long key = random.nextInt(20) == 0
            ? nowhere[random.nextInt(nowhere.length)]
            : random.nextLong(last + 1);
        final boolean older = random.nextInt(4) == 0;
        final JsonNodeReadOnlyTrx slots = older
            ? olderSlots
            : slotted;
        final boolean there = slots.moveTo(key);
        for (final JsonNodeReadOnlyTrx cursor : new JsonNodeReadOnlyTrx[] {slots, older
            ? olderRows
            : rows}) {
          final DataRecord dataRecord = record(cursor, key);
          assertEquals(there, dataRecord != null, "node " + key);
          if (there) {
            assertEquals(key, dataRecord.getNodeKey());
            assertEquals(slots.getKind(), dataRecord.getKind(), "node " + key);
            assertEquals(slots.getParentKey(), ((Node) dataRecord).getParentKey(), "node " + key);
            assertEquals(slots.getPreviousRevisionNumber(), ((Node) dataRecord).getPreviousRevisionNumber(), "node "
                + key);
          }
        }
        absent += there
            ? 0
            : 1;
      }
      assertTrue(absent > 200, "only " + absent);
    }
  }

  /** Whoever fills a node anew does not want its old page to be read, nor to be asked for. */
  @Test
  void aCopyWhoseBindingWasClearedDoesNotReadThePage() {
    final List<DataRecord> copies = new ArrayList<>();
    keys().forEach(key -> copies.add(record(rows, key)));
    giveBackThePages();
    for (final DataRecord copy : copies) {
      ((FlyweightNode) copy).clearBinding();
      assertFalse(((FlyweightNode) copy).isBound());
      ((Node) copy).setPreviousRevision(21);
      ((Node) copy).setLastModifiedRevision(22);
      changeValue((Node) copy);
      assertEquals(21, ((Node) copy).getPreviousRevisionNumber());
      assertEquals(22, ((Node) copy).getLastModifiedRevisionNumber());
    }
  }
}
