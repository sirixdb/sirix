package io.sirix.access.node.json;

import com.sun.management.ThreadMXBean;
import io.sirix.access.Databases;
import io.sirix.access.trx.node.InternalNodeReadOnlyTrx;
import io.sirix.access.trx.node.json.objectvalue.PrimitiveNumberValue;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexType;
import io.sirix.node.NodeKind;
import io.sirix.node.interfaces.Node;
import io.sirix.node.json.NumberNode;
import io.sirix.node.json.ObjectNamedNumberNode;
import io.sirix.node.json.ObjectNamedStringNode;
import io.sirix.node.json.StringNode;
import io.sirix.page.ForcedForms;
import io.sirix.page.row.RowFormDiagnostics;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import java.lang.management.ManagementFactory;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The first question to a view that a cursor has of a record in a row (FMT-272, rule 8). A view reads what it is asked and no more,
 * so each question has a way of its own to the page, which it takes only when nothing was asked before.
 */
@Verifies("FMT-272")
@Isolated("The counters of row pages are of the whole process.")
final class RowViewConformanceTest {
  private static final long KEYS = 3_000;
  private static final int COMPARISONS = 20_000;

  @TempDir
  private Path directory;
  private Database<JsonResourceSession> database;
  private JsonResourceSession session;
  /** Its pages have rows. */
  private JsonNodeReadOnlyTrx rows;

  @BeforeEach
  void open() {
    final Path path = directory.resolve("views");
    try (final ForcedForms _ = ForcedForms.rows()) {
      RowCursorConformanceTest.write(path, VersioningType.FULL, 7, 1);
    }
    database = Databases.openJsonDatabase(path);
    session = database.beginResourceSession(RowCursorConformanceTest.RESOURCE);
    rows = session.beginNodeReadOnlyTrx(1);
  }

  @AfterEach
  void close() {
    rows.close();
    session.close();
    database.close();
    Databases.clearGlobalCaches();
  }

  /** The view of a record that nobody has asked anything, nor another record of its page since the cursor came to it. */
  private Object view(final long key) {
    assertTrue(rows.moveTo(key < 2_048
        ? KEYS
        : 2));
    assertTrue(rows.moveTo(key));
    return ((InternalNodeReadOnlyTrx<?>) rows).getStructuralNodeView();
  }

  private String text(final long key) {
    return view(key) instanceof StringNode
        ? rows.getValue()
        : null;
  }

  @Test
  void aTextIsComparedWithoutBeingAskedBefore() {
    int texts = 0;
    for (long key = 2; key < KEYS && rows.moveTo(key); key++) {
      final String text = text(key);
      if (text == null || text.length() > 1_000) {
        continue; // a longer one is in an overflow page
      }
      final byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
      final String node = "node " + key + ": " + text;
      assertTrue(((StringNode) view(key)).rawValueEquals(bytes), node);
      assertFalse(((StringNode) view(key)).rawValueEquals((text + "x").getBytes(StandardCharsets.UTF_8)), node);
      assertFalse(((StringNode) view(key)).rawValueEquals(null), node);
      if (bytes.length > 0) {
        bytes[bytes.length - 1] ^= 1;
        assertFalse(((StringNode) view(key)).rawValueEquals(bytes), node);
      }
      texts++;
    }
    assertEquals(100, texts); // one in each record
  }

  /** A comparison reads the text where it stands and makes no array of it: whoever wants the array reads the page after it. */
  @Test
  void aComparisonDoesNotTakeTheText() {
    assertTrue(RowFormDiagnostics.ENABLED, "nothing is counted");
    for (long key = 2; key < KEYS && rows.moveTo(key); key++) {
      final String text = text(key);
      if (text == null || text.length() > 1_000) {
        continue;
      }
      final StringNode view = (StringNode) view(key);
      final StringNode copy = (StringNode) ((InternalNodeReadOnlyTrx<?>) rows).getStorageEngineReader().getRecord(key, IndexType.DOCUMENT, -1);
      for (final StringNode node : new StringNode[] {view, copy}) {
        assertTrue(node.rawValueEquals(text.getBytes(StandardCharsets.UTF_8)));
        final long before = RowFormDiagnostics.pageLongs();
        assertEquals(text, new String(node.getRawValue(), StandardCharsets.UTF_8));
        assertTrue(RowFormDiagnostics.pageLongs() > before, "node " + key);
      }
    }
  }

  /** The same for a view of a page with slots: so many comparisons need less memory than one array each. */
  @Test
  void aComparisonOfASlottedTextMakesNoArray() {
    final Path path = directory.resolve("slotted");
    try (final ForcedForms _ = ForcedForms.slotted()) {
      RowCursorConformanceTest.write(path, VersioningType.FULL, 7, 1);
    }
    Databases.clearGlobalCaches();
    try (final Database<JsonResourceSession> slottedDatabase = Databases.openJsonDatabase(path);
        final JsonResourceSession slottedSession = slottedDatabase.beginResourceSession(RowCursorConformanceTest.RESOURCE);
        final JsonNodeReadOnlyTrx slotted = slottedSession.beginNodeReadOnlyTrx(1)) {
      long key = 2;
      while (!slotted.moveTo(key) || slotted.getKind() != NodeKind.STRING_VALUE || slotted.getValue().isEmpty()) {
        assertTrue(++key < KEYS);
      }
      final byte[] text = slotted.getValue().getBytes(StandardCharsets.UTF_8);
      final ThreadMXBean threads = assertInstanceOf(ThreadMXBean.class, ManagementFactory.getThreadMXBean());
      compare(slotted, key, text);
      final long before = threads.getCurrentThreadAllocatedBytes();
      compare(slotted, key, text);
      final long allocated = threads.getCurrentThreadAllocatedBytes() - before;
      assertTrue(allocated < (long) COMPARISONS * text.length, "bytes: " + allocated);
    }
  }

  private static void compare(final JsonNodeReadOnlyTrx cursor, final long key, final byte[] text) {
    for (int i = 0; i < COMPARISONS; i++) {
      cursor.moveTo(1);
      cursor.moveTo(key);
      final StringNode view = (StringNode) ((InternalNodeReadOnlyTrx<?>) cursor).getStructuralNodeView();
      assertTrue(view.rawValueEquals(text));
    }
  }

  private static byte read(final Object view, final long[] target) {
    return switch (view) {
      case NumberNode number -> number.readPrimitiveNumber(target, 1);
      case ObjectNamedNumberNode number -> number.readPrimitiveNumber(target, 1);
      default -> PrimitiveNumberValue.NONE;
    };
  }

  @Test
  void aNumberIsReadWithItsTypeWithoutBeingAskedBefore() {
    final int[] seen = new int[2];
    for (long key = 2; key < KEYS && rows.moveTo(key); key++) {
      final Object kind = view(key);
      if (!(kind instanceof NumberNode) && !(kind instanceof ObjectNamedNumberNode)) {
        continue;
      }
      final Number number = rows.getNumberValue();
      final byte type = switch (number) {
        case Integer _ -> PrimitiveNumberValue.INT;
        case Long _ -> PrimitiveNumberValue.LONG;
        default -> PrimitiveNumberValue.NONE;
      };
      final long[] target = {-3, -5, -7};
      final String node = "node " + key + ": " + number;
      assertEquals(type, read(view(key), target), node);
      if (type != PrimitiveNumberValue.NONE) {
        assertEquals(number.longValue(), target[1], node);
        seen[kind instanceof NumberNode
            ? 0
            : 1]++;
      }
      assertTrue(target[0] == -3 && target[2] == -7, node);
    }
    assertTrue(seen[0] > 50 && seen[1] > 50, seen[0] + " and " + seen[1]);
  }

  private static Object value(final Object view) {
    return switch (view) {
      case StringNode text -> text.getRawValue();
      case NumberNode number -> number.getValue();
      case ObjectNamedStringNode text -> text.getRawValue();
      case ObjectNamedNumberNode number -> number.getValue();
      default -> null;
    };
  }

  /** Whoever asks for a value alone does not pay for the links and the revisions of its record: they are read when they are asked for. */
  @Test
  void aValueIsReadWithoutTheRestOfItsRecord() {
    assertTrue(RowFormDiagnostics.ENABLED, "nothing is counted");
    int values = 0;
    for (long key = 2; key < KEYS && rows.moveTo(key); key++) {
      final Object view = view(key);
      if (value(view) == null || rows.getValue().length() > 1_000) {
        continue; // A record of an overflow page needs no page.
      }
      final long before = RowFormDiagnostics.pageLongs();
      ((Node) view).getPreviousRevisionNumber();
      assertTrue(RowFormDiagnostics.pageLongs() > before, "node " + key + ", " + view.getClass().getSimpleName());
      values++;
    }
    assertTrue(values > 100, "only " + values);
  }
}
