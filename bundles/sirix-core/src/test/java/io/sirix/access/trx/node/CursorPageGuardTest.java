package io.sirix.access.trx.node;

import io.sirix.access.trx.node.CursorStore.Format;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.access.trx.page.NodeStorageEngineReader;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeTrx;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.StorageEngineWriter;
import io.sirix.cache.PageGuard;
import io.sirix.index.IndexType;
import io.sirix.node.NodeKind;
import io.sirix.node.SirixDeweyID;
import io.sirix.node.interfaces.immutable.ImmutableNode;
import io.sirix.page.ChunkedBodyConfig;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.PageLayout;
import io.sirix.page.SlottedPages;
import io.sirix.page.PendingChunks;
import io.sirix.settings.Constants;
import io.sirix.settings.Fixed;
import io.sirix.settings.StringCompressionType;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.SplittableRandom;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * JAPI-119: a read-only cursor holds the page of its record once, whatever happens to the pages it
 * moves over, and a move that fails or throws leaves it where it was. JAPI-105: a key that no node
 * has is reported as such and moves nothing.
 */
final class CursorPageGuardTest {

  private static final int CHILDREN = 4_000;

  /** A key of the second record page and one of the third, far from the edges of their pages. */
  private static final long ON_A = CursorStore.PAGE_SPAN + 401;
  private static final long ON_B = 2 * CursorStore.PAGE_SPAN + 402;

  @TempDir
  Path directory;

  static Stream<Arguments> stores() {
    return Stream.of(Format.values())
                 .flatMap(
                     format -> Stream.of(VersioningType.values()).map(versioning -> Arguments.of(format, versioning)));
  }

  /**
   * A store whose latest revision changed one leaf of page A and of page B, so both have a history.
   */
  private CursorStore store(final Format format, final VersioningType versioning) throws Exception {
    final CursorStore store = CursorStore.create(directory, format, versioning, CHILDREN);
    try (NodeCursor writer = store.writer()) {
      store.setText(writer, firstTextFrom(store, writer, ON_A + 100), "changed on A");
      store.setText(writer, firstTextFrom(store, writer, ON_B + 100), "changed on B");
      CursorStore.commit(writer);
    }
    return store;
  }

  private static long firstTextFrom(final CursorStore store, final NodeCursor cursor, final long from) {
    for (long key = from; key < from + 8; key++) {
      if (cursor.moveTo(key) && store.onTextLeaf(cursor)) {
        return key;
      }
    }
    throw new IllegalStateException("no text leaf from " + from);
  }

  private static List<Object> expected(final CursorStore store, final long key) throws Exception {
    try (NodeCursor reader = store.reader()) {
      assertTrue(reader.moveTo(key));
      return store.recordAt(reader);
    }
  }

  @Verifies("JAPI-119")
  @ParameterizedTest
  @MethodSource("stores")
  void aCursorHoldsThePageOfItsRecordOnceAndNoOther(final Format format, final VersioningType versioning)
      throws Exception {
    try (CursorStore store = store(format, versioning)) {
      final KeyValueLeafPage a;
      final KeyValueLeafPage b;
      try (NodeCursor cursor = store.reader()) {
        assertTrue(cursor.moveTo(ON_A));
        a = store.pageOf(cursor, ON_A);
        b = store.pageOf(cursor, ON_B);
        assertEquals(1, a.getGuardCount(), "the page of the record is held once");
        assertEquals(0, b.getGuardCount());

        assertTrue(cursor.moveTo(ON_A + 1));
        assertEquals(1, a.getGuardCount(), "a move within the page takes no second guard");

        assertTrue(cursor.moveTo(ON_B));
        assertEquals(0, a.getGuardCount(), "the page the cursor left is given up");
        assertEquals(1, b.getGuardCount());
      }
      assertEquals(0, a.getGuardCount());
      assertEquals(0, b.getGuardCount(), "a closed cursor holds nothing");
    }
  }

  @Verifies("JAPI-119")
  @ParameterizedTest
  @MethodSource("stores")
  void aPageThatWentAwayBeforeTheMoveIsLookedUpAgain(final Format format, final VersioningType versioning)
      throws Exception {
    try (CursorStore store = store(format, versioning)) {
      final List<Object> onB = expected(store, ON_B);
      try (NodeCursor cursor = store.reader()) {
        assertTrue(cursor.moveTo(ON_A));

        final KeyValueLeafPage closed = store.pageOf(cursor, ON_B);
        closed.close();
        assertTrue(closed.isClosed(), "nobody held the page");
        assertTrue(cursor.moveTo(ON_B), "a closed page is no reason to call the node absent");
        assertEquals(onB, store.recordAt(cursor));
        assertEquals(0, closed.getGuardCount(), "the closed page was neither held nor released");

        assertTrue(cursor.moveTo(ON_A));
        final KeyValueLeafPage orphaned = store.pageOf(cursor, ON_B);
        assertNotSame(closed, orphaned);
        orphaned.markOrphaned();
        assertTrue(cursor.moveTo(ON_B), "an orphaned page is no reason to call the node absent");
        assertEquals(onB, store.recordAt(cursor));
        assertEquals(0, orphaned.getGuardCount(), "the orphaned page was neither held nor released");
        assertNotSame(orphaned, store.pageOf(cursor, ON_B));

        assertTrue(cursor.moveTo(ON_A));
        store.evictEverything();
        assertTrue(cursor.moveTo(ON_B), "an empty cache is no reason to call the node absent");
        assertEquals(onB, store.recordAt(cursor));
        assertEquals(1, store.pageOf(cursor, ON_B).getGuardCount());
      }
    }
  }

  /**
   * A cursor that has not moved stands on the document root, and that record is one like any other:
   * its page is held by the cursor, not by whatever its reader read last.
   */
  @Verifies("JAPI-105")
  @Verifies("JAPI-119")
  @ParameterizedTest
  @MethodSource("stores")
  void aNewCursorHoldsThePageOfTheDocumentRoot(final Format format, final VersioningType versioning) throws Exception {
    try (CursorStore store = store(format, versioning)) {
      final List<Object> root = expected(store, 0);
      final KeyValueLeafPage page;
      try (NodeCursor cursor = store.reader()) {
        page = store.pageOf(cursor, 0);
        assertEquals(1, page.getGuardCount(), "the page of the document root is held once");
        assertFalse(cursor.moveTo(CursorStore.transaction(cursor).getMaxNodeKey() + 1), "no node has that key");
        assertNotNull(CursorStore.transaction(cursor).getStorageEngineReader().getRecord(ON_B, IndexType.DOCUMENT, -1));
        assertEquals(1, page.getGuardCount(), "what else is read does not give the page up");
        store.evictEverything();
        page.retire();
        assertFalse(page.isClosed(), "the cursor still stands on the document root");
        assertEquals(root, store.recordAt(cursor));
        assertTrue(cursor.moveTo(ON_B));
        assertTrue(page.isClosed(), "the page is given up by the first move away from it");
      }
      try (NodeCursor writer = store.writer()) {
        assertFalse(writer.moveTo(CursorStore.transaction(writer).getMaxNodeKey() + 1));
        store.evictEverything();
        assertEquals(root, store.recordAt(writer));
      }
    }
  }

  @Verifies("JAPI-119")
  @ParameterizedTest
  @MethodSource("stores")
  void aCursorThatIsClosedMoreThanOnceReleasesOnce(final Format format, final VersioningType versioning)
      throws Exception {
    final long unguardedBefore = PageGuard.getUnguardedReleaseCount();
    try (CursorStore store = store(format, versioning); NodeCursor other = store.reader()) {
      assertTrue(other.moveTo(ON_A));
      final KeyValueLeafPage a = store.pageOf(other, ON_A);

      final NodeCursor cursor = store.reader();
      assertTrue(cursor.moveTo(ON_A));
      assertEquals(2, a.getGuardCount());
      cursor.close();
      cursor.close();
      assertEquals(1, a.getGuardCount(), "the other cursor keeps its guard");
      assertThrows(IllegalStateException.class, () -> cursor.moveTo(ON_B));
      assertThrows(IllegalStateException.class, () -> cursor.moveTo(ON_A));
      assertEquals(1, a.getGuardCount());

      // The session goes away under a cursor that is still open.
      store.closeSession();
      assertEquals(0, a.getGuardCount(), "a session closes its cursors, which give their pages up");
      assertThrows(IllegalStateException.class, () -> other.moveTo(ON_B));
      other.close();
      assertEquals(0, a.getGuardCount());
    }
    assertEquals(unguardedBefore, PageGuard.getUnguardedReleaseCount(), "nobody released a guard it did not hold");
  }

  /**
   * Someone else may still hold an orphaned page: that holder's guard is not the cursor's to take.
   */
  @Verifies("JAPI-119")
  @ParameterizedTest
  @MethodSource("stores")
  void aPageAnotherHolderKeepsAliveLosesNoGuard(final Format format, final VersioningType versioning) throws Exception {
    try (CursorStore store = store(format, versioning)) {
      final List<Object> onB = expected(store, ON_B);
      try (NodeCursor cursor = store.reader(); NodeCursor other = store.reader()) {
        assertTrue(cursor.moveTo(ON_A));
        assertTrue(other.moveTo(ON_B));
        final KeyValueLeafPage shared = store.pageOf(cursor, ON_B);
        final int heldByOther = shared.getGuardCount();
        assertEquals(1, heldByOther);
        shared.retire();
        assertFalse(shared.isClosed(), "the other cursor holds it");

        assertTrue(cursor.moveTo(ON_B));
        assertEquals(onB, store.recordAt(cursor));
        assertTrue(cursor.moveTo(ON_A));
        assertEquals(heldByOther, shared.getGuardCount(), "the other cursor still holds its page");
        assertEquals(onB, store.recordAt(other));
        assertTrue(other.moveTo(ON_A));
        assertTrue(shared.isClosed(), "the last holder of an orphaned page closes it");
      }
    }
  }

  @Verifies("JAPI-119")
  @ParameterizedTest
  @MethodSource("stores")
  void aRecordStaysReadableWhileItsPageIsRetired(final Format format, final VersioningType versioning)
      throws Exception {
    try (CursorStore store = store(format, versioning)) {
      final List<Object> onA = expected(store, ON_A);
      final List<Object> nextOnA = expected(store, ON_A + 1);
      try (NodeCursor cursor = store.reader()) {
        assertTrue(cursor.moveTo(ON_A));
        final KeyValueLeafPage page = store.pageOf(cursor, ON_A);
        store.evictEverything();
        page.retire();
        assertFalse(page.isClosed(), "the cursor holds the page");
        assertEquals(onA, store.recordAt(cursor));
        final KeyValueLeafPage read = store.pageOf(cursor, ON_B);
        assertNotNull(CursorStore.transaction(cursor).getStorageEngineReader().getRecord(ON_B, IndexType.DOCUMENT, -1));
        assertEquals(1, read.getGuardCount(), "the reader holds the page of the record it handed out");
        assertTrue(cursor.moveTo(ON_A + 1), "the page is still the page of its neighbours");
        assertEquals(1, read.getGuardCount(), "a move within the page asks the reader for nothing");
        assertEquals(nextOnA, store.recordAt(cursor));
        assertFalse(page.isClosed(), "a move within the page does not leave it");
        assertEquals(1, page.getGuardCount());
        assertTrue(cursor.moveTo(ON_B));
        assertTrue(page.isClosed(), "nobody holds the retired page any more");
      }
    }
  }

  /**
   * A value too long for its page lies on pages of its own. The cursor then stands on a copy, which
   * needs no page, and moves from it and to it like from and to any other record.
   */
  @Verifies("JAPI-105")
  @Verifies("JAPI-119")
  @ParameterizedTest
  @MethodSource("stores")
  void aRecordWithItsValueOnOtherPagesIsReadAsACopy(final Format format, final VersioningType versioning)
      throws Exception {
    try (CursorStore store = store(format, versioning)) {
      final String text = "long ".repeat(4_000);
      final long key;
      try (NodeCursor writer = store.writer()) {
        key = firstTextFrom(store, writer, ON_A);
        store.setText(writer, key, text);
        CursorStore.commit(writer);
      }
      final List<Object> fieldValues = expected(store, key);
      assertEquals(text, fieldValues.getLast());
      try (NodeCursor cursor = store.reader()) {
        // From another page and from the record's own.
        for (final long from : new long[] {ON_B, key + 8}) {
          assertTrue(cursor.moveTo(from));
          final KeyValueLeafPage left = store.pageOf(cursor, from);
          assertTrue(cursor.moveTo(key));
          assertEquals(fieldValues, store.recordAt(cursor));
          final KeyValueLeafPage own = store.pageOf(cursor, key);
          if (left != own) {
            assertEquals(0, left.getGuardCount(), "the page the cursor left is given up");
          }
          assertFalse(cursor.moveTo(Long.MAX_VALUE), "no node has that key");
          store.evictEverything();
          own.retire();
          assertEquals(fieldValues, store.recordAt(cursor), "the copy needs no page");
          assertTrue(cursor.moveTo(ON_B));
          assertTrue(own.isClosed(), "nobody holds the page the copy came from");
          assertEquals(1, store.pageOf(cursor, ON_B).getGuardCount());
        }
      }
    }
  }

  /** The same for a member of an object, whose name and links stay on the page of the record. */
  @Verifies("JAPI-105")
  @Verifies("JAPI-119")
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void aMemberWithItsValueOnOtherPagesIsReadAsACopy(final VersioningType versioning) throws Exception {
    final String text = "long ".repeat(4_000);
    final String digits = "7".repeat(9_000);
    final String object =
        "{\"short\":\"abc\",\"text\":\"" + text + "\",\"one\":1,\"number\":2,\"last\":\"xyz\"}";
    // The same object on the first record page and on a later one.
    try (CursorStore store = CursorStore.createJson(directory, versioning,
        "[" + object + ",0".repeat(2 * CursorStore.PAGE_SPAN) + "," + object + "]")) {
      final long[] all = store.keys();
      try (NodeCursor writer = store.writer()) {
        // Not in the document: the importer makes a string of a number of this length.
        for (final long number : new long[] {all[6], all[all.length - 2]}) {
          assertTrue(writer.moveTo(number));
          ((JsonNodeTrx) writer).setNumberValue(new BigInteger(digits));
        }
        CursorStore.commit(writer);
      }
      membersAreRead(store, Arrays.copyOfRange(all, 2, 8), text, digits);
      membersAreRead(store, Arrays.copyOfRange(all, all.length - 6, all.length), text, digits);
    }
  }

  /** Random moves over an object and its five members, whose keys are given in document order. */
  private static void membersAreRead(final CursorStore store, final long[] keys, final String text,
      final String digits) throws Exception {
    final List<String> names = List.of("short", "text", "one", "number", "last");
    final List<String> values = List.of("abc", text, "1", digits, "xyz");
    try (NodeCursor cursor = store.reader()) {
      final JsonNodeReadOnlyTrx json = (JsonNodeReadOnlyTrx) cursor;
      final StorageEngineReader engine = json.getStorageEngineReader();
      final long elsewhere = (keys[0] + CursorStore.PAGE_SPAN) % (2 * CursorStore.PAGE_SPAN);
      for (int member = 0; member < names.size(); member++) {
        if (values.get(member).length() < 10) {
          assertTrue(cursor.moveTo(keys[1 + member]));
          assertNotNull(engine.getRecord(elsewhere, IndexType.DOCUMENT, -1));
          assertEquals(1, store.pageOf(cursor, keys[0]).getGuardCount(),
              "a short value is read in its page, which the cursor holds");
        }
      }
      final SplittableRandom random = new SplittableRandom(3);
      int at = -1;
      for (int move = 0; move < 200; move++) {
        if (at >= 0 && random.nextInt(3) == 0) {
          assertFalse(cursor.moveTo(100_000), "no node has that key");
        } else {
          at = random.nextInt(names.size());
          assertTrue(cursor.moveTo(keys[1 + at]));
        }
        if (random.nextInt(5) == 0) {
          store.evictEverything();
        }
        assertEquals(keys[1 + at], cursor.getNodeKey());
        assertEquals(keys[0], cursor.getParentKey());
        assertEquals(at == 0
            ? -1
            : keys[at], cursor.getLeftSiblingKey());
        assertEquals(names.get(at), json.getName().getLocalName());
        assertEquals(at == 2 || at == 3, json.isNumberValue());
        assertEquals(values.get(at), json.isStringValue()
            ? json.getValue()
            : json.getNumberValue().toString());
      }
    }
  }

  @Verifies("JAPI-105")
  @Verifies("JAPI-119")
  @ParameterizedTest
  @MethodSource("stores")
  void aMoveToAKeyWithoutANodeChangesNothing(final Format format, final VersioningType versioning) throws Exception {
    try (CursorStore store = store(format, versioning)) {
      final long removed;
      final long root;
      try (NodeCursor writer = store.writer()) {
        assertTrue(writer.moveTo(ON_B));
        while (writer.getParentKey() != 1) {
          assertTrue(writer.moveToParent());
        }
        removed = writer.getNodeKey();
        store.remove(writer);
        CursorStore.commit(writer);
        root = CursorStore.transaction(writer).getMaxNodeKey();
      }
      final long[] absent = {removed, root + 1, root + 20L * CursorStore.PAGE_SPAN, Long.MAX_VALUE,
          Fixed.NULL_NODE_KEY.getStandardProperty(), -77};
      final List<Object> onA = expected(store, ON_A);
      try (NodeCursor cursor = store.reader()) {
        assertTrue(cursor.moveTo(ON_A));
        final KeyValueLeafPage a = store.pageOf(cursor, ON_A);
        final KeyValueLeafPage b = store.pageOf(cursor, removed);
        for (final long key : absent) {
          assertFalse(cursor.moveTo(key), "no node has the key " + key);
          assertEquals(onA, store.recordAt(cursor));
          assertEquals(1, a.getGuardCount(), "still held once after " + key);
          assertEquals(0, b.getGuardCount(), "not held after " + key);
        }
        // From a record of the very page that has no such record.
        assertTrue(cursor.moveTo(removed + 4));
        final List<Object> nearby = store.recordAt(cursor);
        assertFalse(cursor.moveTo(removed));
        assertEquals(nearby, store.recordAt(cursor));
        assertEquals(1, b.getGuardCount());
      }
      try (NodeCursor writer = store.writer()) {
        assertTrue(writer.moveTo(ON_A));
        for (final long key : absent) {
          assertFalse(writer.moveTo(key));
          assertEquals(onA, store.recordAt(writer));
        }
      }
    }
  }

  /**
   * A text of some length lies in its page in another form than a short one, and the DeweyID of a
   * record lies behind it: whatever a cursor stood on before, it reads those of its own record.
   */
  @Verifies("JAPI-105")
  @Verifies("JAPI-119")
  @ParameterizedTest
  @MethodSource("stores")
  void longTextsAndDeweyIdsAreThoseOfTheRecord(final Format format, final VersioningType versioning) throws Exception {
    for (final boolean deweyIds : new boolean[] {true, false}) {
      final Path own = Files.createDirectory(directory.resolve("deweyIds-" + deweyIds));
      try (CursorStore store = CursorStore.create(own, format, versioning, CHILDREN, deweyIds)) {
        final long[] texts = new long[24];
        final String[] values = new String[texts.length];
        final SirixDeweyID[] ids = new SirixDeweyID[texts.length];
        try (NodeCursor writer = store.writer()) {
          for (int i = 0; i < texts.length; i++) {
            texts[i] = firstTextFrom(store, writer, (i % 2 == 0
                ? ON_A
                : ON_B) + 10L * i);
            // Lengths up to and beyond what fits into a slot, each beside a short one.
            values[i] = i % 4 < 2
                ? "short " + i
                : i + " long".repeat(20 * i);
            store.setText(writer, texts[i], values[i]);
            ids[i] = CursorStore.transaction(writer).getDeweyID();
          }
          for (int i = 0; i < texts.length; i++) {
            assertTrue(writer.moveTo(texts[i]));
            assertEquals(values[i], store.recordAt(writer).getLast(), "the writer reads its own text");
            assertEquals(ids[i], CursorStore.transaction(writer).getDeweyID());
          }
          CursorStore.commit(writer);
        }
        assertEquals(deweyIds
            ? texts.length
            : 0, Arrays.stream(ids).filter(Objects::nonNull).distinct().count(), "every record has a DeweyID of its own");
        store.evictEverything();
        final SplittableRandom random = new SplittableRandom(9);
        try (NodeCursor cursor = store.reader()) {
          for (int move = 0; move < 400; move++) {
            final int at = random.nextInt(texts.length);
            assertTrue(cursor.moveTo(texts[at]));
            assertEquals(texts[at], cursor.getNodeKey());
            assertEquals(values[at], store.recordAt(cursor).getLast());
            assertEquals(ids[at], CursorStore.transaction(cursor).getDeweyID());
          }
        }
      }
    }
  }

  /** Whatever form the new record has in its page, the writer stands on it after the insertion. */
  @Verifies("JAPI-105")
  @ParameterizedTest
  @MethodSource("stores")
  void aWriterStandsOnTheTextItInserted(final Format format, final VersioningType versioning) throws Exception {
    try (CursorStore store = store(format, versioning); NodeCursor writer = store.writer()) {
      long last = CursorStore.transaction(writer).getMaxNodeKey();
      for (int words = 0; words < 400; words += 25) {
        assertTrue(writer.moveTo(ON_B));
        while (writer.getParentKey() != 1) {
          assertTrue(writer.moveToParent());
        }
        final String text = words + " long".repeat(words);
        store.insertTextAfter(writer, writer.getNodeKey(), text);
        assertTrue(writer.getNodeKey() > last, "the cursor stands on the new record");
        last = writer.getNodeKey();
        assertEquals(text, store.recordAt(writer).getLast());
      }
      CursorStore.commit(writer);
    }
  }

  /** A record its writer has removed is gone for the writer at once, before and after a flush. */
  @Verifies("JAPI-105")
  @ParameterizedTest
  @MethodSource("stores")
  void aWriterDoesNotFindWhatItRemoved(final Format format, final VersioningType versioning) throws Exception {
    try (CursorStore store = store(format, versioning); NodeCursor writer = store.writerFlushingEvery(5)) {
      final List<Long> removed = new ArrayList<>();
      for (int i = 0; i < 24; i++) {
        assertTrue(writer.moveTo(ON_A + 20L * i));
        while (writer.getParentKey() != 1) {
          assertTrue(writer.moveToParent());
        }
        removed.add(writer.getNodeKey());
        store.remove(writer);
        assertTrue(writer.moveTo(ON_B));
        final List<Object> onB = store.recordAt(writer);
        for (final long key : removed) {
          assertFalse(writer.moveTo(key), "the writer removed " + key);
          assertEquals(onB, store.recordAt(writer));
        }
      }
      CursorStore.commit(writer);
    }
  }

  /** Keys far beyond the last node, each with the slot of an existing record. */
  @Verifies("JAPI-105")
  @ParameterizedTest
  @MethodSource("stores")
  void aKeyThatDiffersFromANodesInAHighBitHasNoNode(final Format format, final VersioningType versioning)
      throws Exception {
    try (CursorStore store = store(format, versioning); NodeCursor cursor = store.reader()) {
      // Each from another page than the one before it.
      for (final long key : new long[] {ON_B, 1, ON_A, 2, ON_B, 0}) {
        assertTrue(cursor.moveTo(key));
        final List<Object> fieldValues = store.recordAt(cursor);
        for (int bit = 14; bit < Long.SIZE - 1; bit++) {
          assertFalse(cursor.moveTo(key + (1L << bit)), "no node has the key " + key + " + 2^" + bit);
          assertEquals(fieldValues, store.recordAt(cursor));
        }
      }
    }
  }

  /** The strings of a page are compressed with the symbol table of that page. */
  @Verifies("JAPI-105")
  @Verifies("JAPI-119")
  @SlottedPages("the symbol table of the strings of slots")
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void compressedStringsAreReadWithTheTableOfTheirPage(final VersioningType versioning) throws Exception {
    final int members = 1_000;
    final StringBuilder document = new StringBuilder("[");
    for (int i = 0; i < 2 * CursorStore.PAGE_SPAN; i++) {
      document.append('"').append(CursorStore.longTextOf(i)).append("\",");
    }
    document.append('{');
    for (int i = 0; i < members; i++) {
      document.append(i == 0
          ? "\"m"
          : ",\"m").append(i).append("\":\"").append(CursorStore.longTextOf(-i)).append('"');
    }
    try (CursorStore store =
        CursorStore.createJson(directory, versioning, StringCompressionType.FSST, document.append("}]").toString())) {
      final long[] keys = store.keys();
      final int object = 2 + 2 * CursorStore.PAGE_SPAN;
      assertEquals(object + 1 + members, keys.length);
      store.evictEverything();
      try (NodeCursor cursor = store.reader()) {
        final JsonNodeReadOnlyTrx json = (JsonNodeReadOnlyTrx) cursor;
        final SplittableRandom random = new SplittableRandom(5);
        for (int move = 0; move < 2_000; move++) {
          final int item = random.nextInt(object - 2);
          assertTrue(cursor.moveTo(keys[2 + item]));
          assertEquals(CursorStore.longTextOf(item), json.getValue());
          final int member = random.nextInt(members);
          assertTrue(cursor.moveTo(keys[object + 1 + member]));
          assertEquals(CursorStore.longTextOf(-member), json.getValue());
        }
        assertTrue(store.pageOf(cursor, keys[2]).getFsstSymbolTableId() > 0, "the strings are compressed");
        assertTrue(store.pageOf(cursor, keys[object + 1]).getFsstSymbolTableId() > 0, "the strings are compressed");
      }
    }
  }

  /** How a stored record can be damaged so that a move to it has to fail. */
  private enum Damage {
    /** A kind no record has. */
    UNKNOWN_KIND,
    /** A record in its generic form that ends after its first byte but one. */
    RECORD_ENDS_EARLY,
    /** An entry of length zero. */
    NO_BYTES,
    /** A kind that records of another index have. */
    KIND_OF_ANOTHER_INDEX
  }

  @Verifies("JAPI-105")
  @Verifies("JAPI-119")
  @SlottedPages("the damage is in the directory of the slots")
  @ParameterizedTest
  @MethodSource("stores")
  void aMoveToADamagedRecordThrowsAndChangesNothing(final Format format, final VersioningType versioning)
      throws Exception {
    try (CursorStore store = store(format, versioning)) {
      try (NodeCursor cursor = store.reader()) {
        for (final Damage damage : new Damage[] {Damage.UNKNOWN_KIND, Damage.RECORD_ENDS_EARLY,
            Damage.KIND_OF_ANOTHER_INDEX}) {
          // Every target has the kind of the record the cursor stands on, so both use one view.
          final long from = sameKindAs(cursor, ON_B, ON_A);
          for (final long target : new long[] {ON_B, sameKindAs(cursor, from, from + 1)}) {
            assertTrue(cursor.moveTo(from));
            final List<Object> before = store.recordAt(cursor);
            final KeyValueLeafPage own = store.pageOf(cursor, from);
            final KeyValueLeafPage damaged = store.pageOf(cursor, target);
            final long entry = damage(damaged, target, damage);
            try {
              assertThrows(RuntimeException.class, () -> cursor.moveTo(target), damage + " at " + target);
              assertEquals(before, store.recordAt(cursor), damage + ": the cursor stands where it stood");
              assertEquals(1, own.getGuardCount(), damage + ": its page is held once");
              if (damaged != own) {
                assertEquals(0, damaged.getGuardCount(), damage + ": the damaged page is not held");
              }
            } finally {
              setEntry(damaged, target, entry);
            }
            assertTrue(cursor.moveTo(target), "the cursor still works");
            assertEquals(target, cursor.getNodeKey());
          }
        }
      }
    }
  }

  /** The same for a writer between pages it has changed, whose record is read field by field. */
  @Verifies("JAPI-105")
  @Verifies("JAPI-119")
  @SlottedPages("the damage is in the directory of the slots")
  @ParameterizedTest
  @MethodSource("stores")
  void aWriterThatMeetsADamagedRecordStandsWhereItStood(final Format format, final VersioningType versioning)
      throws Exception {
    try (CursorStore store = store(format, versioning); NodeCursor writer = store.writer()) {
      final StorageEngineWriter engine = ((NodeTrx) writer).getStorageEngineWriter();
      // Texts the writer inserts, on two pages; a changed one would be read from an object instead.
      assertTrue(writer.moveTo(ON_B));
      while (writer.getParentKey() != 1) {
        assertTrue(writer.moveToParent());
      }
      final long child = writer.getNodeKey();
      final long[] texts = new long[2];
      for (int i = 0; i <= CursorStore.PAGE_SPAN; i++) {
        store.insertTextAfter(writer, child, "inserted " + i);
        texts[i == 0
            ? 0
            : 1] = writer.getNodeKey();
      }
      for (int i = 0; i < 4; i++) {
        final long from = texts[i % 2];
        final long target = texts[(i + 1) % 2];
        assertTrue(writer.moveTo(from));
        final List<Object> before = store.recordAt(writer);
        final KeyValueLeafPage damaged =
            engine.getModifiedPageForRead(target >> Constants.NDP_NODE_COUNT_EXPONENT, IndexType.DOCUMENT, -1);
        final long entry = damage(damaged, target, Damage.RECORD_ENDS_EARLY);
        try {
          assertThrows(RuntimeException.class, () -> writer.moveTo(target));
          assertEquals(before, store.recordAt(writer), "the writer stands where it stood");
        } finally {
          setEntry(damaged, target, entry);
        }
        assertTrue(writer.moveTo(target), "the writer still works");
        assertEquals(target, writer.getNodeKey());
      }
      CursorStore.commit(writer);
    }
  }

  /** A slot that names no byte holds no record. */
  @Verifies("JAPI-105")
  @Verifies("JAPI-119")
  @SlottedPages("an entry of length zero in the directory of the slots")
  @ParameterizedTest
  @MethodSource("stores")
  void aSlotWithoutBytesHasNoNode(final Format format, final VersioningType versioning) throws Exception {
    try (CursorStore store = store(format, versioning); NodeCursor cursor = store.reader()) {
      for (final long from : new long[] {ON_A, ON_B + 1}) {
        assertTrue(cursor.moveTo(from));
        final List<Object> before = store.recordAt(cursor);
        final KeyValueLeafPage page = store.pageOf(cursor, ON_B);
        final long entry = damage(page, ON_B, Damage.NO_BYTES);
        assertFalse(cursor.moveTo(ON_B));
        assertEquals(before, store.recordAt(cursor));
        assertEquals(1, store.pageOf(cursor, from).getGuardCount(), "the cursor holds what it held");
        assertEquals(from == ON_A
            ? 0
            : 1, page.getGuardCount(), "and nothing else");
        setEntry(page, ON_B, entry);
        assertTrue(cursor.moveTo(ON_B));
      }
    }
  }

  /**
   * If the record the cursor stands on is damaged as well, the move reports the record it was to
   * reach, and the other failure with it.
   */
  @Verifies("JAPI-119")
  @SlottedPages("the damage is in the directory of the slots")
  @ParameterizedTest
  @MethodSource("stores")
  void aMoveBetweenDamagedRecordsReportsBoth(final Format format, final VersioningType versioning) throws Exception {
    try (CursorStore store = store(format, versioning); NodeCursor cursor = store.reader()) {
      final long from = sameKindAs(cursor, ON_B, ON_A);
      final KeyValueLeafPage own = store.pageOf(cursor, from);
      final KeyValueLeafPage target = store.pageOf(cursor, ON_B);
      final long targetEntry = damage(target, ON_B, Damage.RECORD_ENDS_EARLY);
      assertTrue(cursor.moveTo(from));
      final RuntimeException alone = assertThrows(RuntimeException.class, () -> cursor.moveTo(ON_B));
      assertEquals(0, alone.getSuppressed().length);

      final long ownEntry = damage(own, from, Damage.UNKNOWN_KIND);
      final RuntimeException both = assertThrows(RuntimeException.class, () -> cursor.moveTo(ON_B));
      assertEquals(alone.getClass(), both.getClass(), "the failure of the move comes first");
      assertEquals(1, both.getSuppressed().length, "the failure to return to the record is not lost");
      assertEquals(1, own.getGuardCount());
      assertEquals(0, target.getGuardCount());
      setEntry(own, from, ownEntry);
      setEntry(target, ON_B, targetEntry);
      assertTrue(cursor.moveTo(ON_B), "the cursor still works");
    }
  }

  /**
   * A string whose page names a symbol table that does not exist cannot be read. Both cursors of the
   * case stand on strings, which share one view.
   */
  @Verifies("JAPI-105")
  @Verifies("JAPI-119")
  @SlottedPages("the symbol table of the strings of slots")
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void aMoveToAStringWithoutItsSymbolTableThrowsAndChangesNothing(final VersioningType versioning) throws Exception {
    try (CursorStore store = store(Format.JSON, versioning); NodeCursor cursor = store.reader()) {
      final long from = firstTextFrom(store, cursor, ON_A);
      final long target = firstTextFrom(store, cursor, ON_B);
      assertTrue(cursor.moveTo(from));
      final List<Object> before = store.recordAt(cursor);
      final KeyValueLeafPage own = store.pageOf(cursor, from);
      final KeyValueLeafPage damaged = store.pageOf(cursor, target);
      damaged.setFsstSymbolTableId(4_711);
      assertThrows(RuntimeException.class, () -> cursor.moveTo(target));
      assertEquals(before, store.recordAt(cursor), "the cursor stands where it stood");
      assertEquals(1, own.getGuardCount(), "its page is held once");
      assertEquals(0, damaged.getGuardCount(), "the damaged page is not held");

      damaged.retire();
      assertTrue(cursor.moveTo(target), "the page read again is sound");
      assertEquals(target, cursor.getNodeKey());
    }
  }

  /**
   * A page read for one record keeps the others compressed. A chunk whose bytes were damaged is found
   * out by the move that needs it, from the same page or from another one.
   */
  @Verifies("JAPI-105")
  @Verifies("JAPI-119")
  @SlottedPages("the compressed chunks of the slots")
  @ParameterizedTest
  @MethodSource("stores")
  void aMoveIntoADamagedChunkThrowsAndChangesNothing(final Format format, final VersioningType versioning)
      throws Exception {
    final boolean framed = ChunkedBodyConfig.setEnabledForTesting(true);
    final int chunkBytes = ChunkedBodyConfig.setTargetChunkBytesForTesting(512);
    try (CursorStore store = CursorStore.create(directory, format, versioning, CHILDREN)) {
      for (final long from : new long[] {ON_A, 2 * CursorStore.PAGE_SPAN + 1}) {
        store.evictEverything();
        try (NodeCursor other = store.reader(); NodeCursor cursor = store.reader()) {
          // The first record of the page only: what lies in later chunks stays compressed.
          assertTrue(other.moveTo(2 * CursorStore.PAGE_SPAN + 1));
          assertTrue(cursor.moveTo(from));
          final List<Object> before = store.recordAt(cursor);
          final KeyValueLeafPage own = store.pageOf(cursor, from);
          final KeyValueLeafPage damaged = store.pageOf(cursor, ON_B);
          final int held = damaged.getGuardCount();
          PendingChunks.damage(damaged);
          assertThrows(RuntimeException.class, () -> cursor.moveTo(ON_B));
          assertEquals(before, store.recordAt(cursor), "the cursor stands where it stood");
          assertEquals(held, damaged.getGuardCount(), "the damaged page is held as before");
          assertTrue(own.getGuardCount() > 0);
        }
      }
    } finally {
      ChunkedBodyConfig.setTargetChunkBytesForTesting(chunkBytes);
      ChunkedBodyConfig.setEnabledForTesting(framed);
    }
  }

  private static long sameKindAs(final NodeCursor cursor, final long key, final long from) {
    assertTrue(cursor.moveTo(key));
    final var kind = cursor.getKind();
    long candidate = from;
    while (!cursor.moveTo(candidate) || cursor.getKind() != kind) {
      candidate++;
    }
    return candidate;
  }

  /** Damage the directory entry of a record in the cached page and return the sound entry. */
  private static long damage(final KeyValueLeafPage page, final long nodeKey, final Damage damage) {
    final int slot = (int) (nodeKey % CursorStore.PAGE_SPAN);
    page.ensureAllChunks();
    final MemorySegment slottedPage = page.getSlottedPage();
    final long entry = PageLayout.getDirEntry(slottedPage, slot);
    final int heapOffset = PageLayout.dirEntryHeapOffset(entry);
    switch (damage) {
      case UNKNOWN_KIND ->
        PageLayout.setDirEntry(slottedPage, slot, heapOffset, PageLayout.dirEntryDataLength(entry), 0xFE);
      case RECORD_ENDS_EARLY -> PageLayout.setDirEntry(slottedPage, slot, heapOffset, 2, 0);
      case KIND_OF_ANOTHER_INDEX -> PageLayout.setDirEntry(slottedPage, slot, heapOffset,
          PageLayout.dirEntryDataLength(entry), NodeKind.PATH.getId());
      case NO_BYTES -> PageLayout.setDirEntry(slottedPage, slot, heapOffset, 0, 0);
    }
    return entry;
  }

  private static void setEntry(final KeyValueLeafPage page, final long nodeKey, final long entry) {
    page.getSlottedPage()
        .set(ValueLayout.JAVA_LONG_UNALIGNED, PageLayout.dirEntryOffset((int) (nodeKey % CursorStore.PAGE_SPAN)),
            entry);
  }

  /**
   * Cursors move over random keys while another thread empties the caches and retires the pages the
   * cursors are about to use: every step between finding a page and holding it is hit at some time.
   */
  @Verifies("JAPI-119")
  @ParameterizedTest
  @MethodSource("stores")
  void cursorsReadTheirRecordsWhilePagesAreRetired(final Format format, final VersioningType versioning)
      throws Exception {
    final long unguardedBefore = PageGuard.getUnguardedReleaseCount();
    try (CursorStore store = store(format, versioning)) {
      final long[] keys = store.keys();
      final List<List<Object>> model = new ArrayList<>(keys.length);
      try (NodeCursor reader = store.reader()) {
        for (final long key : keys) {
          assertTrue(reader.moveTo(key));
          model.add(store.recordAt(reader));
        }
      }
      final AtomicBoolean done = new AtomicBoolean();
      try (var threads = Executors.newFixedThreadPool(3)) {
        final Future<Long> evictor = threads.submit(() -> {
          final SplittableRandom random = new SplittableRandom(7);
          long retired = 0;
          try (NodeCursor revision = store.reader()) {
            while (!done.get()) {
              if (random.nextInt(8) == 0) {
                store.evictEverything();
              } else {
                store.pageOf(revision, keys[random.nextInt(keys.length)]).retire();
              }
              retired++;
            }
          }
          return retired;
        });
        final List<Future<?>> cursors = new ArrayList<>();
        for (int thread = 0; thread < 2; thread++) {
          final int seed = thread;
          cursors.add(threads.submit(() -> {
            final SplittableRandom random = new SplittableRandom(seed);
            try (NodeCursor cursor = store.reader()) {
              for (int move = 0; move < 6_000; move++) {
                final int target = random.nextInt(keys.length);
                assertTrue(cursor.moveTo(keys[target]), "every key of the model has a node");
                assertEquals(model.get(target), store.recordAt(cursor));
              }
            }
            return null;
          }));
        }
        try {
          for (final Future<?> cursor : cursors) {
            cursor.get();
          }
        } catch (final ExecutionException failure) {
          throw new AssertionError(failure.getCause());
        } finally {
          done.set(true);
        }
        assertTrue(evictor.get() > 0, "pages were retired while the cursors moved");
      }
      try (NodeCursor reader = store.reader()) {
        // The reader itself stands on the document root and holds the first page.
        for (long key = CursorStore.PAGE_SPAN; key < keys[keys.length - 1]; key += CursorStore.PAGE_SPAN) {
          assertEquals(0, store.pageOf(reader, key).getGuardCount(), "no guard is left on the page of " + key);
        }
      }
    }
    assertEquals(unguardedBefore, PageGuard.getUnguardedReleaseCount(), "nobody released a guard it did not hold");
  }

  /** A move within the held page needs no lookup, whatever the transaction read in between. */
  @Verifies("JAPI-119")
  @ParameterizedTest
  @MethodSource("stores")
  void aMoveWithinTheHeldPageKeepsIt(final Format format, final VersioningType versioning) throws Exception {
    try (CursorStore store = store(format, versioning)) {
      final List<Object> nextOnA = expected(store, ON_A + 1);
      try (NodeCursor cursor = store.reader()) {
        assertTrue(cursor.moveTo(ON_A));
        final KeyValueLeafPage page = store.pageOf(cursor, ON_A);
        store.evictEverything();
        CursorStore.transaction(cursor).getStorageEngineReader().getRecord(ON_B, IndexType.DOCUMENT, -1);
        assertTrue(cursor.moveTo(ON_A + 1));
        assertFalse(page.isClosed(), "the page is still held");
        assertEquals(1, page.getGuardCount());
        assertEquals(nextOnA, store.recordAt(cursor));
      }
    }
  }

  /** Going back to where the cursor stands costs nothing: what it has read already is still there. */
  @Verifies("JAPI-119")
  @ParameterizedTest
  @MethodSource("stores")
  void aMoveToTheRecordTheCursorStandsOnReadsNothingAgain(final Format format, final VersioningType versioning)
      throws Exception {
    try (CursorStore store = store(format, versioning)) {
      final List<Object> onA = expected(store, ON_A);
      try (NodeCursor cursor = store.reader()) {
        final InternalNodeReadOnlyTrx<?> transaction = (InternalNodeReadOnlyTrx<?>) cursor;
        final ImmutableNode root = transaction.getCurrentNode();
        assertTrue(cursor.moveTo(cursor.getNodeKey()));
        assertSame(root, transaction.getCurrentNode(), "the copy of the document root");

        assertTrue(cursor.moveTo(ON_A));
        final KeyValueLeafPage page = store.pageOf(cursor, ON_A);
        final ImmutableNode copy = transaction.getCurrentNode();
        store.evictEverything();
        assertTrue(cursor.moveTo(ON_A));
        assertSame(copy, transaction.getCurrentNode(), "the copy of the record");
        assertEquals(1, page.getGuardCount(), "the page is held once, as before");
        assertEquals(onA, store.recordAt(cursor));

        assertTrue(cursor.moveTo(ON_A + 1));
        assertNotSame(copy, transaction.getCurrentNode(), "another record is another node");
      }
    }
  }

  /**
   * A record whose value lies on overflow pages is read as a detached copy. The cursor holds no page
   * while it stands there; the reader of its transaction holds the page of the last record it read.
   */
  @Verifies("JAPI-119")
  @ParameterizedTest
  @MethodSource("stores")
  void aCursorOnADetachedRecordReadsItAndHoldsNoPageOfItsOwn(final Format format, final VersioningType versioning)
      throws Exception {
    final String text = "overflow ".repeat(1_000);
    try (CursorStore store = store(format, versioning)) {
      final long large;
      try (NodeCursor writer = store.writer()) {
        large = firstTextFrom(store, writer, ON_B);
        store.setText(writer, large, text);
        assertTrue(writer.moveTo(ON_A));
        assertTrue(writer.moveTo(large), "the writer finds its own change");
        assertEquals(text, store.recordAt(writer).getLast());
        CursorStore.commit(writer);
      }
      store.evictEverything();
      try (NodeCursor cursor = store.reader()) {
        assertTrue(cursor.moveTo(ON_A));
        final KeyValueLeafPage a = store.pageOf(cursor, ON_A);
        assertTrue(cursor.moveTo(large));
        assertEquals(text, store.recordAt(cursor).getLast());
        assertEquals(0, a.getGuardCount(), "the page the cursor left is given up");
        final KeyValueLeafPage left = store.pageOf(cursor, large);
        assertEquals(1, left.getGuardCount(), "held by the reader that made the copy, not by the cursor");
        assertTrue(cursor.moveTo(ON_A));
        assertEquals(1, a.getGuardCount());
        assertEquals(0, left.getGuardCount(), "nobody holds the page of the copy any more");
      }
    }
  }

  /** A field keeps its name on the page of its node when its value is too large for that page. */
  @Verifies("JAPI-119")
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void aFieldWithItsValueOnOverflowPagesIsReadAsAWhole(final VersioningType versioning) throws Exception {
    final String largeText = "overflow ".repeat(1_000);
    final BigInteger largeNumber = BigInteger.TEN.pow(5_000).add(BigInteger.TWO);
    try (CursorStore store = store(Format.JSON, versioning)) {
      final long object;
      final long numberKey;
      try (NodeCursor writer = store.writer()) {
        final JsonNodeTrx json = (JsonNodeTrx) writer;
        assertTrue(json.moveTo(1));
        object = json.insertObjectAsFirstChild().getNodeKey();
        json.insertObjectRecordAsFirstChild("largeNumber", new NumberValue(largeNumber));
        assertTrue(json.moveTo(object));
        numberKey = json.insertObjectRecordAsFirstChild("number", new NumberValue(17)).getNodeKey();
        assertTrue(json.moveTo(object));
        json.insertObjectRecordAsFirstChild("largeText", new StringValue(largeText));
        assertTrue(json.moveTo(object));
        json.insertObjectRecordAsFirstChild("text", new StringValue("short"));
        CursorStore.commit(writer);
        assertFields(json, object, largeText, largeNumber);
      }
      store.evictEverything();
      try (NodeCursor cursor = store.reader()) {
        // The short values are read in place, on the page the cursor itself holds.
        final var engine = (NodeStorageEngineReader) CursorStore.transaction(cursor).getStorageEngineReader();
        assertTrue(cursor.moveTo(object));
        assertTrue(cursor.moveToFirstChild());
        assertNull(engine.getCurrentPage(), "a short string is not copied");
        assertTrue(cursor.moveTo(numberKey));
        assertNull(engine.getCurrentPage(), "a short number is not copied");

        assertFields((JsonNodeReadOnlyTrx) cursor, object, largeText, largeNumber);
        final KeyValueLeafPage page = store.pageOf(cursor, cursor.getNodeKey());
        assertTrue(page.isFusedOverflowDescriptor((int) (cursor.getNodeKey() % CursorStore.PAGE_SPAN)),
            "only the value left the page");
        assertEquals(1, page.getGuardCount(), "held by the reader that made the copy, not by the cursor");
        // Last, for the first name of a reader can take it to the page of the names.
        assertEquals("largeNumber", ((JsonNodeReadOnlyTrx) cursor).getName().getLocalName());
        assertTrue(cursor.moveTo(ON_A));
        assertEquals(0, page.getGuardCount());
      }
    }
  }

  /** The four fields in document order; the cursor is left on the last one. */
  private static void assertFields(final JsonNodeReadOnlyTrx cursor, final long object, final String largeText,
      final BigInteger largeNumber) {
    assertTrue(cursor.moveTo(object));
    assertTrue(cursor.moveToFirstChild());
    assertEquals("short", cursor.getValue());
    assertTrue(cursor.moveToRightSibling());
    assertEquals(largeText, cursor.getValue());
    assertTrue(cursor.moveToRightSibling());
    assertEquals(17, cursor.getNumberValue().intValue());
    assertTrue(cursor.moveToRightSibling());
    assertEquals(new BigDecimal(largeNumber), new BigDecimal(cursor.getNumberValue().toString()));
    assertFalse(cursor.hasRightSibling());
  }

  /** A slot that is taken but holds no bytes holds no record. */
  @Verifies("JAPI-105")
  @Verifies("JAPI-119")
  @SlottedPages("an entry of length zero in the directory of the slots")
  @ParameterizedTest
  @MethodSource("stores")
  void aSlotWithoutBytesHoldsNoNode(final Format format, final VersioningType versioning) throws Exception {
    try (CursorStore store = store(format, versioning); NodeCursor cursor = store.reader()) {
      for (final long from : new long[] {ON_A, ON_B + 1}) {
        assertTrue(cursor.moveTo(from));
        final List<Object> before = store.recordAt(cursor);
        final KeyValueLeafPage own = store.pageOf(cursor, from);
        final KeyValueLeafPage page = store.pageOf(cursor, ON_B);
        final long entry = damage(page, ON_B, Damage.NO_BYTES);
        try {
          assertFalse(cursor.moveTo(ON_B));
          assertEquals(before, store.recordAt(cursor));
          assertEquals(1, own.getGuardCount(), "held once, by the cursor");
          assertEquals(page == own
              ? 1
              : 0, page.getGuardCount(), "nobody holds a page for a record it does not have");
        } finally {
          setEntry(page, ON_B, entry);
        }
        assertTrue(cursor.moveTo(ON_B));
      }
    }
  }

  /**
   * The record the cursor stands on can be damaged as well; the move still reports its own failure.
   */
  @Verifies("JAPI-119")
  @SlottedPages("the damage is in the directory of the slots")
  @ParameterizedTest
  @MethodSource("stores")
  void aMoveReportsItsOwnFailureWhenThereIsNoWayBackEither(final Format format, final VersioningType versioning)
      throws Exception {
    try (CursorStore store = store(format, versioning); NodeCursor cursor = store.reader()) {
      final long from = sameKindAs(cursor, ON_B, ON_A);
      assertTrue(cursor.moveTo(from));
      final KeyValueLeafPage own = store.pageOf(cursor, from);
      final KeyValueLeafPage damaged = store.pageOf(cursor, ON_B);
      final long ownEntry = damage(own, from, Damage.UNKNOWN_KIND);
      final long entry = damage(damaged, ON_B, Damage.RECORD_ENDS_EARLY);
      try {
        final RuntimeException failure = assertThrows(RuntimeException.class, () -> cursor.moveTo(ON_B));
        assertEquals(1, failure.getSuppressed().length, "the way back failed as well, and says so");
        assertEquals(1, own.getGuardCount());
        assertEquals(0, damaged.getGuardCount());
      } finally {
        setEntry(own, from, ownEntry);
        setEntry(damaged, ON_B, entry);
      }
      assertTrue(cursor.moveTo(ON_B), "the cursor still works");
      assertEquals(ON_B, cursor.getNodeKey());
    }
  }
}
