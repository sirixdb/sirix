package io.sirix.property;

import io.sirix.access.trx.node.CursorStore;
import io.sirix.access.trx.node.CursorStore.Format;
import io.sirix.api.NodeCursor;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.node.SirixDeweyID;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import io.sirix.utils.SirixFiles;
import io.brackit.query.atomic.QNm;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.constraints.IntRange;
import net.jqwik.api.constraints.Size;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.SplittableRandom;
import java.util.stream.LongStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * JAPI-105 and JAPI-119 against a plain list: whatever a writer did, a cursor finds exactly the
 * nodes of its revision, with their values and neighbours, and a key without a node leaves it where
 * it was. The writer's own cursor is held to the same list before every commit, so it reads its own
 * changes, also across automatic flushes. Some texts are too long for a record page, and some stores
 * keep DeweyIDs.
 */
class CursorMoveModelPropertyTest {

  private static final int CHILDREN = 1_300;

  private static final int MOVES = 160;

  /**
   * One child of the container: its key, the key of its text and the text. In JSON both are one node.
   */
  private record Child(long key, long textKey, String text) {
  }

  /** What a writer does between two rounds of moves. */
  enum Step {
    CHANGE, INSERT, REMOVE, COMMIT, EVICT
  }

  @Verifies("JAPI-105")
  @Verifies("JAPI-119")
  @Property(tries = 4)
  void aCursorFindsExactlyTheNodesOfItsRevision(@ForAll @Size(min = 4, max = 24) final List<Step> steps,
      @ForAll final long seed, @ForAll final boolean deweyIds, @ForAll @IntRange(max = 9) final int flushEvery)
      throws Exception {
    for (final Format format : Format.values()) {
      for (final VersioningType versioning : VersioningType.values()) {
        final Path directory = Files.createTempDirectory("cursor-moves");
        try (CursorStore store = CursorStore.create(directory, format, versioning, CHILDREN, deweyIds)) {
          run(store, steps, new SplittableRandom(seed), deweyIds, flushEvery);
        } finally {
          SirixFiles.recursiveRemove(directory);
        }
      }
    }
  }

  private static void run(final CursorStore store, final List<Step> steps, final SplittableRandom random,
      final boolean deweyIds, final int flushEvery) throws Exception {
    final List<Child> children = initialChildren(store);
    // revisions.get(i) is what revision i + 1 holds.
    final List<List<Child>> revisions = new ArrayList<>();
    revisions.add(List.copyOf(children));
    long maxKey;
    try (NodeCursor writer = flushEvery == 0
        ? store.writer()
        : store.writerFlushingEvery(flushEvery)) {
      maxKey = CursorStore.transaction(writer).getMaxNodeKey();
      for (final Step step : steps) {
        // A handful of neighbours and strangers per step, so that a page is met changed and unchanged.
        for (int i = 0; i < 5; i++) {
          final int at = random.nextInt(children.size());
          switch (step) {
            case CHANGE -> change(store, writer, children, at, text("changed ", random));
            case INSERT -> insertAfter(store, writer, children, at, text("inserted ", random));
            case REMOVE -> remove(store, writer, children, at);
            default -> { // nothing to do for the others
            }
          }
        }
        maxKey = Math.max(maxKey, CursorStore.transaction(writer).getMaxNodeKey());
        if (step == Step.COMMIT) {
          CursorStore.commit(writer);
          revisions.add(List.copyOf(children));
        } else if (step == Step.EVICT) {
          store.evictEverything();
        }
        moveAround(store, writer, children, maxKey, random);
      }
      CursorStore.commit(writer);
      revisions.add(List.copyOf(children));
      moveAround(store, writer, children, maxKey, random);
    }
    assertEquals(revisions.size(), store.latestRevision());
    for (int revision = 1; revision <= revisions.size(); revision++) {
      try (NodeCursor reader = store.reader(revision)) {
        moveAround(store, reader, revisions.get(revision - 1), maxKey, random);
        if (deweyIds) {
          assertDeweyIdsAscend(reader, revisions.get(revision - 1));
        }
      }
    }
  }

  /** One text in four is too long to lie in a record page. */
  private static String text(final String prefix, final SplittableRandom random) {
    final String text = prefix + random.nextInt(1_000_000);
    return random.nextInt(4) == 0
        ? text + " long".repeat(300)
        : text;
  }

  /** The DeweyID a cursor reports is the one of the record it stands on: they ascend in document order. */
  private static void assertDeweyIdsAscend(final NodeCursor cursor, final List<Child> children) {
    SirixDeweyID previous = null;
    for (final Child child : children) {
      assertTrue(cursor.moveTo(child.key()));
      final SirixDeweyID own = CursorStore.transaction(cursor).getDeweyID();
      assertTrue(previous == null || previous.compareTo(own) < 0, "the DeweyID of " + child.key());
      previous = own;
    }
  }

  /** Random keys of the model, their neighbours, and keys no node has. */
  private static void moveAround(final CursorStore store, final NodeCursor cursor, final List<Child> children,
      final long maxKey, final SplittableRandom random) {
    final long[] known = children.stream()
                                 .flatMapToLong(child -> LongStream.of(child.key(), child.textKey()))
                                 .distinct()
                                 .sorted()
                                 .toArray();
    int at = random.nextInt(children.size());
    assertTrue(cursor.moveTo(children.get(at).key()));
    for (int move = 0; move < MOVES; move++) {
      switch (random.nextInt(4)) {
        case 0 -> {
          assertEquals(at + 1 < children.size(), cursor.moveToRightSibling());
          at = Math.min(at + 1, children.size() - 1);
        }
        case 1 -> {
          assertEquals(at > 0, cursor.moveToLeftSibling());
          at = Math.max(at - 1, 0);
        }
        case 2 -> {
          final long key = random.nextLong(maxKey + 3L * CursorStore.PAGE_SPAN);
          if (key > 1 && Arrays.binarySearch(known, key) < 0) {
            assertFalse(cursor.moveTo(key), "no node has the key " + key);
          }
        }
        default -> {
          at = random.nextInt(children.size());
          assertTrue(cursor.moveTo(children.get(at).key()));
        }
      }
      check(store, cursor, children, at);
    }
  }

  private static void check(final CursorStore store, final NodeCursor cursor, final List<Child> children,
      final int at) {
    final Child child = children.get(at);
    assertEquals(child.key(), cursor.getNodeKey());
    assertEquals(at == 0
        ? -1
        : children.get(at - 1).key(), cursor.getLeftSiblingKey());
    assertEquals(at == children.size() - 1
        ? -1
        : children.get(at + 1).key(), cursor.getRightSiblingKey());
    if (store.format() == Format.JSON) {
      final JsonNodeReadOnlyTrx json = (JsonNodeReadOnlyTrx) cursor;
      assertEquals(child.text(), json.isStringValue()
          ? json.getValue()
          : String.valueOf(json.getNumberValue()));
    } else {
      assertTrue(cursor.moveToFirstChild());
      assertEquals(child.textKey(), cursor.getNodeKey());
      assertEquals(child.text(), ((XmlNodeReadOnlyTrx) cursor).getValue());
      assertTrue(cursor.moveToParent());
      assertEquals(child.key(), cursor.getNodeKey());
    }
  }

  private static List<Child> initialChildren(final CursorStore store) throws Exception {
    final List<Child> children = new ArrayList<>(CHILDREN + 128);
    try (NodeCursor reader = store.reader()) {
      reader.moveToDocumentRoot();
      assertTrue(reader.moveToFirstChild());
      assertTrue(reader.moveToFirstChild());
      int child = 0;
      do {
        final String text = store.format() == Format.XML || child % 3 == 0
            ? CursorStore.textOf(child)
            : String.valueOf(child);
        children.add(new Child(reader.getNodeKey(), store.format() == Format.XML
            ? reader.getFirstChildKey()
            : reader.getNodeKey(), text));
        child++;
      } while (reader.moveToRightSibling());
    }
    assertEquals(CHILDREN, children.size());
    return children;
  }

  private static void change(final CursorStore store, final NodeCursor writer, final List<Child> children, final int at,
      final String text) {
    final Child child = children.get(at);
    if (store.format() == Format.JSON && !child.text().startsWith("text") && !child.text().contains(" ")) {
      return; // A number keeps its kind.
    }
    store.setText(writer, child.textKey(), text);
    children.set(at, new Child(child.key(), child.textKey(), text));
  }

  private static void insertAfter(final CursorStore store, final NodeCursor writer, final List<Child> children,
      final int at, final String text) {
    assertTrue(writer.moveTo(children.get(at).key()));
    final long key;
    final long textKey;
    if (store.format() == Format.JSON) {
      ((JsonNodeTrx) writer).insertStringValueAsRightSibling(text);
      key = writer.getNodeKey();
      textKey = key;
    } else {
      final XmlNodeTrx xml = (XmlNodeTrx) writer;
      xml.insertElementAsRightSibling(new QNm("e"));
      key = writer.getNodeKey();
      xml.insertTextAsFirstChild(text);
      textKey = writer.getNodeKey();
    }
    children.add(at + 1, new Child(key, textKey, text));
  }

  private static void remove(final CursorStore store, final NodeCursor writer, final List<Child> children,
      final int at) {
    assertTrue(writer.moveTo(children.remove(at).key()));
    store.remove(writer);
  }
}
