package io.sirix.diff;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.Database;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.diff.DiffFactory.DiffOptimized;
import io.sirix.diff.DiffFactory.DiffType;
import io.sirix.io.StorageType;
import io.sirix.service.xml.serialize.XmlSerializer;
import io.sirix.service.xml.shredder.XmlShredder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.function.Consumer;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The differences an XML diff reports must not depend on whether it takes the hash shortcut
 * ({@link DiffOptimized#HASHED}); see {@code JsonHashedDiffReorderTest} for the JSON side.
 *
 * <p>
 * Every own hash covers the record's left sibling key and no right sibling key (TXN-909). Before
 * that, the own hash of a text, comment or processing-instruction node covered no sibling key, and
 * moving such a node among the children of the same element changed no stored hash, wherever it
 * landed, including the first and the last position.
 */
final class XmlHashedDiffReorderTest {

  private static final String RESOURCE = "resource";

  @TempDir
  private Path directory;

  /** One reported difference; the unchanged verdicts SAME and SAMEHASH are not differences. */
  private record Difference(DiffType type, long newNodeKey, long oldNodeKey) {
  }

  private static final class Recorder implements DiffObserver {
    private final List<Difference> differences = new ArrayList<>();
    private int sameHashes;

    @Override
    public void diffListener(final DiffType diffType, final long newNodeKey, final long oldNodeKey,
        final DiffDepth depth) {
      if (diffType == DiffType.SAMEHASH) {
        sameHashes++;
      } else if (diffType != DiffType.SAME && diffType != DiffType.REPLACEDOLD) {
        differences.add(new Difference(diffType, newNodeKey, oldNodeKey));
      }
    }

    @Override
    public void diffDone() {
      // Nothing to release: the collected verdicts are read after the diff returns.
    }
  }

  // ------------------------------------------------------------------ the defect

  /**
   * Within parent {@code p}, move text {@code t} from between elements {@code a} and {@code b} to
   * between {@code b} and {@code c}, leaving the element order unchanged.
   */
  @Test
  void hashedDiffReportsATextNodeMovedAmongItsSiblings() {
    assertHashedDiffEqualsFullDiff("<root><keep>k</keep><p><a/>t<b/><c/></p><tail/></root>", writer -> {
      final long text = rightSiblingOf(writer, "a");
      assertTrue(moveToElement(writer, "b"));
      writer.moveSubtreeToRightSibling(text);
    });
  }

  /**
   * The text becomes the first child: its own hash, the parent's first-child key and the former first
   * child's left sibling key all change.
   */
  @Test
  void hashedDiffReportsATextNodeMovedToTheFirstPosition() {
    assertHashedDiffEqualsFullDiff("<root><p><a/>t<b/></p></root>", writer -> {
      final long text = rightSiblingOf(writer, "a");
      assertTrue(moveToElement(writer, "p"));
      writer.moveSubtreeToFirstChild(text);
    });
  }

  /** Comments and processing instructions hash like text. */
  @Test
  void hashedDiffReportsACommentAndAProcessingInstructionMovedAmongTheirSiblings() {
    assertHashedDiffEqualsFullDiff("<root><p><a/><!--c--><b/><c/></p></root>", writer -> {
      final long comment = rightSiblingOf(writer, "a");
      assertTrue(moveToElement(writer, "b"));
      writer.moveSubtreeToRightSibling(comment);
    });
    assertHashedDiffEqualsFullDiff("<root><p><a/><?target content?><b/><c/></p></root>", writer -> {
      final long instruction = rightSiblingOf(writer, "a");
      assertTrue(moveToElement(writer, "b"));
      writer.moveSubtreeToRightSibling(instruction);
    });
  }

  /**
   * The move sits inside a subtree that is otherwise unchanged while another part of the document
   * changes: the unrelated update is reported, the move is not.
   */
  @Test
  void hashedDiffReportsAMoveInsideAnOtherwiseUnchangedSubtree() {
    assertHashedDiffEqualsFullDiff("<root><keep>k</keep><p><a/>t<b/><c/></p><tail/></root>", writer -> {
      final long text = rightSiblingOf(writer, "a");
      assertTrue(moveToElement(writer, "b"));
      writer.moveSubtreeToRightSibling(text);
      assertTrue(moveToElement(writer, "keep"));
      assertTrue(writer.moveToFirstChild());
      writer.setValue("changed");
    });
  }

  // ------------------------------------------------------------------ neighbouring cases that hold
  // today

  /** A moved element is rehashed, and an element's own hash covers its left sibling key. */
  @Test
  void hashedDiffReportsAnElementMovedAmongItsSiblings() {
    assertHashedDiffEqualsFullDiff("<root><keep>k</keep><p><a/><b/><c/><d/></p><tail/></root>", writer -> {
      assertTrue(moveToElement(writer, "b"));
      final long moved = writer.getNodeKey();
      assertTrue(moveToElement(writer, "c"));
      writer.moveSubtreeToRightSibling(moved);
    });
    assertHashedDiffEqualsFullDiff("<root><p><a>1</a><b>2</b><c>3</c><d>4</d></p></root>", writer -> {
      assertTrue(moveToElement(writer, "b"));
      final long moved = writer.getNodeKey();
      assertTrue(moveToElement(writer, "c"));
      writer.moveSubtreeToRightSibling(moved);
    });
  }

  /** Every own hash covers the parent key, so a move to another parent at the same depth is seen. */
  @Test
  void hashedDiffReportsASameDepthMoveToAnotherParent() {
    assertHashedDiffEqualsFullDiff("<root><x><a/><b>2</b><c/></x><y><d/><e/><f/></y></root>", writer -> {
      assertTrue(moveToElement(writer, "b"));
      final long moved = writer.getNodeKey();
      assertTrue(moveToElement(writer, "d"));
      writer.moveSubtreeToRightSibling(moved);
    });
    assertHashedDiffEqualsFullDiff("<root><x><a/>t<c/></x><y><d/><e/><f/></y></root>", writer -> {
      final long text = rightSiblingOf(writer, "a");
      assertTrue(moveToElement(writer, "d"));
      writer.moveSubtreeToRightSibling(text);
    });
  }

  // ------------------------------------------------------------------ the left sibling key is enough

  /**
   * The children of {@code p}: element, text, element with a child, comment, element, PI, element.
   */
  private static final String MATRIX = "<root><keep>k</keep><p><a/>t<b>bb</b><!--c--><c/><?pi x?><d>dd</d></p>"
      + "<q><e/><f>ff</f><g/></q><tail/></root>";

  private static final int CHILDREN = 7;

  /**
   * Every edit that changes the order or the membership of an element's children, at the first, a
   * middle and the last position, for elements, texts, comments and processing instructions: moves
   * inside one parent and to another parent, inserts, appends, removals, renames and moves that merge
   * two texts. No own hash covers a right sibling key, so this is the evidence that the left sibling
   * key alone shows each of them (TXN-909).
   */
  static Stream<Arguments> editMatrix() {
    final List<Arguments> edits = new ArrayList<>();
    for (int from = 0; from < CHILDREN; from++) {
      for (int to = 0; to < CHILDREN; to++) {
        if (from != to) {
          final int source = from;
          final int target = to;
          edits.add(edit("move p[" + from + "] to position " + to, MATRIX,
              writer -> moveTo(writer, "p", source, "p", target)));
        }
      }
      for (int to = 0; to <= 3; to++) {
        final int source = from;
        final int target = to;
        edits.add(
            edit("move p[" + from + "] to q[" + to + "]", MATRIX, writer -> moveTo(writer, "p", source, "q", target)));
      }
      final int removed = from;
      edits.add(edit("remove p[" + from + "]", MATRIX, writer -> {
        child(writer, "p", removed);
        writer.remove();
      }));
    }
    edits.add(edit("insert an element first", MATRIX, writer -> {
      assertTrue(moveToElement(writer, "p"));
      writer.insertElementAsFirstChild(new QNm("new"));
    }));
    edits.add(edit("insert a text first", MATRIX, writer -> {
      assertTrue(moveToElement(writer, "p"));
      writer.insertTextAsFirstChild("new");
    }));
    edits.add(edit("insert a comment in the middle", MATRIX, writer -> {
      child(writer, "p", 4);
      writer.insertCommentAsRightSibling("new");
    }));
    edits.add(edit("insert a text in the middle", MATRIX, writer -> {
      child(writer, "p", 3);
      writer.insertTextAsRightSibling("new");
    }));
    edits.add(edit("append an element", MATRIX, writer -> {
      child(writer, "p", CHILDREN - 1);
      writer.insertElementAsRightSibling(new QNm("new"));
    }));
    edits.add(edit("append a text", MATRIX, writer -> {
      child(writer, "p", CHILDREN - 1);
      writer.insertTextAsRightSibling("new");
    }));
    edits.add(edit("append a processing instruction", MATRIX, writer -> {
      child(writer, "p", CHILDREN - 1);
      writer.insertPIAsRightSibling("new", "content");
    }));
    for (final String element : new String[] {"root", "p", "a", "b", "d"}) {
      edits.add(edit("rename " + element, MATRIX, writer -> {
        assertTrue(moveToElement(writer, element));
        writer.setName(new QNm("renamed"));
      }));
    }
    final String texts = "<root><p>x<a/>y<b/>z<c>w</c></p></root>";
    edits.add(
        edit("moving an element away merges its text neighbours", texts, writer -> moveTo(writer, "p", 1, "p", 3)));
    edits.add(edit("moving an element to another parent merges its text neighbours", texts, writer -> {
      final long moved = child(writer, "p", 3);
      assertTrue(moveToElement(writer, "c"));
      writer.moveSubtreeToFirstChild(moved);
    }));
    edits.add(edit("a text moved behind a text merges with it", texts, writer -> {
      final long moved = child(writer, "p", 0);
      child(writer, "p", 4);
      writer.moveSubtreeToRightSibling(moved);
    }));
    edits.add(edit("a text moved before a text merges with it", texts, writer -> {
      final long moved = child(writer, "p", 4);
      child(writer, "p", 1);
      writer.moveSubtreeToRightSibling(moved);
    }));
    edits.add(edit("a text moved to the front of a text child merges with it", texts, writer -> {
      final long moved = child(writer, "p", 2);
      assertTrue(moveToElement(writer, "c"));
      writer.moveSubtreeToFirstChild(moved);
    }));
    return edits.stream();
  }

  private static Arguments edit(final String name, final String document, final Consumer<XmlNodeTrx> edit) {
    return Arguments.of(name, document, edit);
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("editMatrix")
  void hashedDiffReportsEveryEditOfTheMatrix(final String name, final String document,
      final Consumer<XmlNodeTrx> edit) {
    assertHashedDiffEqualsFullDiff(document, edit);
  }

  static Stream<Arguments> renames() {
    return Stream.of(Arguments.of("an element with children", (Consumer<XmlNodeTrx>) writer -> {
      assertTrue(moveToElement(writer, "b"));
      writer.setName(new QNm("renamed"));
    }), Arguments.of("an attribute", (Consumer<XmlNodeTrx>) writer -> {
      assertTrue(moveToElement(writer, "p"));
      assertTrue(writer.moveToAttribute(0));
      writer.setName(new QNm("renamed"));
    }), Arguments.of("a processing instruction", (Consumer<XmlNodeTrx>) writer -> {
      child(writer, "p", 1);
      writer.setName(new QNm("renamed"));
    }));
  }

  /**
   * TXN-909 clause 4 for names: a rename changes the hash of the parent of the renamed record and of
   * each ancestor, for every kind that has a name, and leaves the other subtrees as they are.
   */
  @ParameterizedTest(name = "{0}")
  @MethodSource("renames")
  void aRenameChangesTheHashOfEveryAncestorAndOfNothingElse(final String name, final Consumer<XmlNodeTrx> rename) {
    try (final var database = database("renames", HashType.ROLLING);
        final var session = database.beginResourceSession(RESOURCE)) {
      twoRevisions(session, "<root><keep>k</keep><p att=\"v\"><b>bb</b><?pi x?></p><tail/></root>", rename);
      assertNotEquals(serialize(session, 1), serialize(session, 2), "the edit must change the document");
      try (final var writer = session.beginNodeTrx();
          final var before = session.beginNodeReadOnlyTrx(1);
          final var after = session.beginNodeReadOnlyTrx(2)) {
        assertTrue(moveToElement(writer, "p"));
        for (long key = writer.getNodeKey(); key >= 0; key = before.getParentKey()) {
          assertTrue(before.moveTo(key));
          assertTrue(after.moveTo(key));
          assertNotEquals(before.getHash(), after.getHash(),
              "hash of node " + key + " (" + before.getKind() + ") is the same although a name below it changed");
        }
        for (final String untouched : new String[] {"keep", "tail"}) {
          assertTrue(moveToElement(writer, untouched));
          assertTrue(before.moveTo(writer.getNodeKey()));
          assertTrue(after.moveTo(writer.getNodeKey()));
          assertEquals(before.getHash(), after.getHash(), "hash of <" + untouched + "> must not change");
        }
      }
      // The structural comparison reports nothing for an attribute; the hashed one must agree.
      for (final boolean attributes : new boolean[] {true, false}) {
        assertEquals(diff(session, DiffOptimized.NO, attributes).differences,
            diff(session, DiffOptimized.HASHED, attributes).differences,
            "the hashed diff must report the differences of the full comparison");
      }
    }
  }

  /** The hash of the parent and of every ancestor changes with the order of the parent's children. */
  @Test
  void aTextNodeMovedAmongItsSiblingsChangesTheHashOfItsAncestors() {
    try (final var database = database("hashes", HashType.ROLLING);
        final var session = database.beginResourceSession(RESOURCE)) {
      twoRevisions(session, "<root><keep>k</keep><p><a/>t<b/><c/></p><tail/></root>", writer -> {
        final long text = rightSiblingOf(writer, "a");
        assertTrue(moveToElement(writer, "b"));
        writer.moveSubtreeToRightSibling(text);
      });
      assertNotEquals(serialize(session, 1), serialize(session, 2), "the edit must change the document");
      try (final var writer = session.beginNodeTrx()) {
        assertTrue(moveToElement(writer, "p"));
        final long parent = writer.getNodeKey();
        try (final var before = session.beginNodeReadOnlyTrx(1); final var after = session.beginNodeReadOnlyTrx(2)) {
          for (long key = parent; key >= 0; key = before.getParentKey()) {
            assertTrue(before.moveTo(key));
            assertTrue(after.moveTo(key));
            assertNotEquals(before.getHash(), after.getHash(), "hash of node " + key + " (" + before.getKind()
                + ") is the same although the order of the element's children changed");
          }
        }
      }
    }
  }

  // ------------------------------------------------------------------ harness

  /**
   * Builds revision 1 from {@code document} and revision 2 with {@code edit}, on a ROLLING resource,
   * and requires the hashed full and structural diffs to report exactly the differences of the full
   * comparison.
   */
  private void assertHashedDiffEqualsFullDiff(final String document, final Consumer<XmlNodeTrx> edit) {
    try (final var database = database("db" + System.nanoTime(), HashType.ROLLING);
        final var session = database.beginResourceSession(RESOURCE)) {
      twoRevisions(session, document, edit);
      assertNotEquals(serialize(session, 1), serialize(session, 2), "the edit must change the document");
      for (final boolean attributes : new boolean[] {true, false}) {
        final Recorder full = diff(session, DiffOptimized.NO, attributes);
        final Recorder hashed = diff(session, DiffOptimized.HASHED, attributes);
        assertFalse(full.differences.isEmpty(), "the full comparison must report the edit");
        assertEquals(0, full.sameHashes, "the full comparison must not take the hash shortcut");
        assertEquals(full.differences, hashed.differences,
            "the hashed diff must report the differences of the full comparison (it skipped " + hashed.sameHashes
                + " subtree(s) as SAMEHASH) for " + serialize(session, 1) + " -> " + serialize(session, 2));
      }
    }
  }

  private static Recorder diff(final XmlResourceSession session, final DiffOptimized optimized,
      final boolean attributes) {
    final Recorder recorder = new Recorder();
    final var builder =
        new DiffFactory.Builder<XmlNodeReadOnlyTrx, XmlNodeTrx>(session, 2, 1, optimized, Set.of(recorder)).isGUI(
            false).skipSubtrees(true);
    if (attributes) {
      DiffFactory.invokeFullXmlDiff(builder);
    } else {
      DiffFactory.invokeStructuralXmlDiff(builder);
    }
    return recorder;
  }

  private static void twoRevisions(final XmlResourceSession session, final String document,
      final Consumer<XmlNodeTrx> edit) {
    try (final XmlNodeTrx writer = session.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(document), XmlNodeTrx.Commit.No);
      writer.commit();
      edit.accept(writer);
      writer.commit();
    }
  }

  /**
   * Positions the writer on the {@code index}-th child (0-based) of the first element named
   * {@code parent}.
   */
  private static long child(final XmlNodeTrx writer, final String parent, final int index) {
    assertTrue(moveToElement(writer, parent));
    assertTrue(writer.moveToFirstChild());
    for (int i = 0; i < index; i++) {
      assertTrue(writer.moveToRightSibling());
    }
    return writer.getNodeKey();
  }

  /**
   * Moves the {@code from}-th child (0-based) of the element {@code source} so that it becomes the
   * {@code to}-th child of the element {@code target}.
   */
  private static void moveTo(final XmlNodeTrx writer, final String source, final int from, final String target,
      final int to) {
    final long moved = child(writer, source, from);
    if (to == 0) {
      assertTrue(moveToElement(writer, target));
      writer.moveSubtreeToFirstChild(moved);
    } else {
      // The child that precedes the new position once the moved one has left its old place.
      child(writer, target, source.equals(target) && to - 1 >= from
          ? to
          : to - 1);
      writer.moveSubtreeToRightSibling(moved);
    }
  }

  /** The key of the node right of the first element named {@code name}. */
  private static long rightSiblingOf(final XmlNodeTrx writer, final String name) {
    assertTrue(moveToElement(writer, name));
    assertTrue(writer.moveToRightSibling());
    return writer.getNodeKey();
  }

  /** Depth-first search for the first element named {@code name}. */
  private static boolean moveToElement(final XmlNodeTrx writer, final String name) {
    writer.moveToDocumentRoot();
    return descend(writer, name);
  }

  private static boolean descend(final XmlNodeTrx writer, final String name) {
    if (!writer.moveToFirstChild()) {
      return false;
    }
    do {
      final QNm current = writer.getName();
      if (current != null && name.equals(current.getLocalName())) {
        return true;
      }
      final long key = writer.getNodeKey();
      if (descend(writer, name)) {
        return true;
      }
      assertTrue(writer.moveTo(key));
    } while (writer.moveToRightSibling());
    return false;
  }

  private static String serialize(final XmlResourceSession session, final int revision) {
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    XmlSerializer.newBuilder(session, out, revision).build().call();
    return out.toString(StandardCharsets.UTF_8);
  }

  private Database<XmlResourceSession> database(final String name, final HashType hashType) {
    final Path path = directory.resolve(name);
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    final var database = Databases.openXmlDatabase(path);
    database.createResource(
        ResourceConfiguration.newBuilder(RESOURCE).storageType(StorageType.FILE_CHANNEL).hashKind(hashType).build());
    return database;
  }
}
