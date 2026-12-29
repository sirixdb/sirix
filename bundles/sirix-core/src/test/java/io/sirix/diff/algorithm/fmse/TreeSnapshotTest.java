package io.sirix.diff.algorithm.fmse;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.node.NodeKind;
import io.sirix.service.InsertPosition;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import it.unimi.dsi.fastutil.ints.IntArrayList;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import it.unimi.dsi.fastutil.longs.LongOpenHashSet;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** What the import knows of a document (JAPI-309): its shape, equal subtrees, weights and ids. */
@Verifies("JAPI-309")
final class TreeSnapshotTest {

  @TempDir
  private Path directory;

  private int databases;

  private void read(final String document, final @Nullable String id, final boolean fromRootElement,
      final Consumer<TreeSnapshot> check) {
    final Path path = directory.resolve("database" + databases++);
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (final var database = Databases.openXmlDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("resource").build());
      try (final var session = database.beginResourceSession("resource"); final var writer = session.beginNodeTrx()) {
        new XmlShredder.Builder(writer, XmlShredder.createStringReader(document),
            InsertPosition.AS_FIRST_CHILD).commitAfterwards().build().call();
        writer.moveToDocumentRoot();
        if (fromRootElement) {
          writer.moveToFirstChild();
        }
        check.accept(TreeSnapshot.of(writer, new XmlNodeContent(writer, id == null
            ? null
            : new QNm(id))));
      }
    }
  }

  /** The second child of the root element has the hash of the first one, or not. */
  private void assertEqualChildren(final boolean equal, final String first, final String second) {
    read("<l>" + first + second + "</l>", null, false, tree -> {
      final int one = 2;
      final int other = tree.end(one);
      assertEquals(tree.size(), tree.end(other));
      assertEquals(equal, tree.subtree(one) == tree.subtree(other), first + " " + second);
    });
  }

  @Test
  void onlyEqualSubtreesHaveTheSameHash() {
    for (final String subtree : new String[] {"<a/>", "<a x=\"1\"/>", "<a>x<b/>y</a>", "<a><b>x</b><c>x</c></a>"}) {
      assertEqualChildren(true, subtree, subtree);
    }
    assertEqualChildren(true, "<a x=\"1\" y=\"2\"/>", "<a y=\"2\" x=\"1\"/>");

    assertEqualChildren(false, "<a/>", "<b/>");
    assertEqualChildren(false, "<a/>", "<a><b/></a>");
    assertEqualChildren(false, "<a>x</a>", "<a>y</a>");
    assertEqualChildren(false, "<a>x</a>", "<b>x</b>");
    assertEqualChildren(false, "<a x=\"1\"/>", "<a x=\"2\"/>");
    assertEqualChildren(false, "<a><b/><c/></a>", "<a><c/><b/></a>");
    assertEqualChildren(false, "<a><b/><b/></a>", "<a><b/></a>");
    assertEqualChildren(false, "<a><b/><b/></a>", "<a><b><b/></b></a>");
    assertEqualChildren(false, "<a><b>x</b><c>y</c></a>", "<a><b>y</b><c>x</c></a>");
  }

  /** Each child has the hash of its equal and of no other one. */
  private static void assertDistinctChildren(final TreeSnapshot tree, final int parent, final int count) {
    final LongOpenHashSet hashes = new LongOpenHashSet();
    final LongArrayList inOrder = new LongArrayList();
    for (int child = parent + 1; child < tree.end(parent); child = tree.end(child)) {
      hashes.add(tree.subtree(child));
      inOrder.add(tree.subtree(child));
    }
    assertEquals(count, hashes.size());
    assertEquals(2 * count, inOrder.size());
    assertEquals(inOrder.subList(0, count), inOrder.subList(count, 2 * count));
  }

  @Test
  void eachPartOfANameAndEachValueCounts() {
    final List<String> children = List.of("<a/>", "<b/>", "<m:a/>", "<n:a/>", "<o:a/>", "<?a x?>", "<?b x?>", "<?a y?>",
        "<!--x-->", "<!--y-->", "<a x=\"1\"/>", "<a y=\"1\"/>", "<a x=\"2\"/>", "<a m:x=\"1\"/>", "<a n:x=\"1\"/>",
        "<a o:x=\"1\"/>", "<a x=\"1\" y=\"2\"/>", "<a x=\"2\" y=\"1\"/>", "<a x=\"1\" y=\"1\"/>", "<a xmlns:p=\"u\"/>",
        "<a xmlns:q=\"u\"/>", "<a xmlns:p=\"v\"/>", "<a xmlns:p=\"u\" xmlns:q=\"u\"/>");
    final String all = String.join("", children);

    read("<l xmlns:m=\"u\" xmlns:n=\"u\" xmlns:o=\"v\">" + all + all + "</l>", null, false,
        tree -> assertDistinctChildren(tree, 1, children.size()));
  }

  /** Names are read once and kept: none may be taken for another one, however many there are. */
  @Test
  void manyNamesAreAsManyDifferentOnes() {
    final StringBuilder all = new StringBuilder();
    for (final String prefix : List.of("", "m:")) {
      for (char name = 'a'; name <= 'z'; name++) {
        all.append("<e ").append(prefix).append(name).append("=\"1\"/><").append(prefix).append(name).append("/>");
      }
    }

    read("<l xmlns:m=\"u\">" + all + all + "</l>", null, false, tree -> assertDistinctChildren(tree, 1, 4 * 26));
  }

  read("<l>" + all + all + "</l>", null, false, tree -> assertDistinctChildren(tree, 1, 3 * 26));
  }

  /**
   * "Aa" and "BB" have the same hash code, so an element and an attribute can have the same name key.
   */
  @Test
  void namesWithTheSameKeyAreOtherNames() {
    final LongArrayList hashes = new LongArrayList();
    read("<l xmlns:m=\"u\"><m:Aa/><c m:BB=\"1\"/></l>", null, false, tree -> hashes.add(tree.subtree(3)));
    read("<l xmlns:m=\"u\"><m:Aa/><c m:Aa=\"1\"/></l>", null, false, tree -> hashes.add(tree.subtree(3)));

    assertNotEquals(hashes.getLong(0), hashes.getLong(1));
  }

  /** An element has the words of its attributes, in addition to those of the nodes below it. */
  @Test
  void theWordsOfAnElementAreThoseOfAllItsAttributes() {
    read("<l one=\"of the fees\" two=\"of a court\"><!--no more--></l>", null, false, tree -> {
      final IntArrayList words = new IntArrayList();
      tree.content().words(tree.key(1), words);
      final IntArrayList expected = new IntArrayList();
      WordHashes.words("of the fees of a court", expected);
      words.sort(null);
      expected.sort(null);
      assertEquals(expected, words);
    });
  }

  @Test
  void theShapeIsTheOneOfTheDocument() {
    // document, l, a, text, b, c
    read("<l><a>duty</a><b><c/></b></l>", null, false, tree -> {
      assertEquals(6, tree.size());
      final int[] parents = {TreeSnapshot.NONE, 0, 1, 2, 1, 4};
      final int[] ends = {6, 6, 4, 4, 6, 6};
      // A node counts one, a letter one.
      final int[] weights = {10, 9, 6, 5, 2, 1};
      for (int node = 0; node < 6; node++) {
        assertEquals(parents[node], tree.parent(node), "parent of " + node);
        assertEquals(ends[node], tree.end(node), "end of " + node);
        assertEquals(weights[node], tree.weight(node), "weight of " + node);
      }
      assertEquals(NodeKind.TEXT.getId(), (byte) tree.kind(3));
      assertEquals(NodeKind.ELEMENT.getId(), (byte) tree.kind(4));
      assertEquals(tree.kind(2), tree.kind(4));
      assertNotEquals(tree.label(2), tree.label(4));
    });
  }

  @Test
  void aNodeHasTheNearestId() {
    // document, l, a, text, b, c
    final String document = "<l><a id=\"1\">duty</a><b><c id=\"2\"/></b></l>";
    read(document, "id", false, tree -> {
      assertTrue(tree.hasIds());
      final boolean[] own = {false, false, true, false, false, true};
      for (int node = 0; node < own.length; node++) {
        assertEquals(own[node], tree.hasOwnId(node), "own id of " + node);
      }
      assertEquals(tree.id(2), tree.id(3));
      assertNotEquals(tree.id(2), tree.id(5));
      assertEquals(0, tree.id(1));
      assertEquals(0, tree.id(4));
    });
    read("<l id=\"1\"><a>duty</a><b id=\"2\"/></l>", "id", true, tree -> {
      assertTrue(tree.hasOwnId(0));
      assertFalse(tree.hasOwnId(1));
      assertEquals(tree.id(0), tree.id(1));
      assertEquals(tree.id(0), tree.id(2));
      assertTrue(tree.hasOwnId(3));
    });
  }

  @Test
  void aDocumentWithoutTheIdHasNone() {
    for (final String id : new String[] {null, "key"}) {
      read("<l><a id=\"1\">duty</a></l>", id, false, tree -> {
        assertFalse(tree.hasIds());
        for (int node = 0; node < tree.size(); node++) {
          assertEquals(0, tree.id(node));
          assertFalse(tree.hasOwnId(node));
        }
      });
    }
  }
}
