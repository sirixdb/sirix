package io.sirix.diff.algorithm.fmse;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.node.NodeKind;
import io.sirix.service.InsertPosition;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

/** Which stored node a new node is (JAPI-309): the rules at their limits, one by one. */
@Verifies("JAPI-309")
final class TreeMatcherTest {

  /** Two texts that are long enough to be the same wherever they are, and have no word in common. */
  private static final String FEE = "a fee is due for each act";

  private static final String COURT = "the court has to hear everybody";

  private static final String CLERK = "some clerks keep these books";

  @TempDir
  private Path directory;

  private int databases;

  /** Positions of the nodes of a document in document order, and what was matched with them. */
  private record Matching(List<String> stored, TreeSnapshot storedTree, List<String> imported,
      TreeSnapshot importedTree, int[] storedOfImported) {

    /** The stored text that the only new text with this content is, or nothing. */
    private @Nullable String text(final String text) {
      final int partner = storedOfImported[imported.indexOf(text)];
      return partner == TreeMatcher.UNMATCHED
          ? null
          : stored.get(partner);
    }

    /** Position of the stored node that the element some levels above a new text is. */
    private int above(final String text, final int levels) {
      return storedOfImported[ancestor(importedTree, imported.indexOf(text), levels)];
    }

    private int storedAbove(final String text, final int levels) {
      return ancestor(storedTree, stored.indexOf(text), levels);
    }

    private static int ancestor(final TreeSnapshot tree, final int position, final int levels) {
      int node = position;
      for (int i = 0; i < levels; i++) {
        node = tree.parent(node);
      }
      return node;
    }
  }

  private Matching match(final String stored, final String imported) {
    return match(stored, imported, null);
  }

  private Matching match(final String stored, final String imported, final @Nullable String id) {
    final Path path = directory.resolve("database" + databases++);
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (final var database = Databases.openXmlDatabase(path)) {
      for (final String document : List.of("stored", "imported")) {
        database.createResource(ResourceConfiguration.newBuilder(document).build());
        try (final XmlResourceSession session = database.beginResourceSession(document);
            final var writer = session.beginNodeTrx()) {
          new XmlShredder.Builder(writer, XmlShredder.createStringReader(document.equals("stored")
              ? stored
              : imported), InsertPosition.AS_FIRST_CHILD).commitAfterwards().build().call();
        }
      }
      try (final XmlResourceSession oldSession = database.beginResourceSession("stored");
          final XmlResourceSession newSession = database.beginResourceSession("imported");
          final XmlNodeReadOnlyTrx oldReader = oldSession.beginNodeReadOnlyTrx();
          final XmlNodeReadOnlyTrx newReader = newSession.beginNodeReadOnlyTrx()) {
        final QNm idName = id == null
            ? null
            : new QNm(id);
        final TreeSnapshot oldTree = TreeSnapshot.of(oldReader, new XmlNodeContent(oldReader, idName));
        final TreeSnapshot newTree = TreeSnapshot.of(newReader, new XmlNodeContent(newReader, idName));
        return new Matching(texts(oldReader, oldTree), oldTree, texts(newReader, newTree), newTree,
            TreeMatcher.match(oldTree, newTree));
      }
    }
  }

  private static List<String> texts(final XmlNodeReadOnlyTrx reader, final TreeSnapshot tree) {
    final List<String> texts = new ArrayList<>(tree.size());
    for (int node = 0; node < tree.size(); node++) {
      reader.moveTo(tree.key(node));
      texts.add(reader.getKind() == NodeKind.TEXT
          ? reader.getValue()
          : "");
    }
    return texts;
  }

  /** A text of eleven letters is just significant; one of ten is not, and its neighbours decide. */
  @ParameterizedTest
  @CsvSource({"abcde fghijk, true", "abcde fghij, false"})
  void aSubtreeOfWeightTwelveIsTheSameWhereverItIs(final String text, final boolean significant) {
    final Matching matching = match("<l>" + FEE + "<i/>" + text + "<i/>no<b>" + COURT + "</b></l>",
        "<l>" + FEE + "<i/>" + text + " more<i/>yes<b>" + COURT + "<i/>" + text + "</b></l>");

    assertEquals(significant
        ? text
        : null, matching.text(text));
    assertEquals(significant
        ? null
        : text, matching.text(text + " more"));
  }

  /**
   * The same for a subtree that repeats: two of ten letters in an element are significant, of nine
   * not.
   */
  @ParameterizedTest
  @CsvSource({"abcdefghij, true", "abcdefghi, false"})
  void aRepeatedSubtreeOfWeightTwelveIsTheSameWhereverItIs(final String text, final boolean significant) {
    final String repeated = "<p>" + text + "</p>";
    final Matching matching = match("<l><a>" + FEE + repeated + repeated + "</a><b>" + COURT + "</b></l>",
        "<l><a>" + FEE + "<p>zebra</p></a><b>" + COURT + repeated + repeated + "</b></l>");

    assertEquals(significant
        ? null
        : text, matching.text("zebra"));
    assertEquals(text, matching.text(text));
  }

  /** A changed text is found in another place if it is significant. */
  @ParameterizedTest
  @CsvSource({"abc def ghi jk, true", "abc def ghi j, false"})
  void aSimilarTextOfWeightTwelveIsFoundInAnotherPlace(final String text, final boolean significant) {
    final Matching matching = match("<l><a>" + FEE + "<i/>" + text + "</a><b>" + COURT + "</b></l>",
        "<l><a>" + FEE + "</a><b>" + COURT + "<i/>" + text + " 7</b></l>");

    assertEquals(significant
        ? text
        : null, matching.text(text + " 7"));
  }

  /**
   * The kept text weighs 20 and the element 1; what is new in it, 2 and the letters, may weigh as
   * much.
   */
  @ParameterizedTest
  @CsvSource({"19, true", "20, false"})
  void aParentIsTheSameIfHalfOfTheSmallerOneIsKept(final int letters, final boolean kept) {
    final String text = "abcdefghij klmnopqrs";
    final Matching matching = match("<l><a>" + FEE + "</a><b><s>" + text + "<i/>" + CLERK + CLERK + "</s></b></l>",
        "<l><a>" + FEE + "<s>" + text + "<q>" + "z".repeat(letters) + "</q></s></a><b/></l>");

    assertEquals(kept, matching.above(text, 1) == matching.storedAbove(text, 1));
  }

  /** Two elements with the same share of a divided one: the first one is it. */
  @Test
  void ofTwoEqualPartsTheFirstOneIsTheOldElement() {
    final Matching matching = match("<l><a><s><p>abcdefghijkl</p><p>mnopqrstuvwx</p></s></a><b>" + FEE + "</b></l>",
        "<l><b>" + FEE + "<s><p>abcdefghijkl</p></s><i/><s><p>mnopqrstuvwx</p></s></b></l>");

    assertEquals(matching.storedAbove("abcdefghijkl", 2), matching.above("abcdefghijkl", 2));
    assertEquals(TreeMatcher.UNMATCHED, matching.above("mnopqrstuvwx", 2));
  }

  /** Two elements with the same share in a joined one: the first one goes on. */
  @Test
  void ofTwoJoinedElementsWithEqualPartsTheFirstOneGoesOn() {
    final Matching matching = match("<l><a><s><p>abcdefghijkl</p></s><i/><s><p>mnopqrstuvwx</p></s></a></l>",
        "<l><b><s><p>abcdefghijkl</p><p>mnopqrstuvwx</p></s></b></l>");

    assertEquals(matching.storedAbove("abcdefghijkl", 2), matching.above("abcdefghijkl", 2));
  }

  /** Elements between a parent and its text are removed: the parent is found over seven of them. */
  @ParameterizedTest
  @CsvSource({"0, true", "7, true", "8, false"})
  void aParentIsFoundAboveRemovedElements(final int between, final boolean found) {
    final Matching matching =
        match("<l><b>" + COURT + "</b><a><s>" + "<w>".repeat(between) + FEE + "</w>".repeat(between) + "</s></a></l>",
            "<l><b>" + COURT + "<s>" + FEE + "</s></b></l>");

    assertEquals(FEE, matching.text(FEE));
    assertEquals(found, matching.above(FEE, 1) == matching.storedAbove(FEE, between + 1));
  }

  /**
   * Of nested elements of one name the one with the same attributes is it, if these say something.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void ofNestedElementsTheOneWithTheSameAttributesIsIt(final boolean innerIsLeft) {
    final String outer = " t=\"of the fees that a person has to pay\"";
    final String inner = " t=\"when nobody may enter this building\"";
    final Matching matching =
        match("<l><b>" + COURT + "</b><a><s" + outer + "><s" + inner + ">" + FEE + "</s></s></a></l>",
            "<l><b>" + COURT + "<s" + (innerIsLeft
                ? inner
                : outer) + ">" + FEE + "</s></b></l>");

    assertEquals(matching.storedAbove(FEE, innerIsLeft
        ? 1
        : 2), matching.above(FEE, 1));
  }

  /** A short attribute says little: the nearest element is it, although its attribute changed. */
  @Test
  void ofNestedElementsWithShortAttributesTheNearestOneIsIt() {
    final Matching matching = match("<l><b>" + COURT + "</b><a><s t=\"x\"><s t=\"y\">" + FEE + "</s></s></a></l>",
        "<l><b>" + COURT + "<s t=\"x\">" + FEE + "</s></b></l>");

    assertEquals(matching.storedAbove(FEE, 1), matching.above(FEE, 1));
  }

  /** Attributes say something from ten letters and the element itself, a weight of twelve, on. */
  @ParameterizedTest
  @CsvSource({"abcdefghijk, true", "abcdefghij, false"})
  void attributesOfWeightTwelveTellNestedElementsApart(final String outer, final boolean told) {
    final Matching matching =
        match("<l><b>" + COURT + "</b><a><s t=\"" + outer + "\"><s t=\"y\">" + FEE + "</s></s></a></l>",
            "<l><b>" + COURT + "<s t=\"" + outer + "\">" + FEE + "</s></b></l>");

    assertEquals(matching.storedAbove(FEE, told
        ? 2
        : 1), matching.above(FEE, 1));
  }

  /** None of the nested elements has the attributes of the new one: the nearest one is it. */
  @Test
  void ofNestedElementsWithOtherAttributesTheNearestOneIsIt() {
    final Matching matching =
        match("<l><b>" + COURT + "</b><a><s t=\"of these fees\"><s t=\"when to enter\">" + FEE + "</s></s></a></l>",
            "<l><b>" + COURT + "<s t=\"buildings at night\">" + FEE + "</s></b></l>");

    assertEquals(matching.storedAbove(FEE, 1), matching.above(FEE, 1));
  }

  /**
   * The kept text weighs 20, its element and the one around that 1 each; what is new weighs 2 and the
   * letters.
   */
  @ParameterizedTest
  @CsvSource({"20, true", "21, false"})
  void theElementsInAParentCountForIt(final int letters, final boolean kept) {
    final String text = "abcdefghij klmnopqrs";
    final Matching matching =
        match("<l><a>" + FEE + "</a><b><s><p>" + text + "</p><i/>" + CLERK + CLERK + "</s></b></l>",
            "<l><a>" + FEE + "<s><p>" + text + "</p><q>" + "z".repeat(letters) + "</q></s></a><b/></l>");

    assertEquals(kept, matching.above(text, 2) == matching.storedAbove(text, 2));
  }

  /** A text that changed by a word is in its element as a whole. */
  @Test
  void aMovedElementIsTheSameWhenAWordOfEachTextChanged() {
    final Matching matching = match("<l><a><s><p>" + FEE + "</p><p>" + COURT + "</p></s></a><b>" + CLERK + "</b></l>",
        "<l><a/><b>" + CLERK + "<s><p>" + FEE + " now</p><p>" + COURT + " now</p></s></b></l>");

    assertEquals(matching.storedAbove(FEE, 2), matching.above(FEE + " now", 2));
  }

  /** Half of the words in another place are more than a third of them in the same one. */
  @Test
  void aTextIsTheMoreSimilarOneAlsoInAnotherPlace() {
    final String text = "red green blue black white brown";
    final Matching matching = match("<l>" + FEE + "<i/>" + text + "<i/>zebra<b>" + COURT + "</b></l>",
        "<l>" + FEE + "<i/>red green one two three four<i/>horse<b>" + COURT + "<i/>" + text + " pink</b></l>");

    assertEquals(text, matching.text(text + " pink"));
    assertNotEquals(text, matching.text("red green one two three four"));
  }

  /** The section got a frame around its content, and is still the one with this content. */
  @Test
  void aNewElementAroundTheContentDoesNotHideTheParent() {
    final Matching matching = match("<l><a><s><p>" + FEE + "</p></s></a><b/></l>",
        "<l><a/><b><s><frame><p>" + FEE + "</p></frame></s></b></l>");

    assertEquals(matching.storedAbove(FEE, 2), matching.above(FEE, 3));
    assertEquals(TreeMatcher.UNMATCHED, matching.above(FEE, 2));
  }

  /**
   * The stored section went with a part that is too small, and its title alone is not the section.
   */
  @Test
  void attributesAloneDoNotFindAnElementInAnotherPlace() {
    final String gone = "z".repeat(90);
    final Matching matching =
        match("<l><a><s t=\"when to enter buildings\">" + FEE + "<i/>" + gone + "</s></a><b/></l>",
            "<l><a/><b><s t=\"when to enter buildings\">no</s><i/><s t=\"of other things\">" + FEE + "<i/>"
                + "y".repeat(90) + "</s></b></l>");

    assertEquals(TreeMatcher.UNMATCHED, matching.above("no", 1));
  }

  /**
   * The words are asked before the name: the entry kept two of five words, and is not the one with
   * another name.
   */
  @Test
  void aSimilarChildOfTheSameNameIsTakenBeforeAnEqualOneOfAnotherName() {
    final Matching matching = match("<l><a>al be ga de mu</a>" + FEE + "<b>al be xi yo zu</b></l>",
        "<l>" + FEE + "<b>al be ga de mu</b></l>");

    assertEquals(matching.storedAbove("al be xi yo zu", 1), matching.above("al be ga de mu", 1));
  }

  /** A child that got another name is no longer in the way of the only one that is left. */
  @Test
  void aRenamedChildIsNotCountedAmongThoseThatAreLeft() {
    final Matching matching = match("<l><a>one</a>" + FEE + "<a>two</a></l>", "<l><a>new</a>" + FEE + "<b>one</b></l>");

    assertEquals("one", matching.text("one"));
    assertEquals("two", matching.text("new"));
  }

  /** What a parent found last tells about its children is used. */
  @Test
  void theChildrenOfAParentThatWasFoundLastAreMatched() {
    final Matching matching = match("<l><a><s><p>no</p><q>1</q></s></a><b/><s>" + FEE + "</s></l>",
        "<l><s>" + FEE + "</s><b><s><p>no</p><q>2</q></s></b></l>");

    assertEquals("1", matching.text("2"));
  }

  @Test
  void theOutermostElementIsTheSameWhateverIsInIt() {
    final Matching matching =
        match("<l>" + FEE + "<l>" + COURT + CLERK + "</l></l>", "<l><i/>" + COURT + CLERK + "</l>");

    assertEquals(1, matching.storedOfImported()[1]);
  }

  /**
   * The place beside a neighbour that came from elsewhere says nothing; the neighbour on the other
   * side does.
   */
  @Test
  void onlyNeighboursThatStayedBoundAGap() {
    // FEE came from another element, so the gap is what stood before COURT, and its first one is taken.
    final Matching right = match("<l><a>" + FEE + "</a><b><p>one</p><i/><p>two</p>" + COURT + "</b></l>",
        "<l><a/><b>" + FEE + "<p>new</p>" + COURT + "</b></l>");
    assertEquals("one", right.text("new"));

    // Only what stands in the gap: CLERK, which is before it, stayed.
    final Matching later = match("<l><a>" + FEE + "</a><b>" + CLERK + "<p>one</p><p>two</p>" + COURT + "</b></l>",
        "<l><a/><b>" + CLERK + "<i/>" + FEE + "<p>new</p>" + COURT + "</b></l>");
    assertEquals("one", later.text("new"));

    // Beside FEE and at the end nothing is known of the place.
    final Matching none = match("<l><a>" + FEE + "</a><b><p>one</p><p>two</p>" + COURT + "</b></l>",
        "<l><a/><b>" + COURT + "<i/>" + FEE + "<p>new</p><p>more</p></b></l>");
    assertEquals(null, none.text("new"));
    assertEquals(null, none.text("more"));

    // From the left neighbour on, in order, up to the next one that stayed.
    final Matching left = match("<l><p>zero</p>" + FEE + "<p>one</p><p>two</p>" + COURT + "<p>three</p></l>",
        "<l>" + FEE + "<p>new</p><p>more</p><p>rest</p>" + COURT + "</l>");
    assertEquals("one", left.text("new"));
    assertEquals("two", left.text("more"));
    assertEquals(null, left.text("rest"));
  }

  /** A repeated text beside the first or the last child, on both sides of it. */
  @Test
  void aRepeatedTextStaysBesideItsNeighbourAlsoAtTheEnds() {
    final String yes = "<p>yes</p>";
    final Matching first =
        match("<l>" + yes + FEE + "<i/>" + yes + "<i/>" + yes + "</l>", "<l>" + yes + "<i/>" + yes + FEE + "</l>");
    final int besideFee = first.imported().indexOf(FEE) - 1;
    assertEquals(first.stored().indexOf(FEE) - 1, first.storedOfImported()[besideFee]);

    final Matching last =
        match("<l>" + yes + "<i/>" + yes + "<i/>" + FEE + yes + "</l>", "<l>" + FEE + yes + "<i/>" + yes + "</l>");
    final int afterFee = last.imported().indexOf(FEE) + 2;
    assertEquals(last.stored().indexOf(FEE) + 2, last.storedOfImported()[afterFee]);
  }

  /** Repeated texts stay in their parents, and what is left is taken in document order. */
  @Test
  void repeatedTextsStayInTheirParents() {
    final Matching matching =
        match("<l><a>" + FEE + "<p>no</p></a><b>" + COURT + "<p>no</p></b><c>" + CLERK + "<p>no</p></c></l>",
            "<l><c>" + CLERK + "<i/><p>no</p></c><b>" + COURT + "<i/><p>no</p></b><d><p>no</p></d></l>");

    for (final String neighbour : List.of(COURT, CLERK)) {
      assertEquals(matching.stored().indexOf(neighbour) + 2,
          matching.storedOfImported()[matching.imported().indexOf(neighbour) + 3], neighbour);
    }
    assertEquals(matching.stored().indexOf("no"), matching.storedOfImported()[matching.imported().lastIndexOf("no")]);
  }

  /** An element is the only one of its name only if it is on both sides. */
  @Test
  void theOnlyElementOfANameIsTheSame() {
    final Matching only = match("<l><a>one</a><b>two</b></l>", "<l><b>new</b><a>more</a></l>");
    assertEquals("one", only.text("more"));
    assertEquals("two", only.text("new"));

    // Two on one side: beside each other they are told apart by their place.
    final Matching two = match("<l>" + FEE + "<a>one</a>" + COURT + "</l>",
        "<l>" + FEE + "<i/>" + COURT + "<a>new</a><i/><a>more</a></l>");
    assertNotEquals("one", two.text("new"));
    assertNotEquals("one", two.text("more"));
  }

  /** JAPI-309 rule 3: a rename in a matched parent precedes a small copy elsewhere. */
  @Test
  void aRenamedChildStaysInItsParentBeforeSmallCopiesAreMatched() {
    final Matching matching = match("<l><u><a>x</a></u><v/></l>", "<l><u><b>x</b></u><v><a>x</a></v></l>");
    assertEquals(matching.storedAbove("x", 1), matching.above("x", 1));
  }

  /** An id that repeats identifies nothing, one that is there once on each side does. */
  @Test
  void onlyAnIdThatOccursOnceDecides() {
    final Matching matching =
        match("<l><p id=\"1\">alpha</p><p id=\"1\">beta</p><p id=\"1\">gamma</p><p id=\"2\">delta</p></l>",
            "<l><p id=\"2\">alpha</p><p id=\"1\">delta</p><p id=\"1\">gamma</p></l>", "id");

    assertEquals("delta", matching.text("alpha"));
    assertEquals("gamma", matching.text("gamma"));
    assertNotEquals("delta", matching.text("delta"));
  }
}
