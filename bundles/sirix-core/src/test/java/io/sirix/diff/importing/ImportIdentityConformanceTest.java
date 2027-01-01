package io.sirix.diff.importing;

import io.sirix.diff.importing.ImportFixture.Identity;
import io.sirix.diff.importing.ImportFixture.Place;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static java.util.Objects.requireNonNull;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

/** JAPI-309 by example, for XML and JSON. */
@Verifies("JAPI-309")
final class ImportIdentityConformanceTest {

  @TempDir
  private Path directory;

  private enum Format {
    XML, JSON
  }

  private Identity load(final Format format, final VersioningType versioning, final String stored,
      final String imported) {
    return format == Format.XML
        ? ImportFixture.xml(directory, versioning, stored, imported, UnaryOperator.identity(), UnaryOperator.identity())
        : ImportFixture.json(directory, versioning, stored, imported, UnaryOperator.identity(),
            UnaryOperator.identity());
  }

  private static String list(final Format format, final List<String> texts) {
    return format == Format.XML
        ? texts.stream().map(text -> "<p>" + text + "</p>").collect(Collectors.joining("", "<l>", "</l>"))
        : texts.stream().map(text -> '"' + text + '"').collect(Collectors.joining(",", "[", "]"));
  }

  /** Entries with their number and a text. */
  private static String numbered(final Format format, final List<String> texts) {
    final String items = IntStream.range(0, texts.size())
                                  .mapToObj(i -> format == Format.XML
                                      ? "<item><nr>" + (i + 1) + ".</nr><text>" + texts.get(i) + "</text></item>"
                                      : "{\"nr\":" + (i + 1) + ",\"text\":\"" + texts.get(i) + "\"}")
                                  .collect(Collectors.joining(format == Format.XML
                                      ? ""
                                      : ","));
    return format == Format.XML
        ? "<l>" + items + "</l>"
        : "[" + items + "]";
  }

  /** The report: one new entry in front of short ones. */
  @ParameterizedTest
  @EnumSource(Format.class)
  void anEntryInFrontLeavesTheOthersWhatTheyAre(final Format format) {
    final Identity identity = load(format, VersioningType.SLIDING_SNAPSHOT, list(format, List.of("alpha", "beta")),
        list(format, List.of("gamma", "alpha", "beta")));

    assertSame(identity, "alpha", "alpha");
    assertSame(identity, "beta", "beta");
    assertNew(identity, "gamma");
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void theNumberOfAnEntryIsNotItsIdentity(final VersioningType versioning) {
    for (final Format format : Format.values()) {
      // Short texts and long ones; "3." is a new number for one entry and the old one of another.
      final List<String> texts = List.of("x", "duty", "the duty of the court", "fee", "the fee for an act is low");
      final Identity identity = load(format, versioning, numbered(format, texts), numbered(format,
          List.of("a new entry", "x", "duty", "the duty of the court", "fee", "the fee for an act is low")));

      texts.forEach(text -> assertSame(identity, text, text));
      assertNew(identity, "a new entry");
    }
  }

  @ParameterizedTest
  @EnumSource(Format.class)
  void aChangedTextIsFoundBesideANewOne(final Format format) {
    final Identity identity = load(format, VersioningType.INCREMENTAL,
        list(format, List.of("the court shall hear a person", "the person may pay a fee", "end")), list(format,
            List.of("nothing like it was here", "the court may hear a person", "the person may pay a fee", "end")));

    assertSame(identity, "the court shall hear a person", "the court may hear a person");
    assertSame(identity, "the person may pay a fee", "the person may pay a fee");
    assertSame(identity, "end", "end");
    assertNew(identity, "nothing like it was here");
  }

  @ParameterizedTest
  @EnumSource(Format.class)
  void aReplacedTextKeepsItsPlaceBetweenItsNeighbours(final Format format) {
    final Identity identity = load(format, VersioningType.DIFFERENTIAL, list(format, List.of("one", "two", "three")),
        list(format, List.of("one", "other", "three")));

    assertSame(identity, "two", "other");
  }

  @ParameterizedTest
  @CsvSource({"XML, false", "XML, true", "JSON, false", "JSON, true"})
  void aMovedSubtreeKeepsAllItsNodes(final Format format, final boolean changed) {
    final String moved = section(format, "duties", "the duties of the court are these", "each person has a duty");
    final String arrived = changed
        ? section(format, "duties", "the duties of the court are those", "each person has a duty")
        : moved;
    final String first = section(format, "fees", "a fee is due for each act", "it may be low");
    final String last = section(format, "end", "this act ends here", "it may start again");
    final Identity identity =
        load(format, VersioningType.SLIDING_SNAPSHOT, chapters(format, List.of(moved, first), List.of(last)),
            chapters(format, List.of(first), List.of(last, arrived)));

    for (final String text : List.of("duties", "each person has a duty", "fees", "a fee is due for each act",
        "it may be low", "end", "this act ends here", "it may start again")) {
      assertSame(identity, text, text);
    }
    assertSame(identity, "the duties of the court are these", changed
        ? "the duties of the court are those"
        : "the duties of the court are these");
  }

  private static String section(final Format format, final String heading, final String first, final String second) {
    return format == Format.XML
        ? "<section><heading>" + heading + "</heading><p>" + first + "</p><p>" + second + "</p></section>"
        : "{\"heading\":\"" + heading + "\",\"p\":[\"" + first + "\",\"" + second + "\"]}";
  }

  private static String chapters(final Format format, final List<String> first, final List<String> second) {
    return format == Format.XML
        ? "<law><chapter>" + String.join("", first) + "</chapter><chapter>" + String.join("", second)
            + "</chapter></law>"
        : "[[" + String.join(",", first) + "],[" + String.join(",", second) + "]]";
  }

  /** JAPI-309/310: moving a separator element must retain both neighbouring texts. */
  @Test
  void movingAnElementBetweenTextsDoesNotJoinTheirHistories() {
    final Identity identity =
        load(Format.XML, VersioningType.SLIDING_SNAPSHOT, "<l><u>alpha<b>the court has a duty</b>beta</u><v/></l>",
            "<l><v><b>the court has a duty</b></v><u>alpha<z/>beta</u></l>");
    assertSame(identity, "alpha", "alpha");
    assertSame(identity, "beta", "beta");
    final Place before = requireNonNull(identity.before().get("the court has a duty"));
    final Place after = requireNonNull(identity.after().get("the court has a duty"));
    assertEquals(before.key(), after.key());
    assertEquals(before.parent(), after.parent());
    assertNotEquals(before.section(), after.section());
  }

  /** The attributes of an element belong to its content, however long they are beside its text. */
  @Test
  void elementsWithLongAttributesDoNotChangePlacesWithTheElementsInThem() {
    final String title = " title=\"what the court of appeals has to do for a person who asks\"";
    final String inner = "<part" + title + "><p" + title + "/>fee</part>";
    final Identity identity =
        load(Format.XML, VersioningType.FULL, "<law><part note=\"outer\">duty" + inner + "</part></law>",
            "<law><part note=\"outer\">duty" + inner.replace("fee", "charge") + "</part></law>");

    assertSame(identity, "duty", "duty");
    assertSame(identity, "fee", "charge");
  }

  @Test
  void theSameIdIsTheSameElementWhateverItHolds() {
    final Identity identity = ImportFixture.xmlWithId(directory,
        "<l><p id=\"a\">the duty of the court</p><p id=\"b\">the fee of a person</p></l>",
        "<l><p id=\"b\">something else now</p><p id=\"a\">the duty of the court</p></l>");

    assertSame(identity, "the duty of the court", "the duty of the court");
    assertSame(identity, "the fee of a person", "something else now");
  }

  @Test
  void anIdHoldsItsElementWhenTheContentsChangePlaces() {
    final Identity identity = ImportFixture.xmlWithId(directory,
        "<l><s id=\"a\"><p id=\"b\">the duty of the court</p></s><s id=\"c\"><p id=\"d\">the fee of a person</p></s></l>",
        "<l><s id=\"c\"><p id=\"b\">the fee of a person</p></s><s id=\"a\"><p id=\"d\">the duty of the court</p></s></l>");

    final Place duty = requireNonNull(identity.before().get("the duty of the court"));
    final Place fee = requireNonNull(identity.before().get("the fee of a person"));
    final Place newDuty = requireNonNull(identity.after().get("the duty of the court"));
    final Place newFee = requireNonNull(identity.after().get("the fee of a person"));
    assertEquals(duty.parent(), newFee.parent());
    assertEquals(fee.parent(), newDuty.parent());
    assertEquals(fee.section(), newFee.section());
    assertEquals(duty.section(), newDuty.section());
  }

  @Test
  void whatIsBelowAnIdBelongsToIt() {
    final Identity identity = ImportFixture.xmlWithId(directory,
        "<l><s id=\"a\"><q><p>the duty of the court</p></q></s><s>the fee of a person</s></l>",
        "<l><s id=\"b\"><q><p>the duty of the court</p></q></s><s>the fee of a person</s></l>");

    assertNew(identity, "the duty of the court");
    assertSame(identity, "the fee of a person", "the fee of a person");
  }

  /** The text has the history of the element it is in, and that is another one now. */
  @Test
  void anEqualTextUnderAnotherIdIsAnotherText() {
    final Identity identity =
        ImportFixture.xmlWithId(directory, "<l><p id=\"a\">the duty of the court</p><p>the fee of a person</p></l>",
            "<l><p id=\"b\">the duty of the court</p><p>the fee of a person</p></l>");

    assertNew(identity, "the duty of the court");
    assertSame(identity, "the fee of a person", "the fee of a person");
  }

  @Test
  void idsThatRepeatOrThatOnlyOneDocumentHasDecideNothing() {
    final Identity identity = ImportFixture.xmlWithId(directory,
        "<l><p>the duty of the court</p><p id=\"x\">the fee of a person</p><p id=\"x\">the end of the act</p></l>",
        "<l><p id=\"n\">the duty of the court</p><p id=\"x\">the end of the act</p><p id=\"x\">the fee of a person</p></l>");

    for (final String text : List.of("the duty of the court", "the fee of a person", "the end of the act")) {
      assertSame(identity, text, text);
    }
  }

  @ParameterizedTest
  @CsvSource({"false, false", "true, false", "false, true", "true, true"})
  void aNestedRepeatedIdDoesNotTakeItsAncestorsKey(final boolean intermediate, final boolean reverse) {
    final String paragraph = "<p id=\"x\">unique unchanged text</p>";
    final String contents = intermediate
        ? "<q>" + paragraph + "</q>"
        : paragraph;
    final String repeated = "<l><s id=\"x\">" + contents + "</s></l>";
    final String unique = "<l><s id=\"y\">" + contents + "</s></l>";
    final Identity identity = ImportFixture.xmlWithId(directory, reverse
        ? unique
        : repeated,
        reverse
            ? repeated
            : unique);

    final Place before = requireNonNull(identity.before().get("unique unchanged text"));
    final Place after = requireNonNull(identity.after().get("unique unchanged text"));
    assertEquals(before.key(), after.key());
    assertEquals(before.parent(), after.parent());
    assertNotEquals(before.section(), after.parent());
  }

  @Test
  void aUniqueNestedIdKeepsItsElementWhenItsTextAndAncestorIdChange() {
    final Identity identity =
        ImportFixture.xmlWithId(directory, "<l><s id=\"a\"><p id=\"x\">original words</p></s></l>",
            "<l><s id=\"b\"><p id=\"x\">entirely different content</p></s></l>");

    assertEquals(requireNonNull(identity.before().get("original words")).parent(),
        requireNonNull(identity.after().get("entirely different content")).parent());
  }

  @Test
  void nestedIdOwnershipSurvivesSnapshotGrowth() {
    final String paragraph = "<p id=\"x\">unique unchanged text</p>";
    final String siblings = "<q/>".repeat(80);
    final Identity identity = ImportFixture.xmlWithId(directory, "<l><s id=\"x\">" + paragraph + siblings + "</s></l>",
        "<l><s id=\"y\">" + paragraph + siblings + "</s></l>");

    final Place before = requireNonNull(identity.before().get("unique unchanged text"));
    final Place after = requireNonNull(identity.after().get("unique unchanged text"));
    assertEquals(before.key(), after.key());
    assertEquals(before.parent(), after.parent());
    assertNotEquals(before.section(), after.parent());
  }

  @ParameterizedTest
  @EnumSource(Format.class)
  void normalizedSimilarityKeepsTheBestOfFiveCandidates(final Format format) {
    final List<String> stored = new ArrayList<>();
    for (final String suffix : List.of("a", "b", "c", "d")) {
      stored.add("court person shall " + "extra ".repeat(20) + suffix);
    }
    stored.add("court person");
    final Identity identity = load(format, VersioningType.SLIDING_SNAPSHOT, list(format, stored),
        list(format, List.of("court person shall")));

    assertSame(identity, "court person", "court person shall");
  }

  @ParameterizedTest
  @EnumSource(Format.class)
  void repeatedWordsDoNotDisplaceTheMostSimilarCandidate(final Format format) {
    final Identity identity = load(format, VersioningType.SLIDING_SNAPSHOT,
        list(format, List.of("court person duty", "court court", "court court", "court court", "court court")),
        list(format, List.of("court person")));

    assertSame(identity, "court person duty", "court person");
  }

  @ParameterizedTest
  @EnumSource(Format.class)
  void aWordRepeatedInOneTextIsNotCommonAcrossManyNodes(final Format format) {
    final String stored = "court ".repeat(80) + "fee";
    final String imported = "court ".repeat(79) + "duty";
    final Identity identity = load(format, VersioningType.SLIDING_SNAPSHOT,
        list(format,
            List.of("court person duty", "court person duty", "court person duty", "court person duty", stored)),
        list(format, List.of(imported)));

    assertSame(identity, stored, imported);
  }

  @ParameterizedTest
  @EnumSource(Format.class)
  void nearlyEqualSimilaritiesKeepTheMoreSimilarNodesHistory(final Format format) {
    final String target = "court ".repeat(1_000) + "person ".repeat(999) + "person";
    final String lessSimilar = "court ".repeat(1_000) + "person ".repeat(998) + "person";
    final String moreSimilar = target + " duty";
    final Identity identity = load(format, VersioningType.SLIDING_SNAPSHOT,
        list(format, List.of(lessSimilar, moreSimilar)), list(format, List.of(target)));

    assertSame(identity, moreSimilar, target);
  }

  @Test
  void aRenamedChildDoesNotHideTheOnlyRemainingChildOfAName() {
    final Identity identity = load(Format.XML, VersioningType.SLIDING_SNAPSHOT,
        "<l><u><s><a>one</a>alpha beta gamma delta<a>two</a></s></u><v>unrelated legal title</v></l>",
        "<l><u/><v>unrelated legal title<s><a>new</a>alpha beta gamma delta<b>one</b></s></v></l>");

    assertEquals(requireNonNull(identity.before().get("two")).parent(),
        requireNonNull(identity.after().get("new")).parent());
    assertEquals(requireNonNull(identity.before().get("one")).parent(),
        requireNonNull(identity.after().get("one")).parent());
  }

  @ParameterizedTest
  @EnumSource(Format.class)
  void aUniqueSmallSubtreeKeepsItsKeyBeforePositionIsUsed(final Format format) {
    final Identity identity = load(format, VersioningType.SLIDING_SNAPSHOT, list(format, List.of("alpha", "beta")),
        format == Format.XML
            ? "<l><q><p>alpha</p></q><p>gamma</p><p>beta</p></l>"
            : "[[\"alpha\"],\"gamma\",\"beta\"]");

    assertEquals(requireNonNull(identity.before().get("alpha")).key(),
        requireNonNull(identity.after().get("alpha")).key());
    if (format == Format.XML) {
      assertEquals(requireNonNull(identity.before().get("alpha")).parent(),
          requireNonNull(identity.after().get("alpha")).parent());
    }
    assertSame(identity, "beta", "beta");
    assertNew(identity, "gamma");
  }

  @ParameterizedTest
  @EnumSource(Format.class)
  void aSingleChangedValueKeepsItsContextWhenAnEqualSmallValueExistsElsewhere(final Format format) {
    final Identity identity = load(format, VersioningType.SLIDING_SNAPSHOT, format == Format.XML
        ? "<l><s><p>alpha</p></s><q><p>beta</p></q></l>"
        : "[[\"alpha\"],[\"beta\"]]",
        format == Format.XML
            ? "<l><s><p>beta</p></s><q><p>beta</p></q></l>"
            : "[[\"beta\"],[\"beta\"]]");

    assertSame(identity, "alpha", "beta");
    assertSame(identity, "beta", "beta#2");
  }

  /** After an exchange each entry is still the one with its text. */
  @ParameterizedTest
  @EnumSource(Format.class)
  void exchangedEntriesKeepTheirHistory(final Format format) {
    final Identity identity = load(format, VersioningType.FULL, list(format, List.of("one", "two", "three", "four")),
        list(format, List.of("four", "two", "three", "one")));

    List.of("one", "two", "three", "four").forEach(text -> assertSame(identity, text, text));
  }

  @ParameterizedTest
  @EnumSource(Format.class)
  void aNewNameDoesNotMakeAnotherEntry(final Format format) {
    final boolean xml = format == Format.XML;
    final Identity identity = load(format, VersioningType.FULL, xml
        ? "<l><a>duty</a><b>the fee of a person</b><c>end</c><!--duty--></l>"
        : "{\"a\":\"duty\",\"b\":\"the fee of a person\",\"c\":\"end\"}",
        xml
            ? "<l><x>end</x><y>the fee of a person</y><z>duty</z><!--end--></l>"
            : "{\"x\":\"end\",\"y\":\"the fee of a person\",\"z\":\"duty\"}");

    for (final String text : List.of("duty", "the fee of a person", "end")) {
      assertSame(identity, text, text);
    }
  }

  /** A value of each kind, in an object and in an array: only the value is another one. */
  @Test
  void aChangedJsonValueKeepsItsNode() {
    final Identity identity = load(Format.JSON, VersioningType.SLIDING_SNAPSHOT,
        "{\"fee\":10,\"due\":true,\"note\":\"low\",\"list\":[11,true,\"less\"]}",
        "{\"fee\":12,\"due\":false,\"note\":\"high\",\"list\":[13,false,\"more\"]}");

    assertEquals(List.copyOf(identity.before().values()), List.copyOf(identity.after().values()));

    final Identity renamed =
        load(Format.JSON, VersioningType.SLIDING_SNAPSHOT, "{\"fee\":10,\"due\":true,\"note\":\"low\",\"none\":null}",
            "{\"charge\":10,\"open\":true,\"remark\":\"low\",\"nothing\":null}");
    assertEquals(renamed.before(), renamed.after());
  }

  /** Two fines exchange their amounts, and their texts: each value stays in its field. */
  @Test
  void aMemberOfAKeptObjectIsKnownByItsName() {
    final String first = "noise at night";
    final String second = "litter left behind";
    final Identity identity = load(Format.JSON, VersioningType.INCREMENTAL,
        "[{\"law\":\"public order in every street and square of our old town\",\"fine\":5,\"for\":\"" + first
            + "\"},{\"law\":\"how parks lawns gardens may be used after dark each summer\",\"fine\":7,\"for\":\""
            + second + "\"}]",
        "[{\"law\":\"public order in every street and square of our old town\",\"fine\":7,\"for\":\"" + second
            + "\"},{\"law\":\"how parks lawns gardens may be used after dark each summer\",\"fine\":5,\"for\":\""
            + first + "\"}]");

    assertSame(identity, "5", "7");
    assertSame(identity, "7", "5");
    assertSame(identity, first, second);
    assertSame(identity, second, first);
  }

  /** The rule goes on in the members that are objects, and leaves a member with a new name alone. */
  @Test
  void aNestedMemberIsKnownByItsName() {
    final String text = "the text of the first paragraph";
    final Identity identity = load(Format.JSON, VersioningType.FULL,
        "{\"a\":{\"x\":{\"y\":\"" + text + "\"}},\"list\":[\"what the list says\"]}",
        "{\"b\":{\"x\":{\"y\":\"" + text + "\"}},\"a\":{\"x\":{\"y\":\"none\"}},\"rows\":[\"what the list says\"]}");

    assertSame(identity, text, "none");
    assertNew(identity, text);
    assertSame(identity, "what the list says", "what the list says");
  }

  /** A member that is gone from one object does not come back in the next one. */
  @Test
  void aMemberThatIsGoneLeavesTheOtherObjectsAlone() {
    final Identity identity = load(Format.JSON, VersioningType.SLIDING_SNAPSHOT,
        "[{\"law\":\"public order in every street\",\"fine\":5},{\"law\":\"lawns and gardens after dark\",\"fine\":7}]",
        "[{\"law\":\"public order in every street\"},{\"law\":\"lawns and gardens after dark\",\"fine\":8}]");

    assertSame(identity, "7", "8");
  }

  /**
   * A name that is there twice stands for its first member, and a value of another type is another
   * one.
   */
  @Test
  void theFirstMemberOfANameAndTheTypeOfItsValueDecide() {
    final Identity twice =
        load(Format.JSON, VersioningType.DIFFERENTIAL, "{\"n\":1,\"n\":2}", "{\"n\":2,\"n\":3,\"n\":4}");
    assertSame(twice, "1", "2");

    final Identity type =
        load(Format.JSON, VersioningType.DIFFERENTIAL, "{\"n\":\"one\",\"m\":2}", "{\"n\":1,\"m\":2}");
    assertNew(type, "1");
    assertSame(type, "2", "2");
  }

  /** What stands before the root element belongs to the document, too. */
  @Test
  void commentsAndInstructionsBeforeTheRootElementAreImported() {
    final String root = "<l><p>duty</p></l>";
    for (final String imported : List.of(root, "<!--new-->" + root, "<?a x?><!--a-->" + root, "<!--a--><!--b-->" + root,
        "<!--a--><?a x?><!--c--><m><p>duty</p></m>")) {
      final Identity identity = load(Format.XML, VersioningType.FULL, "<!--a--><?a x?>" + root, imported);

      assertSame(identity, "duty", "duty");
    }
  }

  /** The question is the same one, so its answer is. */
  @ParameterizedTest
  @EnumSource(Format.class)
  void aRepeatedTextStaysBesideTheSameText(final Format format) {
    final Identity after = load(format, VersioningType.SLIDING_SNAPSHOT,
        list(format, List.of("is a fee due", "yes", "may a court act", "yes", "has a person a duty", "yes")),
        list(format, List.of("is this new", "yes", "is a fee due", "yes", "may a court act", "yes",
            "has a person a duty", "yes")));

    assertNew(after, "yes");
    assertSame(after, "yes", "yes#2");
    assertSame(after, "yes#2", "yes#3");
    assertSame(after, "yes#3", "yes#4");

    final Identity before = load(format, VersioningType.SLIDING_SNAPSHOT,
        list(format, List.of("yes", "is a fee due", "yes", "may a court act")),
        list(format, List.of("yes", "may a court act", "yes", "is this new")));

    assertSame(before, "yes#2", "yes");
  }

  /** What was put around the content is new, the outermost element or array is not. */
  @ParameterizedTest
  @EnumSource(Format.class)
  void theOutermostNodeStaysWhenTheDocumentBecomesAPartOfItself(final Format format) {
    final String text = "public order in every street";
    final boolean xml = format == Format.XML;
    final Identity identity = load(format, VersioningType.SLIDING_SNAPSHOT, xml
        ? "<l><p>" + text + "</p></l>"
        : "[\"" + text + "\"]",
        xml
            ? "<l><l><p>" + text + "</p></l></l>"
            : "[[\"" + text + "\"]]");

    final Place before = requireNonNull(identity.before().get(text));
    final Place after = requireNonNull(identity.after().get(text));
    assertEquals(before.key(), after.key());
    assertNotEquals(before.section(), after.section());
  }

  /** The only "p" on both sides, on the other side of a kept neighbour and beside a removed one. */
  @Test
  void theOnlyOpenChildOfANameIsTheSameOneAcrossAKeptNeighbour() {
    final Identity identity = load(Format.XML, VersioningType.SLIDING_SNAPSHOT,
        "<l><h>noon</h><p>fee</p><i>public order in every street</i></l>",
        "<l><i>public order in every street</i><p>court</p></l>");

    assertSame(identity, "fee", "court");
  }

  /** Six equal texts among entries that are all new stay in their part; another part lost its two. */
  @Test
  void equalTextsStayInTheirPartWithoutANeighbourToTellThemApart() {
    final String text = "the fee is due on the first day of each month and paid to the clerk of the court";
    final String repeated = "<p>" + text + "</p>";
    final StringBuilder stored = new StringBuilder();
    final StringBuilder imported = new StringBuilder();
    for (int i = 0; i < 6; i++) {
      stored.append("<p>old").append((char) ('a' + i)).append("</p>").append(repeated);
      imported.append("<p>new").append((char) ('a' + i)).append("</p>").append(repeated);
    }
    final String other = "<a>" + "<p>lawns and gardens after dark</p>";
    final Identity identity = load(Format.XML, VersioningType.SLIDING_SNAPSHOT,
        "<l>" + other + repeated + repeated + "</a><b>" + stored + "<p>oldz</p></b></l>",
        "<l>" + other + "</a><b>" + imported + "<p>newz</p></b></l>");

    assertSame(identity, text + "#3", text);
    for (int i = 2; i <= 6; i++) {
      assertSame(identity, text + '#' + (i + 2), text + '#' + i);
    }
  }

  /** The change is in the only part that is not as it was, whatever stands before that part. */
  @Test
  void theFirstOfTwoEqualTextsIsTheChangedOneInANestedPart() {
    final String text = "duty of a clerk";
    final String other = "no person may enter these grounds after dark without a permit";
    final Identity xml =
        load(Format.XML, VersioningType.SLIDING_SNAPSHOT, "<l><e/><s><p>" + text + "</p><p>" + text + "</p></s></l>",
            "<l><e/><s><p>" + other + "</p><p>" + text + "</p></s></l>");
    assertSame(xml, text, other);
    assertSame(xml, text + "#2", text);

    final Identity json = load(Format.JSON, VersioningType.SLIDING_SNAPSHOT, "[{},[\"" + text + "\",\"" + text + "\"]]",
        "[{},[\"" + other + "\",\"" + text + "\"]]");
    assertSame(json, text, other);
    assertSame(json, text + "#2", text);
  }

  /** Of equal sections the one that was in the same chapter is the same one. */
  @ParameterizedTest
  @CsvSource({"XML, false", "XML, true", "JSON, false", "JSON, true"})
  void eachOfSeveralEqualSectionsKeepsItsNodes(final Format format, final boolean chapterIsKnown) {
    final String repeated = section(format, "form", "the form is set out in a schedule", "sign here");
    final String first = section(format, "fees", "a fee is due for each act", "it may be low");
    final String last = section(format, "end", chapterIsKnown
        ? "this act ends here and it may start again when the court and all of the clerks have agreed to that"
        : "this act ends here", "or not");
    final Identity identity =
        load(format, VersioningType.INCREMENTAL, chapters(format, List.of(repeated, first), List.of(repeated, last)),
            chapters(format, List.of(first), List.of(last, repeated, repeated)));

    if (chapterIsKnown) {
      assertSame(identity, "sign here", "sign here#2");
      assertSame(identity, "sign here#2", "sign here");
    }
    assertEquals(Set.copyOf(identity.before().values()), Set.copyOf(identity.after().values()));
  }

  /** The children in a gap between kept neighbours, at the start and at the end, in order. */
  @ParameterizedTest
  @CsvSource(delimiter = ';',
      value = {"one,two,three,four; one,p,q,four; two=p three=q", "one,two,three; p,q,three; one=p two=q",
          "one,two,three; one,p,q; two=p three=q", "one,two,three,four; one,p,q,r,four; two=p three=q",
          "one,two,three,four,five; one,p,three,q,five; two=p four=q", "one,two,three,four; one,p,q,three,four; two=p",
          "one,two; two,p; one=p"})
  void withoutAWordInCommonThePlaceDecides(final String stored, final String imported, final String pairs) {
    for (final Format format : Format.values()) {
      final Identity identity = load(format, VersioningType.FULL, list(format, List.of(stored.split(","))),
          list(format, List.of(imported.split(","))));

      for (final String pair : pairs.split(" ")) {
        assertSame(identity, pair.split("=")[0], pair.split("=")[1]);
      }
      for (final String text : imported.split(",")) {
        if (!stored.contains(text) && !pairs.contains("=" + text)) {
          assertNew(identity, text);
        }
      }
    }
  }

  @ParameterizedTest
  @EnumSource(Format.class)
  void theMostSimilarNeighbourIsTheSameOneAfterAnExchange(final Format format) {
    final Identity identity = load(format, VersioningType.FULL,
        list(format, List.of("the court may hear a person", "the court may set a fee")),
        list(format, List.of("the court must set a low fee", "the court must hear a person")));

    assertSame(identity, "the court may hear a person", "the court must hear a person");
    assertSame(identity, "the court may set a fee", "the court must set a low fee");
  }

  private static final List<String> LONG_TEXTS = List.of("a fee is due for each act", "the court has a duty to hear",
      "no person may be late", "this part ends at noon", "a clerk keeps the books", "what is lost is lost");

  /** Two sections of three texts each become two others. The heavier part has the history. */
  @ParameterizedTest
  @CsvSource({"XML, 4", "XML, 2", "JSON, 4", "JSON, 2"})
  void aSectionIsWhereMostOfItsTextsAre(final Format format, final int border) {
    final Identity identity =
        load(format, VersioningType.FULL, chapters(format, texts(format, 0, 3), texts(format, 3, 6)),
            chapters(format, texts(format, 0, border), texts(format, border, 6)));

    for (int i = 0; i < 6; i++) {
      assertEquals(key(identity.before(), i), key(identity.after(), i));
    }
    assertEquals(section(identity.before(), 0), section(identity.after(), 0));
    assertEquals(section(identity.before(), 5), section(identity.after(), 5));
  }

  /** One of the two new sections has two texts of the old one, and the other has one. */
  @ParameterizedTest
  @CsvSource({"XML, 1", "XML, 2", "JSON, 1", "JSON, 2"})
  void theLargerPartOfADividedSectionIsTheSection(final Format format, final int border) {
    final Identity identity = load(format, VersioningType.FULL, format == Format.XML
        ? "<law><chapter>" + String.join("", texts(format, 0, 3)) + "</chapter></law>"
        : "[[" + String.join(",", texts(format, 0, 3)) + "]]",
        chapters(format, texts(format, 0, border), texts(format, border, 3)));

    final int larger = border == 1
        ? 2
        : 0;
    final int smaller = 2 - larger;
    assertEquals(section(identity.before(), larger), section(identity.after(), larger));
    assertNotEquals(section(identity.before(), smaller), section(identity.after(), smaller));
  }

  /** One text that moved into a section of other texts does not take its old section along. */
  @ParameterizedTest
  @EnumSource(Format.class)
  void aSmallPartDoesNotTakeItsSectionAlong(final Format format) {
    final List<String> arrived = new ArrayList<>(texts(format, 0, 1));
    for (final String text : List.of("words unlike all others", "nobody wrote them before", "so they are new")) {
      arrived.add(item(format, text));
    }
    final String end = item(format, "end");
    final Identity identity = load(format, VersioningType.FULL,
        chapters(format, List.of(part(format, texts(format, 0, 5)), end), texts(format, 5, 6)),
        chapters(format, List.of(end), List.of(texts(format, 5, 6).getFirst(), part(format, arrived))));

    assertEquals(key(identity.before(), 0), key(identity.after(), 0));
    assertNotEquals(section(identity.before(), 0), section(identity.after(), 0));
  }

  /** The attributes of an element are a part of it: the same long title is, another one is not. */
  @ParameterizedTest
  @CsvSource({"true", "false"})
  void aMovedSectionIsKnownByItsAttributes(final boolean sameTitle) {
    final String text = LONG_TEXTS.getFirst();
    final String title = "of the fees that a person has to pay to a court";
    final String other = "when nobody may enter this building at night";
    final Identity identity = load(Format.XML, VersioningType.FULL,
        "<l><c><q>" + LONG_TEXTS.get(1) + "</q><s t=\"" + title + "\"><p>" + text + "</p></s></c><c><q>"
            + LONG_TEXTS.get(2) + "</q></c></l>",
        "<l><c><q>" + LONG_TEXTS.get(1) + "</q></c><c><q>" + LONG_TEXTS.get(2) + "</q><s t=\"" + (sameTitle
            ? title
            : other) + "\"><p>" + text + "</p><p>zebra</p></s></c></l>");

    assertEquals(key(identity.before(), 0), key(identity.after(), 0));
    assertEquals(sameTitle, section(identity.before(), 0) == section(identity.after(), 0));
  }

  private static String item(final Format format, final String text) {
    return format == Format.XML
        ? "<p>" + text + "</p>"
        : '"' + text + '"';
  }

  private static List<String> texts(final Format format, final int from, final int to) {
    return LONG_TEXTS.subList(from, to).stream().map(text -> item(format, text)).toList();
  }

  private static String part(final Format format, final List<String> items) {
    return format == Format.XML
        ? "<part>" + String.join("", items) + "</part>"
        : "[" + String.join(",", items) + "]";
  }

  private static long key(final Map<String, Place> places, final int text) {
    return requireNonNull(places.get(LONG_TEXTS.get(text))).key();
  }

  /** The key of the section, of which a text of an XML document is a grandchild. */
  private static long section(final Map<String, Place> places, final int text) {
    return requireNonNull(places.get(LONG_TEXTS.get(text))).section();
  }

  private static void assertSame(final Identity identity, final String before, final String after) {
    assertEquals(identity.before().get(before), identity.after().get(after), before + " -> " + after);
  }

  private static void assertNew(final Identity identity, final String text) {
    final Place place = requireNonNull(identity.after().get(text));
    assertFalse(identity.before().values().stream().anyMatch(old -> old.key() == place.key()), text);
  }
}
