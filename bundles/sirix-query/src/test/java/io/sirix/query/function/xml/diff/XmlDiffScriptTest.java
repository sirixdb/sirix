/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.function.xml.diff;

import io.brackit.query.atomic.QNm;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.service.xml.content.XmlContent;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * QRY-901 case by case: the text of the script {@code xn:diff} answers, and the document it
 * produces when it runs against the first revision.
 *
 * <p>
 * Node keys follow document order at import, an element's namespaces and attributes directly behind
 * it: in {@code <r><a/>t<b/></r>} the root is 1, {@code a} 2, the text 3 and {@code b} 4.
 */
@Verifies("QRY-901")
final class XmlDiffScriptTest {

  private static final String RESOURCE = "resource";

  @TempDir
  Path directory;

  private XmlDiffReplay replay;

  @BeforeEach
  void open() {
    replay = new XmlDiffReplay(directory);
  }

  @AfterEach
  void close() {
    replay.close();
  }

  private void assertScript(final String document, final Consumer<XmlNodeTrx> edits, final String... operations) {
    assertScript(RESOURCE, document, edits, operations);
  }

  private void assertScript(final String resource, final String document, final Consumer<XmlNodeTrx> edits,
      final String... operations) {
    final XmlResourceSession session = replay.create(resource, document);
    try (final XmlNodeTrx writer = session.beginNodeTrx()) {
      edits.accept(writer);
      writer.commit();
    }
    final String script = replay.diff(resource, 1, 2);
    final String nl = System.lineSeparator();
    assertEquals("let $doc := xn:doc('replay','" + resource.replace("'", "''") + "', 1)" + nl + "return (" + nl + "  "
        + String.join("," + nl + "  ", operations) + nl + ")" + nl, script);
    assertEquals(3, replay.run(resource, script));
    assertEquals(XmlDiffReplay.nodes(session, 2), XmlDiffReplay.nodes(session, 3));
  }

  static Stream<Arguments> insertions() {
    final Consumer<XmlNodeTrx> appendThree = writer -> {
      writer.moveTo(3);
      writer.insertElementAsRightSibling(new QNm("x"));
      writer.insertTextAsRightSibling("t");
      writer.insertElementAsRightSibling(new QNm("y"));
    };
    return Stream.of(
        Arguments.of("last sibling", "<r><a/><b/></r>",
            at(3, writer -> writer.insertElementAsRightSibling(new QNm("x"))),
            "insert nodes <x/> after sdb:select-item($doc, 3)"),
        Arguments.of("last sibling with content", "<r><a/><b/></r>",
            at(3,
                writer -> writer.insertSubtreeAsRightSibling(XmlShredder.createStringReader("<x k='1'>t<y/></x>"),
                    XmlNodeTrx.Commit.No)),
            "insert nodes <x k=\"1\">t<y/></x> after sdb:select-item($doc, 3)"),
        Arguments.of("several last siblings", "<r><a/><b/></r>", appendThree,
            "insert nodes (<x/>, \"t\", <y/>) after sdb:select-item($doc, 3)"),
        Arguments.of("last sibling behind a text", "<r><a/>t</r>",
            at(3, writer -> writer.insertElementAsRightSibling(new QNm("x"))),
            "insert nodes <x/> after sdb:select-item($doc, 3)"),
        Arguments.of("text as last sibling", "<r><a/></r>", at(2, writer -> writer.insertTextAsRightSibling("t")),
            "insert nodes \"t\" after sdb:select-item($doc, 2)"),
        Arguments.of("middle", "<r><a/><b/></r>", at(2, writer -> writer.insertElementAsRightSibling(new QNm("x"))),
            "insert nodes <x/> before sdb:select-item($doc, 3)"),
        Arguments.of("first", "<r><a/><b/></r>", at(1, writer -> writer.insertElementAsFirstChild(new QNm("x"))),
            "insert nodes <x/> as first into sdb:select-item($doc, 1)"),
        Arguments.of("only child", "<r><a/><b/></r>", at(3, writer -> writer.insertElementAsFirstChild(new QNm("x"))),
            "insert nodes <x/> as first into sdb:select-item($doc, 3)"),
        Arguments.of("comment behind the root", "<r/>", at(1, writer -> writer.insertCommentAsRightSibling("c")),
            "insert nodes <!--c--> after sdb:select-item($doc, 1)"),
        Arguments.of("comment before the root", "<r/>", at(1, writer -> writer.insertCommentAsLeftSibling("c")),
            "insert nodes <!--c--> as first into sdb:select-item($doc, 0)"),
        Arguments.of("processing instruction", "<r/>", at(1, writer -> writer.insertPIAsFirstChild("go", "now \"1\"")),
            "insert nodes <?go now \"1\"?> as first into sdb:select-item($doc, 1)"));
  }

  private static Consumer<XmlNodeTrx> at(final long key, final Consumer<XmlNodeTrx> edit) {
    return writer -> {
      writer.moveTo(key);
      edit.accept(writer);
    };
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("insertions")
  void anInsertionIsPlacedByANodeOfTheOldRevision(final String place, final String document,
      final Consumer<XmlNodeTrx> edit, final String operation) {
    assertScript(document, edit, operation);
  }

  /**
   * The root element gives way to another one. It is replaced and never inserted beside the old one,
   * whatever happens to the nodes around it at the same time.
   */
  @Test
  void aNewRootElementReplacesTheOldOneWhateverChangesBesideIt() {
    final Consumer<XmlNodeTrx> newRoot = at(1, writer -> writer.replaceNode(XmlShredder.createStringReader("<s/>")));
    assertScript("before", "<r><a/></r>", writer -> {
      at(1, w -> w.insertCommentAsLeftSibling("c")).accept(writer);
      newRoot.accept(writer);
    }, "insert nodes <!--c--> as first into sdb:select-item($doc, 0)",
        "replace node sdb:select-item($doc, 1) with <s/>");
    assertScript("behind", "<r><a/></r>", writer -> {
      at(1, w -> w.insertCommentAsRightSibling("c")).accept(writer);
      newRoot.accept(writer);
    }, "insert nodes <!--c--> after sdb:select-item($doc, 1)", "replace node sdb:select-item($doc, 1) with <s/>");
  }

  /**
   * The nodes that stay on their side of the root element have no operation of their own, whatever
   * happens to the nodes next to them.
   */
  @ParameterizedTest(name = "{0}")
  @CsvSource(delimiter = '|',
      value = {"replace|", "insert before|insert nodes <!--n--> before sdb:select-item($doc, 2)",
          "insert behind|insert nodes <!--n--> before sdb:select-item($doc, 5)",
          "update before|replace value of node sdb:select-item($doc, 1) with \"n\"",
          "update behind|replace value of node sdb:select-item($doc, 5) with \"n\"",
          "delete before|delete nodes sdb:select-item($doc, 1)", "delete behind|delete nodes sdb:select-item($doc, 5)"})
  void theNodesThatStayBesideAReplacedRootElementAreNotWritten(final String edit, final String operation) {
    // The nodes in document order: 1 and 2 before the root element 3, 5 and 4 behind it.
    final XmlResourceSession session = replay.create(RESOURCE, "<!--a--><?p x?><r/>");
    try (final XmlNodeTrx writer = session.beginNodeTrx()) {
      at(3, w -> w.insertPIAsRightSibling("q", "y")).accept(writer);
      at(3, w -> w.insertCommentAsRightSibling("b")).accept(writer);
      writer.commit();
      at(3, w -> w.replaceNode(XmlShredder.createStringReader("<s/>"))).accept(writer);
      switch (edit) {
        case "insert before" -> at(1, w -> w.insertCommentAsRightSibling("n")).accept(writer);
        case "insert behind" -> at(5, w -> w.insertCommentAsLeftSibling("n")).accept(writer);
        case "update before" -> at(1, w -> w.setValue("n")).accept(writer);
        case "update behind" -> at(5, w -> w.setValue("n")).accept(writer);
        case "delete before" -> at(1, XmlNodeTrx::remove).accept(writer);
        case "delete behind" -> at(5, XmlNodeTrx::remove).accept(writer);
        default -> {
          // The root element is the only difference.
        }
      }
      writer.commit();
    }

    final String script = replay.diff(RESOURCE, 2, 3);

    final List<String> operations = script.lines().filter(line -> line.startsWith("  ")).map(String::strip).toList();
    final Set<String> expected = new HashSet<>(Set.of("replace node sdb:select-item($doc, 3) with <s/>"));
    if (operation != null) {
      expected.add(operation);
    }
    assertEquals(expected, operations.stream().map(line -> line.replaceAll(",$", "")).collect(Collectors.toSet()));
    assertEquals(expected.size(), operations.size(), script);
    final int result = replay.run(RESOURCE, script);
    assertEquals(XmlDiffReplay.nodes(session, 3), XmlDiffReplay.nodes(session, result), script);
  }

  /**
   * A document without a root element has none to replace: it is deleted, and inserted on the way
   * back.
   */
  @Test
  void aRootElementOnlyOneRevisionHasIsDeletedOrInserted() {
    final XmlResourceSession session = replay.create(RESOURCE, "<!--a--><r/>");
    try (final XmlNodeTrx writer = session.beginNodeTrx()) {
      at(2, XmlNodeTrx::remove).accept(writer);
      writer.commit();
    }
    final Map<String, int[]> scripts = Map.of("  delete nodes sdb:select-item($doc, 2)", new int[] {1, 2},
        "  insert nodes <r/> after sdb:select-item($doc, 1)", new int[] {2, 1});
    scripts.forEach((operation, revisions) -> {
      final String script = replay.diff(RESOURCE, revisions[0], revisions[1]);
      assertEquals(List.of(operation), script.lines().filter(line -> line.startsWith("  ")).toList());
      final int result = replay.run(RESOURCE, script);
      assertEquals(XmlDiffReplay.nodes(session, revisions[1]), XmlDiffReplay.nodes(session, result), script);
    });
  }

  /** A comment that is before the old root element and behind the new one changes its place. */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aNodeThatChangesTheSideOfTheRootElementIsWrittenAnew(final boolean sameRoot) {
    final XmlResourceSession session = replay.create(RESOURCE, "<r><a/></r>");
    try (final XmlNodeTrx writer = session.beginNodeTrx()) {
      writer.moveTo(1);
      final long moved = writer.insertCommentAsLeftSibling("moved").getNodeKey();
      writer.insertCommentAsLeftSibling("stays");
      writer.commit();
      if (sameRoot) {
        writer.moveTo(1);
        writer.moveSubtreeToRightSibling(moved);
        writer.moveTo(1);
        writer.setName(new QNm("s"));
      } else {
        writer.moveTo(1);
        writer.remove();
        writer.moveTo(moved);
        writer.insertSubtreeAsLeftSibling(XmlShredder.createStringReader("<s/>"), XmlNodeTrx.Commit.No);
      }
      writer.commit();
    }
    for (final int[] direction : new int[][] {{2, 3}, {3, 2}}) {
      final String script = replay.diff(RESOURCE, direction[0], direction[1]);
      final int result = replay.run(RESOURCE, script);
      assertEquals(XmlDiffReplay.nodes(session, direction[1]), XmlDiffReplay.nodes(session, result), script);
    }
  }

  @Test
  void anInsertionBeforeAReplacedNodeIsPlacedByTheNodeThatIsReplaced() {
    // b=3 gives way to z, which c=4 follows as before, and x comes in front of z.
    assertScript("<r><a/><b/><c/></r>", writer -> {
      writer.moveTo(3);
      writer.remove();
      writer.moveTo(2);
      writer.insertElementAsRightSibling(new QNm("z"));
      writer.insertElementAsLeftSibling(new QNm("x"));
    }, "insert nodes <x/> before sdb:select-item($doc, 3)", "replace node sdb:select-item($doc, 3) with <z/>");
  }

  /**
   * A node whose right neighbour moved to another parent has no counterpart there: a replacement
   * keeps the parent, so the new node is inserted and the old one deleted.
   */
  @Test
  void aNodeInFrontOfAMovedNeighbourIsNotReplacedAcrossParents() {
    assertScript("<r><a/><b/><c/></r>", writer -> {
      at(2, w -> w.moveSubtreeToFirstChild(4)).accept(writer);
      at(4, w -> w.insertElementAsLeftSibling(new QNm("x"))).accept(writer);
      at(3, XmlNodeTrx::remove).accept(writer);
    }, "insert nodes (<x/>, <c/>) as first into sdb:select-item($doc, 2)", "delete nodes sdb:select-item($doc, 3)",
        "delete nodes sdb:select-item($doc, 4)");
  }

  @Test
  void aMovedNodeIsInsertedAtItsNewPlaceAndDeletedAtItsOldOne() {
    assertScript("<r><a/><b/><c/></r>", writer -> {
      writer.moveTo(4);
      writer.moveSubtreeToRightSibling(2);
    }, "delete nodes sdb:select-item($doc, 2)", "insert nodes <a/> after sdb:select-item($doc, 4)");
  }

  @Test
  void textsThatMeetAfterADeletionAreJoinedOnce() {
    assertScript("<r>one<a/>two</r>", at(3, XmlNodeTrx::remove),
        "replace value of node sdb:select-item($doc, 2) with \"onetwo\"", "delete nodes sdb:select-item($doc, 3)",
        "delete nodes sdb:select-item($doc, 4)");
  }

  // ---------------------------------------------------------------- attributes and namespaces

  @Test
  void anAttributeThatWasRemovedAndSetAgainGetsItsNewValue() {
    assertScript("<r k='1'/>", writer -> {
      writer.moveTo(2);
      writer.remove();
      writer.moveTo(1);
      writer.insertAttribute(new QNm("k"), "2");
    }, "replace value of node sdb:select-item($doc, 2) with \"2\"");
  }

  @Test
  void anAttributeThatWasRemovedAndSetToTheSameValueIsNoDifference() {
    final XmlResourceSession session = replay.create(RESOURCE, "<r k='1'/>");
    try (final XmlNodeTrx writer = session.beginNodeTrx()) {
      writer.moveTo(2);
      writer.remove();
      writer.moveTo(1);
      writer.insertAttribute(new QNm("k"), "1");
      writer.commit();
    }
    assertNull(replay.diff(RESOURCE, 1, 2));
  }

  @Test
  void aNameThatPassedToAnotherAttributeStaysWithItsOldHolder() {
    // k=2 is renamed to m, l=3 takes the name k.
    assertScript("<r k='1' l='2'/>", writer -> {
      writer.moveTo(2);
      writer.setName(new QNm("m"));
      writer.moveTo(3);
      writer.setName(new QNm("k"));
    }, "replace value of node sdb:select-item($doc, 2) with \"2\"", "delete nodes sdb:select-item($doc, 3)",
        "insert node attribute m { \"1\" } into sdb:select-item($doc,1)");
  }

  @Test
  void attributesAreInsertedRenamedAndDeleted() {
    assertScript("<r a='1' b='2'/>", writer -> {
      writer.moveTo(2);
      writer.setName(new QNm("c"));
      writer.setValue("3");
      writer.moveTo(3);
      writer.remove();
      writer.moveTo(1);
      writer.insertAttribute(new QNm("d"), "4");
    }, "rename node sdb:select-item($doc, 2) as \"c\"", "replace value of node sdb:select-item($doc, 2) with \"3\"",
        "delete nodes sdb:select-item($doc, 3)", "insert node attribute d { \"4\" } into sdb:select-item($doc,1)");
  }

  @Test
  void anAttributeThatIsTheOnlyDifferenceIsInserted() {
    assertScript("<r><a k='1'/></r>", at(2, writer -> writer.insertAttribute(new QNm("l"), "2")),
        "insert node attribute l { \"2\" } into sdb:select-item($doc,2)");
  }

  @Test
  void anAttributeThatIsTheOnlyDifferenceIsDeleted() {
    assertScript("<r><a k='1' l='2'/></r>", at(4, XmlNodeTrx::remove), "delete nodes sdb:select-item($doc, 4)");
  }

  @Test
  void aNameInANamespaceIsWrittenWithItsUri() {
    // r=1 xmlns:p=2 a=3 k=4
    assertScript("<r xmlns:p='urn:p'><a k='1'/></r>", writer -> {
      writer.moveTo(3);
      writer.setName(new QNm("urn:p", "p", "b"));
      writer.moveTo(4);
      writer.setName(new QNm("urn:p", "p", "l"));
      writer.moveTo(3);
      writer.insertAttribute(new QNm("urn:p", "p", "m"), "2");
    }, "rename node sdb:select-item($doc, 3) as QName(\"urn:p\", \"p:b\")",
        "rename node sdb:select-item($doc, 4) as QName(\"urn:p\", \"p:l\")",
        "insert node attribute { QName(\"urn:p\", \"p:m\") } { \"2\" } into sdb:select-item($doc,3)");
  }

  @Test
  void anElementWhoseNamespacesChangedIsWrittenAnewWithEverythingInIt() {
    // r=1 a=2 k=3 b=4 c=5: every other change lies in a, except the one in c.
    assertScript("<r><a k='1'><b/></a><c/></r>", writer -> {
      writer.moveTo(2);
      writer.insertNamespace(new QNm("urn:n", "n", ""));
      writer.moveTo(3);
      writer.setValue("2");
      writer.moveTo(4);
      writer.insertNamespace(new QNm("urn:m", "m", ""));
      writer.moveTo(4);
      writer.insertAttribute(new QNm("l"), "3");
      writer.moveTo(4);
      writer.insertElementAsRightSibling(new QNm("x"));
      writer.moveTo(5);
      writer.setName(new QNm("d"));
    }, "replace node sdb:select-item($doc, 2) with "
        + "<a xmlns:n=\"urn:n\" k=\"2\"><b xmlns:m=\"urn:m\" l=\"3\"/><x/></a>",
        "rename node sdb:select-item($doc, 5) as \"d\"");
  }

  @Test
  void aDeletedNamespaceIsWrittenAsANewElement() {
    assertScript("<r><a xmlns:n='urn:n'><b/><c/></a></r>", writer -> {
      writer.moveTo(3);
      writer.remove();
      writer.moveTo(4);
      writer.remove();
    }, "replace node sdb:select-item($doc, 2) with <a><c/></a>");
  }

  @Test
  void aRenamedNamespaceIsWrittenAsANewElement() {
    assertScript("<r><a xmlns:n='urn:n'/><b/></r>", at(3, writer -> writer.setName(new QNm("urn:m", "m", ""))),
        "replace node sdb:select-item($doc, 2) with <a xmlns:m=\"urn:m\"/>");
  }

  @Test
  void aChangeFarBelowAnElementThatIsWrittenAnewHasNoOperationOfItsOwn() {
    // r=1 a=2 b=3 c=4 d=5
    assertScript("<r><a><b><c><d/></c></b></a></r>", writer -> {
      writer.moveTo(2);
      writer.insertNamespace(new QNm("urn:n", "n", ""));
      writer.moveTo(4);
      writer.insertElementAsFirstChild(new QNm("x"));
      writer.moveTo(5);
      writer.setName(new QNm("e"));
    }, "replace node sdb:select-item($doc, 2) with <a xmlns:n=\"urn:n\"><b><c><x/><e/></c></b></a>");
  }

  @Test
  void aResourceWithoutNodeHashesHasTheSameScript() {
    final XmlResourceSession session = replay.create(
        ResourceConfiguration.newBuilder(RESOURCE).hashType(HashType.NONE).build(), RESOURCE, "<r><a><b/></a></r>");
    try (final XmlNodeTrx writer = session.beginNodeTrx()) {
      writer.moveTo(3);
      writer.insertElementAsRightSibling(new QNm("x"));
      writer.commit();
    }
    final String script = replay.diff(RESOURCE, 1, 2);
    assertNotNull(script);
    assertTrue(script.contains("insert nodes <x/> after sdb:select-item($doc, 3)"), script);
    assertEquals(3, replay.run(RESOURCE, script));
    assertEquals(XmlDiffReplay.nodes(session, 2), XmlDiffReplay.nodes(session, 3));
  }

  // ---------------------------------------------------------------- values

  @ParameterizedTest
  @ValueSource(strings = {"say \"hi\"", "it's", "a & b", "&lt;", "{x} }}", " ", "a\nb", "C:\\", "\\\" 'q' &amp;", "é",
      "\uD83D\uDE00 {", "a\r\n\tb", "\r", "\r\\", "a\u0085", "\u2028b"})
  void everyValueIsWrittenSoThatTheScriptReadsItBack(final String value) {
    final XmlResourceSession session = replay.create(RESOURCE, "<r k='1'>t<a/><b/></r>");
    try (final XmlNodeTrx writer = session.beginNodeTrx()) {
      writer.moveTo(2);
      writer.setValue(value);
      writer.moveTo(3);
      writer.setValue(value);
      writer.moveTo(4);
      writer.insertTextAsFirstChild(value);
      writer.moveTo(5);
      writer.insertElementAsFirstChild(new QNm("x"));
      final long inserted = writer.getNodeKey();
      writer.insertAttribute(new QNm("k"), value);
      writer.moveTo(inserted);
      writer.insertTextAsFirstChild(value);
      writer.moveTo(inserted);
      writer.insertCommentAsRightSibling("'>\"{" + value + ".");
      writer.insertPIAsRightSibling("go", "'>\"{" + value + ".");
      writer.moveTo(inserted);
      writer.insertCommentAsFirstChild("'>\"{" + value + ".");
      writer.insertPIAsRightSibling("go", "'>\"{" + value + ".");
      writer.commit();
    }
    assertEquals(3, replay.run(RESOURCE, replay.diff(RESOURCE, 1, 2)));
    assertEquals(XmlDiffReplay.nodes(session, 2), XmlDiffReplay.nodes(session, 3));
  }

  @Test
  void bracesWhiteSpaceAndMarkupInAnInsertedElementAreWrittenAsText() {
    assertScript("<r/>", at(1, writer -> {
      writer.insertSubtreeAsFirstChild(
          XmlShredder.createStringReader("<x k='&gt;{\"'><!--{ > }--><?go {?>a{b}<y/></x>"), XmlNodeTrx.Commit.No);
      writer.moveToFirstChild();
      writer.insertElementAsLeftSibling(new QNm("z"));
      writer.insertTextAsFirstChild(" \n");
    }), "insert nodes <x k=\"&gt;{{&quot;\"><z>&#32;&#10;</z><!--{ > }--><?go {?>a{{b}}<y/></x> "
        + "as first into sdb:select-item($doc, 1)");
  }

  @Test
  void aCommentAndTheDataOfAProcessingInstructionGetTheirNewValue() {
    assertScript("<r><!--a--><!--b--><?go now?></r>", writer -> {
      writer.moveTo(2);
      writer.setValue("c");
      writer.moveTo(3);
      writer.setValue("it is 'quoted'");
      writer.moveTo(4);
      writer.setValue("later");
    }, "replace value of node sdb:select-item($doc, 2) with \"c\"",
        "replace node sdb:select-item($doc, 3) with <!--it is 'quoted'-->",
        "replace value of node sdb:select-item($doc, 4) with \"later\"");
  }

  @Test
  void aCommentWithTwoApostrophesIsReplacedAsANode() {
    assertScript("<r><!--a--></r>", at(2, writer -> writer.setValue("a '' b")),
        "replace node sdb:select-item($doc, 2) with <!--a '' b-->");
  }

  @Test
  void theNameOfTheResourceIsQuoted() {
    assertScript("o'neil", "<r/>", at(1, writer -> writer.setName(new QNm("s"))),
        "rename node sdb:select-item($doc, 1) as \"s\"");
  }

  static Stream<Arguments> prefixRenames() {
    return Stream.of(HashType.values())
                 .flatMap(hashes -> Stream.of(false, true)
                                          .flatMap(changed -> Stream.of(
                                              Arguments.of(hashes, changed, "element",
                                                  "<p:r xmlns:p='urn:x' xmlns:q='urn:x'/>",
                                                  "<q:r xmlns:p='urn:x' xmlns:q='urn:x'/>"),
                                              Arguments.of(hashes, changed, "attribute",
                                                  "<r xmlns:p='urn:x' xmlns:q='urn:x' p:a='v'/>",
                                                  "<r xmlns:p='urn:x' xmlns:q='urn:x' q:a='v'/>"),
                                              Arguments.of(hashes, changed, "namespace", "<r xmlns:p='urn:x'/>",
                                                  "<r xmlns:q='urn:x'/>"))));
  }

  @ParameterizedTest
  @MethodSource("prefixRenames")
  void prefixOnlyRenamesReplayTheLiteralDocument(final HashType hashes, final boolean changed, final String kind,
      final String before, final String after) {
    final XmlResourceSession session =
        replay.create(ResourceConfiguration.newBuilder(RESOURCE).hashType(hashes).build(), RESOURCE, before);
    try (final XmlNodeTrx writer = session.beginNodeTrx()) {
      writer.moveToFirstChild();
      switch (kind) {
        case "attribute" -> assertTrue(writer.moveToAttribute(0));
        case "namespace" -> assertTrue(writer.moveToNamespace(0));
        default -> {
        }
      }
      if (changed) {
        final QNm oldName = writer.getName();
        writer.setName(new QNm(oldName.getNamespaceURI(), "q", oldName.getLocalName()));
      }
      writer.commit();
    }
    assertEquals(XmlContent.of(before), XmlContent.of(session, 1));
    assertEquals(XmlContent.of(changed
        ? after
        : before), XmlContent.of(session, 2));
    for (final boolean reverse : new boolean[] {false, true}) {
      final int from = reverse
          ? 2
          : 1;
      final int to = reverse
          ? 1
          : 2;
      final String script = replay.diff(RESOURCE, from, to);
      if (changed) {
        assertNotNull(script);
        final int revision = replay.run(RESOURCE, script);
        assertEquals(XmlDiffReplay.nodes(session, to), XmlDiffReplay.nodes(session, revision));
      } else {
        assertNull(script);
      }
    }
  }

  @Test
  void equalRevisionsHaveNoScript() {
    replay.create(RESOURCE, "<r><a/></r>");
    assertNull(replay.diff(RESOURCE, 1, 1));
  }
}
