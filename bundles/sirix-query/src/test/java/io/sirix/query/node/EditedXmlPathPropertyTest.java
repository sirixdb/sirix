/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.query.node;

import io.brackit.query.atomic.QNm;
import io.brackit.query.compiler.CompileChain;
import io.brackit.query.node.parser.DocumentParser;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.axis.DescendantAxis;
import io.sirix.node.NodeKind;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.service.xml.serialize.XmlSerializer;
import io.sirix.spec.Verifies;
import io.sirix.utils.SirixFiles;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.ForAll;
import net.jqwik.api.Label;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.ShrinkingMode;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Random paths over each revision of a stored document that was edited: nodes inserted between
 * others, subtrees moved and removed. The order of such a document is not the order of its node
 * keys any more. The answers are those of the plain interpreter over the same document constructed
 * by the query.
 */
final class EditedXmlPathPropertyTest {

  private static final int QUERIES_PER_REVISION = Integer.getInteger("sirix.paths.queries", 40);
  private static final int REVISIONS = 4;
  private static final int EDITS = 12;
  private static final Pattern VALUE = Pattern.compile("\"(\\d+)\"|<!--(\\d+)-->|>(\\d+)<");

  @Provide
  Arbitrary<Long> seeds() {
    return Arbitraries.longs();
  }

  @Property(tries = 15, shrinking = ShrinkingMode.OFF)
  @Verifies("QRY-954")
  @Label("a path over an edited document gives each node once and in document order, in every revision")
  void aPathOverAnEditedDocument(@ForAll("seeds") final long seed) throws IOException {
    final List<String> differences = new ArrayList<>();
    for (final boolean deweyIds : new boolean[] {true, false}) {
      final Random random = new Random(seed);
      final Path directory = Files.createTempDirectory("sirix-xml-edited-");
      try (var store = BasicXmlDBStore.newBuilder().location(directory).storeDeweyIds(deweyIds).build();
          var context = SirixQueryContext.createWithNodeStore(store);
          var chain = SirixCompileChain.createWithNodeStore(store)) {
        store.create("x", "r", new DocumentParser("<e xmlns:p=\"u\" id=\"1000\" k=\"1002\"><e id=\"1004\">1006</e>"
            + "<f xmlns:q=\"v\" id=\"1008\" p:k=\"1012\" q:a=\"1014\"/><!--1010--></e>"));
        final List<String> revisions = new ArrayList<>();
        try (XmlResourceSession session = store.lookup("x").getDatabase().beginResourceSession("r")) {
          final Editor editor = new Editor(random);
          revisions.add(serialize(session, 1));
          for (int revision = 2; revision <= REVISIONS; revision++) {
            try (XmlNodeTrx writer = session.beginNodeTrx()) {
              for (int i = 0; i < EDITS; i++) {
                editor.edit(writer);
              }
              writer.commit();
            }
            revisions.add(serialize(session, revision));
          }
        }
        for (int revision = 1; revision <= REVISIONS; revision++) {
          final String document = revisions.get(revision - 1);
          final Map<Integer, Integer> places = places(document);
          for (int i = 0; i < QUERIES_PER_REVISION; i++) {
            final String query = i % 4 == 0
                ? unorderedStart(random)
                : StoredXmlPathPropertyTest.query(random);
            final String expected = constructed(context, query, document);
            final String actual = StoredXmlPathPropertyTest.text(chain, context,
                query.replace("DOC", "xn:doc('x','r'," + revision + ")"));
            if (!actual.equals(expected) || !query.contains("<<") && !isInOrder(actual, places)) {
              differences.add("\n" + query + "\n  Dewey IDs " + deweyIds + ", revision " + revision + " " + document
                  + "\n  constructed " + expected + "\n  stored      " + actual);
            }
          }
        }
        for (int i = 0; i < QUERIES_PER_REVISION; i++) {
          compareRevisions(random, revisions, context, chain, differences);
        }
      } finally {
        SirixFiles.recursiveRemove(directory);
      }
    }
    assertEquals(List.of(), differences, () -> "seed " + seed);
  }

  /** The nodes that a path starts with come in any order, and some of them twice. */
  private static String unorderedStart(final Random random) {
    final String start = switch (random.nextInt(4)) {
      case 0 -> "fn:reverse($r//e)";
      case 1 -> "($r//f, $r//e)";
      case 2 -> "($r//*, $r//e)";
      default -> "($r//node(), $r//@*)";
    };
    return "xquery version \"1.0\"; let $r := DOC let $d := " + start + " return for $x in "
        + StoredXmlPathPropertyTest.path(random, 1 + random.nextInt(3)) + " return " + StoredXmlPathPropertyTest.NUMBER;
  }

  /**
   * A path that starts in several revisions gives the nodes of each of them, the older revision
   * first.
   */
  private static void compareRevisions(final Random random, final List<String> revisions,
      final SirixQueryContext context, final CompileChain chain, final List<String> differences) {
    final String end = " return for $x in " + StoredXmlPathPropertyTest.path(random, 1 + random.nextInt(3)) + " return "
        + StoredXmlPathPropertyTest.NUMBER;
    final boolean isAll = random.nextBoolean();
    final int older = 1 + random.nextInt(REVISIONS - 1);
    final int newer = older + 1 + random.nextInt(REVISIONS - older);
    final String start = isAll
        ? "xn:doc('x','r')/*/all-times::*"
        : "(xn:doc('x','r'," + newer + ")/*, xn:doc('x','r'," + older + ")/*, xn:doc('x','r'," + newer + ")/*)";
    final List<String> expected = new ArrayList<>();
    for (int revision = 1; revision <= REVISIONS; revision++) {
      if (isAll || revision == older || revision == newer) {
        final String part =
            constructed(context, "xquery version \"1.0\"; let $d := DOC/*" + end, revisions.get(revision - 1));
        if (!part.isEmpty()) {
          expected.add(part);
        }
      }
    }
    final String query = "xquery version \"1.0\"; let $d := " + start + end;
    final String actual = StoredXmlPathPropertyTest.text(chain, context, query);
    if (!actual.equals(String.join(" ", expected))) {
      differences.add("\n" + query + "\n  " + revisions + "\n  constructed " + expected + "\n  stored      " + actual);
    }
  }

  private static String constructed(final SirixQueryContext context, final String query, final String document) {
    return StoredXmlPathPropertyTest.text(new CompileChain(), context,
        query.replace("DOC", "document {" + document + "}"));
  }

  /**
   * The place of each number in the text of a document; the identifier of an element stands behind
   * it.
   */
  private static Map<Integer, Integer> places(final String document) {
    final Map<Integer, Integer> places = new HashMap<>();
    places.put(0, 0);
    final Matcher values = VALUE.matcher(document);
    for (int from = 0; values.find(from); from = values.end() - 1) {
      final int number = Integer.parseInt(values.group(1) != null
          ? values.group(1)
          : values.group(2) != null
              ? values.group(2)
              : values.group(3));
      assertTrue(places.put(number, 2 * places.size()) == null, "twice: " + number);
    }
    return places;
  }

  private static boolean isInOrder(final String numbers, final Map<Integer, Integer> places) {
    int last = -1;
    for (final String number : numbers.isEmpty()
        ? new String[0]
        : numbers.split(" ")) {
      final int value = Integer.parseInt(number);
      // An odd number is that of an identifier.
      final int place = places.containsKey(value)
          ? places.get(value)
          : places.get(value - 1) + 1;
      if (place <= last) {
        return false;
      }
      last = place;
    }
    return true;
  }

  private static String serialize(final XmlResourceSession session, final int revision) {
    final var out = new ByteArrayOutputStream();
    XmlSerializer.newBuilder(session, out, revision).build().call();
    return out.toString(StandardCharsets.UTF_8);
  }

  /** Changes a document at random places. Every new node has a number that no other node has. */
  private static final class Editor {
    private final Random random;
    private int number = 1014;

    private Editor(final Random random) {
      this.random = random;
    }

    private String next() {
      return Integer.toString(number += 2);
    }

    private void edit(final XmlNodeTrx writer) {
      final long root = root(writer);
      final List<Long> keys = new ArrayList<>();
      for (final DescendantAxis axis = new DescendantAxis(writer); axis.hasNext();) {
        keys.add(axis.nextLong());
      }
      final long place = keys.isEmpty()
          ? root
          : keys.get(random.nextInt(keys.size()));
      writer.moveTo(place);
      switch (random.nextInt(10)) {
        case 0, 1, 2, 3 -> insert(writer);
        case 4 -> {
          final QNm name = new QNm(List.of("a", "k", "z").get(random.nextInt(3)));
          if (writer.getKind() == NodeKind.ELEMENT && !writer.moveToAttributeByName(name)) {
            writer.insertAttribute(name, next());
          }
        }
        case 5 -> {
          if (writer.getKind() == NodeKind.ELEMENT && writer.getAttributeCount() > 1) {
            writer.moveToAttribute(1);
            writer.remove();
          }
        }
        case 6 -> {
          if (keys.size() > 6) {
            remove(writer);
          }
        }
        default -> {
          if (!keys.isEmpty()) {
            move(writer, place, keys.get(random.nextInt(keys.size())));
          }
        }
      }
    }

    private static long root(final XmlNodeTrx writer) {
      writer.moveToDocumentRoot();
      writer.moveToFirstChild();
      return writer.getNodeKey();
    }

    private void insert(final XmlNodeTrx writer) {
      final boolean isRoot = writer.getNodeKey() == root(writer, writer.getNodeKey());
      final boolean isText = writer.getKind() == NodeKind.TEXT;
      final int where = isRoot
          ? 0
          : 1 + random.nextInt(2);
      if (random.nextInt(4) == 0 && !isText) {
        switch (where) {
          case 0 -> writer.insertCommentAsFirstChild(next());
          case 1 -> writer.insertCommentAsLeftSibling(next());
          default -> writer.insertCommentAsRightSibling(next());
        }
        return;
      }
      final QNm name = new QNm(random.nextInt(3) == 0
          ? "f"
          : "e");
      final boolean isInside = !isRoot && writer.getKind() == NodeKind.ELEMENT && random.nextBoolean();
      if (isRoot || isInside) {
        writer.insertElementAsFirstChild(name);
      } else if (where == 1) {
        writer.insertElementAsLeftSibling(name);
      } else {
        writer.insertElementAsRightSibling(name);
      }
      final long element = writer.getNodeKey();
      writer.insertAttribute(new QNm("id"), next());
      writer.moveTo(element);
      if (random.nextBoolean()) {
        writer.insertTextAsFirstChild(next());
      }
    }

    private static long root(final XmlNodeTrx writer, final long back) {
      final long root = root(writer);
      writer.moveTo(back);
      return root;
    }

    private static void remove(final XmlNodeTrx writer) {
      if (!isBetweenTexts(writer)) {
        writer.remove();
      }
    }

    private void move(final XmlNodeTrx writer, final long from, final long to) {
      writer.moveTo(from);
      if (isBetweenTexts(writer) || writer.getKind() == NodeKind.TEXT) {
        return;
      }
      writer.moveTo(to);
      for (long key = to; key != 0; key = writer.getParentKey()) {
        writer.moveTo(key);
        if (key == from) {
          return; // a node does not go into itself
        }
      }
      writer.moveTo(to);
      switch (random.nextInt(3)) {
        case 0 -> {
          if (writer.getKind() == NodeKind.ELEMENT) {
            writer.moveSubtreeToFirstChild(from);
          }
        }
        case 1 -> writer.moveSubtreeToLeftSibling(from);
        default -> writer.moveSubtreeToRightSibling(from);
      }
    }

    /** Two texts would be one node without what is between them. */
    private static boolean isBetweenTexts(final XmlNodeTrx writer) {
      final long key = writer.getNodeKey();
      final boolean before = writer.moveToLeftSibling() && writer.getKind() == NodeKind.TEXT;
      writer.moveTo(key);
      final boolean behind = writer.moveToRightSibling() && writer.getKind() == NodeKind.TEXT;
      writer.moveTo(key);
      return before && behind;
    }
  }
}
