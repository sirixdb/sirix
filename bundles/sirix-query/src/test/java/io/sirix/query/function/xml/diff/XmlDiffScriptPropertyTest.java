/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.function.xml.diff;

import io.brackit.query.atomic.QNm;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.axis.DescendantAxis;
import io.sirix.node.NodeKind;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.lifecycle.AfterContainer;
import net.jqwik.api.lifecycle.BeforeContainer;
import net.jqwik.api.statistics.Statistics;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * QRY-901 on random edits: the script {@code xn:diff} answers for two revisions, run against the
 * first, produces the nodes of the second. The oracle reads both revisions node by node and knows
 * nothing about how the script was written.
 *
 * <p>
 * Every edit names its records by a position in document order and takes the first record from
 * there on that fits; an edit that no record fits is left out. Any list of edits is therefore
 * legal, so a failing one shrinks to a short one.
 */
@Verifies("QRY-901")
@Verifies("QRY-902")
class XmlDiffScriptPropertyTest {

  private static final AtomicInteger RESOURCES = new AtomicInteger();

  private static final String URI = "urn:p";

  /** The bindings every root declares, so that a name keeps its meaning wherever an edit takes it. */
  private static final String BINDINGS = " xmlns:p='" + URI + "' xmlns:q='urn:q'";

  private static final List<QNm> NAMES =
      List.of(new QNm("a"), new QNm("b"), new QNm("insert"), new QNm(URI, "p", "a"), new QNm(URI, "p", "c"));

  private static final List<String> VALUES = List.of("one", "two words", " ", "a&b<c>d", "\"quoted\" and 'single'",
      "{curly} }{", "C:\\", "é", "line\nbreak", "  padded  ", "&amp;", "]]>", "\uD83D\uDE00", "a\r\n\tb");

  private static final List<String> SUBTREES = List.of("<s/>", "<s>text<t/>tail</s>",
      "<p:s xmlns:p='urn:p' p:k='v'><t k='{1}'/></p:s>", "<q:s xmlns:q='urn:q'><q:t q:k='v'/><t/></q:s>",
      "<s><!--c--><?pi data?></s>", "<s k='&quot;&amp;'>&lt;{x}&amp;</s>");

  private enum Op {
    INSERT, APPEND_SEVERAL, SUBTREE, ATTRIBUTE, NAMESPACE, REMOVE, REMOVE_ATTRIBUTE, MOVE, REPLACE, RENAME, SET_VALUE, RENAME_ATTRIBUTE, SET_ATTRIBUTE_VALUE
  }

  private enum Position {
    FIRST_CHILD, LAST_CHILD, LEFT_SIBLING, RIGHT_SIBLING
  }

  record Edit(Op op, int target, int anchor, Position position, int value, boolean commit) {
  }

  private static Path directory;
  private static XmlDiffReplay replay;

  @BeforeContainer
  static void open() throws Exception {
    directory = Files.createTempDirectory("sirix-xml-diff-property-");
    replay = new XmlDiffReplay(directory);
  }

  @AfterContainer
  static void close() throws Exception {
    replay.close();
    try (final var files = Files.walk(directory)) {
      for (final Path file : files.sorted(Comparator.reverseOrder()).toList()) {
        Files.delete(file);
      }
    }
  }

  @Property(tries = 250)
  void theScriptAppliedToTheFirstRevisionYieldsTheSecond(@ForAll("documents") final String document,
      @ForAll("edits") final List<Edit> edits, @ForAll final boolean hashes, @ForAll final boolean pathSummary) {
    final String resource = "r" + RESOURCES.incrementAndGet();
    final XmlResourceSession session = replay.create(ResourceConfiguration.newBuilder(resource)
                                                                          .hashType(hashes
                                                                              ? HashType.ROLLING
                                                                              : HashType.NONE)
                                                                          .buildPathSummary(pathSummary)
                                                                          .build(),
        resource, document);
    int applied = 0;
    try (final XmlNodeTrx writer = session.beginNodeTrx()) {
      for (final Edit edit : edits) {
        final boolean fits = apply(writer, edit);
        Statistics.label("edit").collect(edit.op(), fits);
        if (fits) {
          applied++;
          if (edit.commit()) {
            writer.commit();
          }
        }
      }
      writer.commit();
    }
    Statistics.label("applied edits").collect(applied);

    final int newest = session.getMostRecentRevisionNumber();
    assertReplay(session, resource, 1, newest);
    assertReplay(session, resource, newest - 1, newest);
    assertReplay(session, resource, newest, 1);
  }

  private static void assertReplay(final XmlResourceSession session, final String resource, final int from,
      final int to) {
    final List<String> expected = XmlDiffReplay.nodes(session, to);
    final int open = session.activeTrxCount();
    final String script = replay.diff(resource, from, to);
    assertEquals(open, session.activeTrxCount(), "read transactions left open by xn:diff");
    final int result = script == null
        ? from
        : runScript(resource, script);
    assertEquals(String.join("\n", expected), String.join("\n", XmlDiffReplay.nodes(session, result)), () -> "revision "
        + from + ":\n" + String.join("\n", XmlDiffReplay.nodes(session, from)) + "\nscript to " + to + ":\n" + script);
  }

  private static int runScript(final String resource, final String script) {
    try {
      return replay.run(resource, script);
    } catch (final RuntimeException failure) {
      throw new AssertionError("the script cannot be applied: " + failure.getMessage() + "\n" + script, failure);
    }
  }

  // ---------------------------------------------------------------- edits

  /** Moves to the first record at or behind {@code from}, in document order, that fits. */
  private static boolean select(final XmlNodeTrx writer, final int from, final BooleanSupplier fits) {
    final LongArrayList keys = new LongArrayList();
    writer.moveToDocumentRoot();
    for (final var axis = new DescendantAxis(writer); axis.hasNext();) {
      keys.add(axis.nextLong());
    }
    for (int i = 0; i < keys.size(); i++) {
      writer.moveTo(keys.getLong((from + i) % keys.size()));
      final long key = writer.getNodeKey();
      final boolean fit = fits.getAsBoolean();
      writer.moveTo(key);
      if (fit) {
        return true;
      }
    }
    return false;
  }

  private static boolean isRoot(final XmlNodeTrx writer) {
    return writer.getParentKind() == NodeKind.XML_DOCUMENT;
  }

  /** Whether a node inserted at the position would stand beside the root element. */
  private static boolean isTopLevel(final XmlNodeTrx writer, final Position position) {
    return isRoot(writer) && (position == Position.LEFT_SIBLING || position == Position.RIGHT_SIBLING);
  }

  private static boolean fits(final XmlNodeTrx writer, final Position position) {
    return switch (position) {
      case FIRST_CHILD, LAST_CHILD -> writer.isElement();
      case LEFT_SIBLING, RIGHT_SIBLING -> true;
    };
  }

  private static String value(final Edit edit) {
    return VALUES.get(edit.value() % VALUES.size());
  }

  private static QNm name(final Edit edit) {
    return NAMES.get(edit.value() % NAMES.size());
  }

  private static boolean apply(final XmlNodeTrx writer, final Edit edit) {
    return switch (edit.op()) {
      case INSERT -> insert(writer, edit);
      case APPEND_SEVERAL -> appendSeveral(writer, edit);
      case SUBTREE -> insertSubtree(writer, edit);
      case ATTRIBUTE -> {
        if (!select(writer, edit.anchor(), () -> writer.isElement() && !hasAttribute(writer, name(edit)))) {
          yield false;
        }
        writer.insertAttribute(name(edit), VALUES.get(edit.target() % VALUES.size()));
        yield true;
      }
      case NAMESPACE -> {
        final QNm namespace = new QNm("urn:n" + edit.value() % 2, "n" + edit.value() % 3, "");
        if (!select(writer, edit.anchor(), () -> writer.isElement() && !hasNamespace(writer, namespace))) {
          yield false;
        }
        writer.insertNamespace(namespace);
        yield true;
      }
      case REMOVE -> {
        if (!select(writer, edit.target(), () -> !(isRoot(writer) && writer.isElement()))) {
          yield false;
        }
        writer.remove();
        yield true;
      }
      case REMOVE_ATTRIBUTE -> {
        if (!selectAttribute(writer, edit)) {
          yield false;
        }
        writer.remove();
        yield true;
      }
      case MOVE -> move(writer, edit);
      case REPLACE -> replace(writer, edit);
      case RENAME -> {
        if (!select(writer, edit.target(), () -> writer.isElement())) {
          yield false;
        }
        writer.setName(name(edit));
        yield true;
      }
      case SET_VALUE -> {
        if (!select(writer, edit.target(), () -> !writer.isElement())) {
          yield false;
        }
        // Never empty: an element that a query inserts loses its empty comments.
        writer.setValue("v" + value(edit).strip());
        yield true;
      }
      case RENAME_ATTRIBUTE -> {
        if (!selectAttribute(writer, edit)) {
          yield false;
        }
        final long attribute = writer.getNodeKey();
        writer.moveToParent();
        if (hasAttribute(writer, name(edit))) {
          yield false;
        }
        writer.moveTo(attribute);
        writer.setName(name(edit));
        yield true;
      }
      case SET_ATTRIBUTE_VALUE -> {
        if (!selectAttribute(writer, edit)) {
          yield false;
        }
        writer.setValue(value(edit));
        yield true;
      }
    };
  }

  private static boolean hasAttribute(final XmlNodeTrx writer, final QNm name) {
    final long key = writer.getNodeKey();
    final boolean found = writer.moveToAttributeByName(name);
    writer.moveTo(key);
    return found;
  }

  private static boolean hasNamespace(final XmlNodeTrx writer, final QNm name) {
    final long key = writer.getNodeKey();
    boolean found = false;
    for (int i = 0; i < writer.getNamespaceCount(); i++) {
      writer.moveToNamespace(i);
      found |= writer.getName().getPrefix().equals(name.getPrefix());
      writer.moveTo(key);
    }
    return found;
  }

  private static boolean selectAttribute(final XmlNodeTrx writer, final Edit edit) {
    if (!select(writer, edit.target(), () -> writer.isElement() && writer.getAttributeCount() > 0)) {
      return false;
    }
    return writer.moveToAttribute(edit.anchor() % writer.getAttributeCount());
  }

  private static boolean insert(final XmlNodeTrx writer, final Edit edit) {
    final int kind = edit.value() % 4;
    // Beside the root element a document has comments and processing instructions only.
    if (!select(writer, edit.anchor(),
        () -> fits(writer, edit.position()) && (kind >= 2 || !isTopLevel(writer, edit.position())))) {
      return false;
    }
    insertAt(writer, edit.position(), kind, edit.target());
    return true;
  }

  private static void insertAt(final XmlNodeTrx writer, final Position requested, final int kind, final int content) {
    Position position = requested;
    if (position == Position.LAST_CHILD) {
      position = writer.hasFirstChild()
          ? Position.RIGHT_SIBLING
          : Position.FIRST_CHILD;
      if (writer.hasFirstChild()) {
        writer.moveToLastChild();
      }
    }
    final String value = VALUES.get(content % VALUES.size());
    final QNm name = NAMES.get(content % NAMES.size());
    switch (position) {
      case FIRST_CHILD -> {
        switch (kind) {
          case 0 -> writer.insertElementAsFirstChild(name);
          case 1 -> writer.insertTextAsFirstChild(value);
          case 2 -> writer.insertCommentAsFirstChild("c" + value);
          default -> writer.insertPIAsFirstChild("pi" + content % 3, "d" + value.strip());
        }
      }
      case LEFT_SIBLING -> {
        switch (kind) {
          case 0 -> writer.insertElementAsLeftSibling(name);
          case 1 -> writer.insertTextAsLeftSibling(value);
          case 2 -> writer.insertCommentAsLeftSibling("c" + value);
          default -> writer.insertPIAsLeftSibling("pi" + content % 3, "d" + value.strip());
        }
      }
      default -> {
        switch (kind) {
          case 0 -> writer.insertElementAsRightSibling(name);
          case 1 -> writer.insertTextAsRightSibling(value);
          case 2 -> writer.insertCommentAsRightSibling("c" + value);
          default -> writer.insertPIAsRightSibling("pi" + content % 3, "d" + value.strip());
        }
      }
    }
  }

  private static boolean appendSeveral(final XmlNodeTrx writer, final Edit edit) {
    if (!select(writer, edit.anchor(), () -> writer.isElement())) {
      return false;
    }
    final long parent = writer.getNodeKey();
    for (int i = 0, count = 2 + edit.value() % 3; i < count; i++) {
      writer.moveTo(parent);
      insertAt(writer, Position.LAST_CHILD, (edit.target() + i) % 2, edit.target() + i);
    }
    return true;
  }

  private static boolean insertSubtree(final XmlNodeTrx writer, final Edit edit) {
    if (!select(writer, edit.anchor(), () -> fits(writer, edit.position()) && !isTopLevel(writer, edit.position()))) {
      return false;
    }
    final var subtree = XmlShredder.createStringReader(SUBTREES.get(edit.value() % SUBTREES.size()));
    switch (edit.position()) {
      case FIRST_CHILD -> writer.insertSubtreeAsFirstChild(subtree, XmlNodeTrx.Commit.No);
      case LAST_CHILD -> {
        if (writer.hasFirstChild()) {
          writer.moveToLastChild();
          writer.insertSubtreeAsRightSibling(subtree, XmlNodeTrx.Commit.No);
        } else {
          writer.insertSubtreeAsFirstChild(subtree, XmlNodeTrx.Commit.No);
        }
      }
      case LEFT_SIBLING -> writer.insertSubtreeAsLeftSibling(subtree, XmlNodeTrx.Commit.No);
      case RIGHT_SIBLING -> writer.insertSubtreeAsRightSibling(subtree, XmlNodeTrx.Commit.No);
    }
    return true;
  }

  private static boolean move(final XmlNodeTrx writer, final Edit edit) {
    if (!select(writer, edit.target(), () -> !isRoot(writer))) {
      return false;
    }
    final long moved = writer.getNodeKey();
    // A writer moves a node beside a top-level one, but not to the front of the document.
    final boolean standsBesideRoot = writer.isComment() || writer.isPI();
    if (!select(writer, edit.anchor(),
        () -> fits(writer, edit.position())
            && (standsBesideRoot && (edit.position() == Position.RIGHT_SIBLING || writer.hasLeftSibling())
                || !isTopLevel(writer, edit.position()))
            && !isInSubtree(writer, moved))) {
      return false;
    }
    switch (edit.position()) {
      case FIRST_CHILD -> writer.moveSubtreeToFirstChild(moved);
      case LAST_CHILD -> {
        if (!writer.hasFirstChild()) {
          writer.moveSubtreeToFirstChild(moved);
        } else {
          writer.moveToLastChild();
          if (writer.getNodeKey() == moved) {
            return false;
          }
          writer.moveSubtreeToRightSibling(moved);
        }
      }
      case LEFT_SIBLING -> writer.moveSubtreeToLeftSibling(moved);
      case RIGHT_SIBLING -> writer.moveSubtreeToRightSibling(moved);
    }
    return true;
  }

  private static boolean isInSubtree(final XmlNodeTrx writer, final long root) {
    boolean more = true;
    while (more) {
      if (writer.getNodeKey() == root) {
        return true;
      }
      more = writer.hasParent() && writer.moveToParent();
    }
    return false;
  }

  private static boolean replace(final XmlNodeTrx writer, final Edit edit) {
    if (!select(writer, edit.target(), () -> writer.isElement())) {
      return false;
    }
    final String subtree = SUBTREES.get(edit.value() % SUBTREES.size());
    writer.replaceNode(XmlShredder.createStringReader(isRoot(writer)
        ? "<other" + BINDINGS + '>' + subtree + "</other>"
        : subtree));
    return true;
  }

  // ---------------------------------------------------------------- generators

  @Provide
  Arbitrary<List<Edit>> edits() {
    final Arbitrary<Integer> number = Arbitraries.integers().between(0, 40);
    return Combinators.combine(Arbitraries.of(Op.class), number, number, Arbitraries.of(Position.class), number,
        Arbitraries.of(false, false, true)).as(Edit::new).list().ofMinSize(1).ofMaxSize(8);
  }

  @Provide
  Arbitrary<String> documents() {
    return content(2).map(content -> "<root" + BINDINGS + '>' + content + "</root>");
  }

  private static Arbitrary<String> content(final int depth) {
    final Arbitrary<String> text = Arbitraries.of("x", "y z", "&lt;{&amp;");
    final Arbitrary<String> misc = Arbitraries.of("<!--note-->", "<?go now?>");
    final Arbitrary<String> name = Arbitraries.of("a", "b", "p:a");
    final Arbitrary<String> attributes = Arbitraries.of("", " a='1'", " a='1' b='2'", " p:c='3'");
    final Arbitrary<String> element = Combinators.combine(name, attributes, depth == 0
        ? Arbitraries.just("")
        : Arbitraries.lazy(() -> content(depth - 1)))
                                                 .as((tag, atts, inner) -> '<' + tag + atts + '>' + inner + "</" + tag
                                                     + '>');
    final Arbitrary<String> structure = Arbitraries.oneOf(element, element, misc);
    // Text never starts next to text, so every generated text is one node.
    return Combinators.combine(structure, text.optional(0.4))
                      .as((node, after) -> node + after.orElse(""))
                      .list()
                      .ofMaxSize(3)
                      .map(nodes -> String.join("", nodes));
  }
}
