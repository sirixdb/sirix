/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */

package io.sirix.access.trx.node;

import io.brackit.query.atomic.QNm;
import io.sirix.api.Database;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.counts.CountModel;
import io.sirix.counts.CountOracle;
import io.sirix.access.Databases;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.statistics.Statistics;
import io.sirix.counts.CountSeam;
import io.sirix.node.NodeKind;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;

import javax.xml.stream.XMLEventFactory;
import javax.xml.stream.XMLEventReader;
import javax.xml.stream.events.XMLEvent;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Queue;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-901 for a subtree imported next to existing content: whether it becomes the first child, the
 * right sibling or the left sibling of the cursor, every container holds its exact count when the
 * import returns and in every committed revision, with and without node hashes and with and without
 * an auto-commit threshold that publishes revisions part-way through the import.
 *
 * <p>
 * The expected counts are written out by hand from the definition: every JSON record counts once
 * and an object member is one record with its value; XML elements, texts and comments count,
 * attributes do not. The fragment has five counted JSON records ({@code {"x":[true,null],"y":{}}}:
 * the object, {@code x}, {@code true}, {@code null}, {@code y}) and four counted XML records
 * ({@code <i q="v"><j>z</j><!--k--></i>}: {@code i}, {@code j}, {@code z}, the comment). An XML
 * import may bring a comment before its root element, which is one more top-level record of the
 * import; the first-child cases also run with such a comment and then have five. The whole document
 * is also checked against {@link io.sirix.counts.CountOracle}, which reads no stored count.
 *
 * <p>
 * An XML text may also start with comments and processing instructions, as files with a licence
 * header or a stylesheet instruction do. Each is a counted record beside the root element and has
 * to reach every ancestor's count and, with node hashes, every ancestor's hash, like the root
 * element's subtree does.
 *
 * <p>
 * The fragment adds several path nodes below one existing path node. TXN-901 allows one count
 * modification per path-summary ancestor whose count changes in an operation, so an import that is
 * one operation (no auto-commit inside it) modifies no path node twice. The modified path nodes are
 * read from the engine's work counters. Without hashes, the same counters list the containers whose
 * count the import wrote: each ancestor of the position once, each imported container that has
 * records below it once, and an empty imported container not at all.
 *
 * <p>
 * The cursor ends on the root of the imported subtree, as the API documents.
 */
final class SubtreeImportPositionCountTest {

  private enum Position {
    FIRST_CHILD, RIGHT_SIBLING, LEFT_SIBLING
  }

  @TempDir
  Path temporary;

  static Stream<Arguments> cases() {
    final List<Arguments> cases = new ArrayList<>();
    for (final CountModel model : CountModel.values()) {
      for (final CountModel.Settings settings : new CountModel.Settings[] {CountModel.Settings.COUNTS_NONE,
          CountModel.Settings.COUNTS_ROLLING}) {
        for (final Position position : Position.values()) {
          for (final int maxNodes : new int[] {0, 2}) {
            cases.add(Arguments.of(model, settings, position, maxNodes, false));
            if (model == CountModel.XML && position == Position.FIRST_CHILD) {
              cases.add(Arguments.of(model, settings, position, maxNodes, true));
            }
          }
        }
      }
    }
    return cases.stream();
  }

  @ParameterizedTest(name = "{0} {1} {2} maxNodes={3} leadingComment={4}")
  @MethodSource("cases")
  @DisplayName("TXN-901: a subtree imported as first child, right sibling or left sibling leaves exact counts")
  void importAtEveryPositionKeepsCountsExact(final CountModel model, final CountModel.Settings settings,
      final Position position, final int maxNodes, final boolean leadingComment) throws Exception {
    CountSeam.requireDiagnostics("TXN-901");
    final boolean json = model == CountModel.JSON;
    final String context = model + " " + settings + " " + position + " maxNodes=" + maxNodes + (leadingComment
        ? " with a leading comment"
        : "");
    final Path database = model.create(Files.createDirectories(temporary.resolve("db")), settings);

    // JSON: seven records, the anchor [2,3] holds two. XML: six records, the anchor <b> holds one.
    final String base = json
        ? "[{\"a\":1},[2,3],\"s\"]"
        : "<r><a>t</a><b><c/></b><d/></r>";
    final String fragment = json
        ? "{\"x\":[true,null],\"y\":{}}"
        : (leadingComment
            ? "<!--lead-->"
            : "") + "<i q=\"v\"><j>z</j><!--k--></i>";
    final long baseRecords = json
        ? 7
        : 6;
    final long anchorCount = json
        ? 2
        : 1;
    final long rootRecords = json
        ? 5
        : 4;
    // The comment before the XML root element is one more top-level record of the import.
    final long fragmentRecords = leadingComment
        ? rootRecords + 1
        : rootRecords;

    try (final Database<?> db = model.open(database); final ResourceSession<?, ?> session = model.session(db)) {
      final long top;
      final long anchor;
      try (final NodeTrx writer = session.beginNodeTrx()) {
        model.importAsFirstChild(writer, base);
        writer.commit();
        final NodeCursor cursor = (NodeCursor) writer;
        cursor.moveToDocumentRoot();
        assertEquals(baseRecords, writer.getDescendantCount(), context + ": records before the import");
        assertTrue(cursor.moveToFirstChild());
        top = cursor.getNodeKey();
        assertTrue(cursor.moveToFirstChild());
        assertTrue(cursor.moveToRightSibling());
        anchor = cursor.getNodeKey();
        assertEquals(anchorCount, writer.getDescendantCount(), context + ": the anchor before the import");
      }

      try (final NodeTrx writer = maxNodes == 0
          ? session.beginNodeTrx()
          : session.beginNodeTrx(maxNodes)) {
        final NodeCursor cursor = (NodeCursor) writer;
        assertTrue(cursor.moveTo(anchor));
        CountSeam.resetDiagnostics();
        switch (position) {
          case FIRST_CHILD -> model.importAsFirstChild(writer, fragment);
          case RIGHT_SIBLING -> model.importAsRightSibling(writer, fragment);
          case LEFT_SIBLING -> model.importAsLeftSibling(writer, fragment);
        }
        if (maxNodes == 0) {
          // One operation: the path nodes the fragment adds change each path-summary ancestor once.
          final long[] paths = CountSeam.pathCountModifiedKeys();
          assertTrue(paths.length > 0, context + ": the import added path nodes below existing ones");
          assertEquals(paths.length, LongStream.of(paths).distinct().count(),
              context + ": path-summary nodes modified for their count, each at most once: " + Arrays.toString(paths));
          if (settings == CountModel.Settings.COUNTS_NONE) {
            // TXN-907 clause 2 and the counters' own contract, which includes imported containers:
            // the fragment has two containers with records below them and one empty container or
            // none; the position has the anchor's ancestors, and the anchor itself below it.
            final long[] containers = CountSeam.containerCountModifiedKeys();
            final long[] sorted = containers.clone();
            Arrays.sort(sorted);
            final String listed = context + ": containers modified for their count: " + Arrays.toString(containers);
            assertEquals(containers.length, LongStream.of(containers).distinct().count(), listed);
            assertEquals(position == Position.FIRST_CHILD
                ? 5
                : 4, containers.length, listed);
            assertTrue(Arrays.binarySearch(sorted, 0L) >= 0, listed + " (document root)");
            assertTrue(Arrays.binarySearch(sorted, top) >= 0, listed + " (top " + top + ")");
            assertEquals(position == Position.FIRST_CHILD, Arrays.binarySearch(sorted, anchor) >= 0,
                listed + " (anchor " + anchor + ")");
            assertEquals(2, LongStream.of(containers).filter(key -> key > baseRecords).count(),
                listed + " (imported containers with records below them)");
          }
        }

        // The cursor is on the imported root, which sits where it was asked for.
        final long imported = cursor.getNodeKey();
        if (!leadingComment) {
          assertEquals(rootRecords - 1, writer.getDescendantCount(), context + ": the imported root");
          assertTrue(cursor.moveTo(anchor));
          switch (position) {
            case FIRST_CHILD -> assertTrue(cursor.moveToFirstChild());
            case RIGHT_SIBLING -> assertTrue(cursor.moveToRightSibling());
            case LEFT_SIBLING -> assertTrue(cursor.moveToLeftSibling());
          }
          assertEquals(imported, cursor.getNodeKey(), context + ": the imported root is at the requested position");
        }

        assertCounts(writer, top, anchor, baseRecords, anchorCount, fragmentRecords, position, context + ", writer");
        model.assertExact(writer, context + ": writer view");
        writer.commit();
      }

      try (final NodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
        assertCounts(reader, top, anchor, baseRecords, anchorCount, fragmentRecords, position, context + ", reader");
      }
    }
    model.assertEveryRevisionExactAfterColdReopen(database, context);
  }

  /**
   * TXN-901 for the sibling positions of an XML import whose text starts with a comment or a
   * processing instruction, with and without node hashes. The records stand beside the anchor, the
   * leading one before the root element (JAPI-315). The document root's count is written out by hand
   * from the fixture, and every container is checked against {@link io.sirix.counts.CountOracle},
   * which walks child and sibling links and reads no stored count. Removing the imported root element
   * afterwards must not be refused: an ancestor whose count the import never reached would be driven
   * below zero (TXN-902).
   *
   * <p>
   * A leading text is left out because it cannot be imported from a text: character data before the
   * root element is not well-formed XML, so the reader fails in the prolog. See
   * {@link #aLeadingTextOfAnEventQueueIsCounted}.
   */
  @ParameterizedTest(name = "{0} {1} lead={2}")
  @CsvSource({"COUNTS_NONE,RIGHT_SIBLING,<!--lead-->", "COUNTS_NONE,LEFT_SIBLING,<!--lead-->",
      "COUNTS_NONE,RIGHT_SIBLING,<?lead x?>", "COUNTS_NONE,LEFT_SIBLING,<?lead x?>",
      "COUNTS_ROLLING,RIGHT_SIBLING,<!--lead-->", "COUNTS_ROLLING,LEFT_SIBLING,<!--lead-->",
      "COUNTS_ROLLING,RIGHT_SIBLING,<?lead x?>", "COUNTS_ROLLING,LEFT_SIBLING,<?lead x?>"})
  @DisplayName("TXN-901: an XML import asked for a sibling position places and counts every record beside its anchor")
  @Verifies("JAPI-315")
  void aSiblingImportWithALeadingRecordIsCounted(final CountModel.Settings settings, final Position position,
      final String lead) throws Exception {
    final CountModel model = CountModel.XML;
    final String context = settings + " " + position + " " + lead;
    final Path database = model.create(Files.createDirectories(temporary.resolve("db")), settings);

    // Six counted records: r, a, t, b, c and d. The anchor b holds one.
    final String base = "<r><a>t</a><b><c/></b><d/></r>";
    // Three more: the leading record, i and j.
    final String fragment = lead + "<i><j/></i>";
    final long baseRecords = 6;
    final long importedRecords = 3;

    try (final Database<?> db = model.open(database); final ResourceSession<?, ?> session = model.session(db)) {
      final long anchor;
      final long frontier;
      try (final NodeTrx writer = session.beginNodeTrx()) {
        model.importAsFirstChild(writer, base);
        writer.commit();
        final NodeCursor cursor = (NodeCursor) writer;
        cursor.moveToDocumentRoot();
        assertEquals(baseRecords, writer.getDescendantCount(), context + ": records before the import");
        assertTrue(cursor.moveToFirstChild());
        assertTrue(cursor.moveToFirstChild());
        assertTrue(cursor.moveToRightSibling());
        anchor = cursor.getNodeKey();
        frontier = writer.getMaxNodeKey();
      }

      // Not auto-committing: the imported records are counted in one pass after the shredder.
      final long importedRoot;
      try (final NodeTrx writer = session.beginNodeTrx()) {
        final NodeCursor cursor = (NodeCursor) writer;
        assertTrue(cursor.moveTo(anchor));
        if (position == Position.RIGHT_SIBLING) {
          model.importAsRightSibling(writer, fragment);
        } else {
          model.importAsLeftSibling(writer, fragment);
        }

        cursor.moveToDocumentRoot();
        assertEquals(baseRecords + importedRecords, writer.getDescendantCount(),
            context + ": document root before the commit");
        model.assertExact(writer, context + ": writer view before the commit");
        writer.commit();

        // The import takes the keys above the frontier in the order the shredder inserts them: the
        // leading record, then the root element.
        importedRoot = frontier + 2;
        assertTrue(cursor.moveTo(importedRoot));
        assertEquals("i", ((XmlNodeReadOnlyTrx) writer).getName().getLocalName(),
            context + ": the imported root element");
        final List<Long> siblings = new ArrayList<>();
        assertTrue(cursor.moveToParent());
        for (boolean child = cursor.moveToFirstChild(); child; child = cursor.moveToRightSibling()) {
          siblings.add(cursor.getNodeKey());
        }
        final int place = siblings.indexOf(anchor);
        assertEquals(5, siblings.size(), context);
        assertEquals(List.of(frontier + 1, importedRoot), position == Position.RIGHT_SIBLING
            ? siblings.subList(place + 1, place + 3)
            : siblings.subList(place - 2, place), context + ": beside the anchor, in the order of the text");
      }

      try (final NodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
        final NodeCursor cursor = (NodeCursor) reader;
        cursor.moveToDocumentRoot();
        assertEquals(baseRecords + importedRecords, reader.getDescendantCount(),
            context + ": document root after the commit");
        model.assertExact(reader, context + ": reader view after the commit");
      }

      try (final NodeTrx writer = session.beginNodeTrx()) {
        final NodeCursor cursor = (NodeCursor) writer;
        assertTrue(cursor.moveTo(importedRoot));
        assertDoesNotThrow(() -> {
          ((XmlNodeTrx) writer).remove();
        }, context + ": removing the imported root element");
        cursor.moveToDocumentRoot();
        assertEquals(baseRecords + importedRecords - 2, writer.getDescendantCount(),
            context + ": document root after the removal");
        model.assertExact(writer, context + ": writer view after the removal");
        writer.commit();
      }

      try (final NodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
        model.assertExact(reader, context + ": reader view after the removal");
      }
    }
    model.assertEveryRevisionExactAfterColdReopen(database, context);
  }

  /**
   * TXN-901 for an import from an event queue, the one reader that can start with a text. A text next
   * to a preceding text joins it and is no new record. A following element separates the leading text
   * from the old text behind the insertion, so both texts remain distinct records.
   */
  @ParameterizedTest(name = "{0} {1} {2}")
  @CsvSource(delimiter = '|',
      value = {"COUNTS_NONE|RIGHT_SIBLING|<r><b/><d/></r>|2", "COUNTS_NONE|LEFT_SIBLING|<r><b/><d/></r>|2",
          "COUNTS_NONE|RIGHT_SIBLING|<r><b/>x<d/></r>|2", "COUNTS_NONE|LEFT_SIBLING|<r>x<b/><d/></r>|1",
          "COUNTS_NONE|FIRST_CHILD|<r><b>x</b><d/></r>|2", "COUNTS_NONE|RIGHT_SIBLING|<r><b/>x</r>|2",
          "COUNTS_NONE|FIRST_CHILD|<r><b>x</b></r>|2", "COUNTS_ROLLING|RIGHT_SIBLING|<r><b/>x<d/></r>|2",
          "COUNTS_ROLLING|LEFT_SIBLING|<r>x<b/><d/></r>|1", "COUNTS_ROLLING|FIRST_CHILD|<r><b>x</b><d/></r>|2"})
  void aLeadingTextOfAnEventQueueIsCounted(final CountModel.Settings settings, final Position position,
      final String base, final long added) throws Exception {
    final CountModel model = CountModel.XML;
    final Path database = model.create(Files.createDirectories(temporary.resolve("db")), settings);
    try (final Database<?> db = model.open(database);
        final ResourceSession<?, ?> session = model.session(db);
        final NodeTrx writer = session.beginNodeTrx()) {
      model.importAsFirstChild(writer, base);
      final NodeCursor cursor = (NodeCursor) writer;
      cursor.moveToDocumentRoot();
      final long before = writer.getDescendantCount();
      assertTrue(cursor.moveToFirstChild());
      assertTrue(cursor.moveToFirstChild());
      while (cursor.getKind() != NodeKind.ELEMENT) {
        assertTrue(cursor.moveToRightSibling());
      }

      final XMLEventFactory events = XMLEventFactory.newInstance();
      final Queue<XMLEvent> queue = new ArrayDeque<>(
          List.of(events.createStartDocument(), events.createCharacters("lead"), events.createStartElement("", "", "i"),
              events.createEndElement("", "", "i"), events.createEndDocument()));
      final XMLEventReader reader = XmlShredder.createQueueReader(queue);
      final XmlNodeTrx xml = (XmlNodeTrx) writer;
      switch (position) {
        case FIRST_CHILD -> xml.insertSubtreeAsFirstChild(reader, XmlNodeTrx.Commit.No);
        case LEFT_SIBLING -> xml.insertSubtreeAsLeftSibling(reader, XmlNodeTrx.Commit.No);
        case RIGHT_SIBLING -> xml.insertSubtreeAsRightSibling(reader, XmlNodeTrx.Commit.No);
      }

      assertEquals(new QNm("i"), xml.getName(), "the cursor is on the element");
      assertTrue(cursor.moveToLeftSibling());
      assertEquals(NodeKind.TEXT, cursor.getKind(), "the text is before the element");
      cursor.moveToDocumentRoot();
      assertEquals(before + added, writer.getDescendantCount());
      model.assertExact(writer, settings + " " + position);
      writer.commit();
    }
    model.assertEveryRevisionExactAfterColdReopen(database, position.toString());
  }

  @ParameterizedTest(name = "{0} maxNodes={1} lead={2}")
  @CsvSource({"COUNTS_NONE,0,<!--lead-->,<!--other-->,1", "COUNTS_NONE,2,<!--lead-->,<!--other-->,1",
      "COUNTS_ROLLING,0,<!--lead-->,<!--other-->,1", "COUNTS_ROLLING,2,<!--lead-->,<!--other-->,1",
      "COUNTS_NONE,0,<?lead x?>,<?other x?>,1", "COUNTS_ROLLING,0,<?lead x?>,<?other x?>,1",
      "COUNTS_ROLLING,2,<?lead x?>,<?other x?>,1", "COUNTS_NONE,0,<!--lead--><?lead x?>,<!--other--><?lead x?>,2",
      "COUNTS_NONE,2,<!--lead--><?lead x?>,<!--other--><?lead x?>,2",
      "COUNTS_ROLLING,0,<!--lead--><?lead x?>,<!--other--><?lead x?>,2",
      "COUNTS_ROLLING,2,<!--lead--><?lead x?>,<!--other--><?lead x?>,2"})
  @DisplayName("TXN-901: comments and processing instructions before the root element of an XML import count, and hash, into every ancestor")
  void recordsBeforeTheRootElementReachTheAncestors(final CountModel.Settings settings, final int maxNodes,
      final String lead, final String other, final int leading) throws Exception {
    final String context = settings + " maxNodes=" + maxNodes + " " + lead;
    // The document root holds the leading records, r and a.
    final long withLead = importedRootHash(settings, maxNodes, lead + "<r><a/></r>", leading + 2, context);
    if (settings == CountModel.Settings.COUNTS_ROLLING) {
      // A container's hash covers its descendants: another leading record, or none, is another hash.
      final long withOther =
          importedRootHash(settings, maxNodes, other + "<r><a/></r>", leading + 2, context + " (other)");
      final long without = importedRootHash(settings, maxNodes, "<r><a/></r>", 2, context + " (none)");
      assertNotEquals(withLead, withOther, context + ": the document root's hash covers the leading record");
      assertNotEquals(withLead, without, context + ": the document root's hash covers the leading record");
    }
  }

  /** Imports {@code document} into a new resource and returns the document root's stored hash. */
  private long importedRootHash(final CountModel.Settings settings, final int maxNodes, final String document,
      final long records, final String context) throws Exception {
    final Path database = CountModel.XML.create(Files.createTempDirectory(temporary, "lead"), settings);
    final long hash;
    try (final Database<?> db = CountModel.XML.open(database);
        final ResourceSession<?, ?> session = CountModel.XML.session(db);
        final NodeTrx writer = maxNodes == 0
            ? session.beginNodeTrx()
            : session.beginNodeTrx(maxNodes)) {
      CountModel.XML.importAsFirstChild(writer, document);
      final NodeCursor cursor = (NodeCursor) writer;
      // The import leaves the cursor on its root element, not on a record before it.
      assertEquals(NodeKind.ELEMENT, cursor.getKind(), context + ": cursor after the import");
      assertEquals("r", ((XmlNodeReadOnlyTrx) writer).getName().getLocalName(), context + ": cursor after the import");
      cursor.moveToDocumentRoot();
      assertEquals(records, writer.getDescendantCount(), context + ": document root");
      CountModel.XML.assertExact(writer, context + ": writer view");
      hash = settings == CountModel.Settings.COUNTS_ROLLING
          ? writer.getHash()
          : 0;
      writer.commit();
    }
    CountModel.XML.assertEveryRevisionExactAfterColdReopen(database, context);
    return hash;
  }

  @ParameterizedTest(name = "{0} {1} maxNodes={2} comment={3}")
  @MethodSource("boundaryCases")
  @Verifies("TXN-901")
  void aJoinedBoundaryTextIsCountedOnce(final CountModel.Settings settings, final Position position, final int maxNodes,
      final boolean comment) throws Exception {
    final CountModel model = CountModel.XML;
    final Path database = model.create(Files.createDirectories(temporary.resolve("boundary")), settings);
    try (final Database<?> db = model.open(database); final ResourceSession<?, ?> session = model.session(db)) {
      try (final NodeTrx writer = session.beginNodeTrx()) {
        model.importAsFirstChild(writer, "<r><p><a/>right</p></r>");
        writer.commit();
      }
      try (final NodeTrx writer = maxNodes == 0
          ? session.beginNodeTrx()
          : session.beginNodeTrx(maxNodes)) {
        final XmlNodeTrx xml = (XmlNodeTrx) writer;
        xml.moveToDocumentRoot();
        xml.moveToFirstChild();
        xml.moveToFirstChild();
        if (position == Position.RIGHT_SIBLING) {
          xml.moveToFirstChild();
        } else {
          xml.moveToFirstChild();
          xml.remove();
          xml.moveToDocumentRoot();
          xml.moveToFirstChild();
          xml.moveToFirstChild();
        }
        if (position == Position.LEFT_SIBLING) {
          xml.moveToFirstChild();
        }
        final Queue<XMLEvent> events = new ArrayDeque<>();
        final XMLEventFactory factory = XMLEventFactory.newInstance();
        if (comment) {
          events.add(factory.createComment("lead"));
        }
        events.add(factory.createCharacters(" "));
        insert(xml, position, XmlShredder.createQueueReader(events));
        xml.moveToDocumentRoot();
        final long expected = (position == Position.RIGHT_SIBLING
            ? 4
            : 3)
            + (comment
                ? 1
                : 0);
        assertEquals(expected, xml.getDescendantCount());
        model.assertExact(writer, "joined boundary, writer");
        assertChildCounts(xml);
        writer.commit();
        try (final NodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
          ((NodeCursor) reader).moveToDocumentRoot();
          assertEquals(expected, reader.getDescendantCount());
          model.assertExact(reader, "joined boundary, reader");
          assertChildCounts((XmlNodeReadOnlyTrx) reader);
        }
      }
    }
    model.assertEveryRevisionExactAfterColdReopen(database, "joined boundary");
  }

  static Stream<Arguments> boundaryCases() {
    return Arrays.stream(CountModel.Settings.withCounts())
                 .flatMap(
                     settings -> Stream.of(Position.values())
                                       .flatMap(
                                           position -> Stream.of(0, 2)
                                                             .flatMap(maxNodes -> Stream.of(false, true)
                                                                                        .map(comment -> Arguments.of(
                                                                                            settings, position,
                                                                                            maxNodes, comment)))));
  }

  private enum Item {
    TEXT, COMMENT, PI
  }

  private record Fragment(Position position, int neighbours, Item first, Item last, boolean element) {
  }

  @Provide
  Arbitrary<List<Fragment>> fragments() {
    return Combinators.combine(Arbitraries.of(Position.values()), Arbitraries.integers().between(0, 3),
        Arbitraries.of(Item.values()), Arbitraries.of(Item.values()), Arbitraries.of(false, true))
                      .as(Fragment::new)
                      .list()
                      .ofSize(2);
  }

  @Property(tries = 12)
  @Verifies("TXN-901")
  void fragmentHistoriesKeepCountsExact(@ForAll("fragments") final List<Fragment> fragments) throws Exception {
    final List<Fragment> history = new ArrayList<>(fragments.size() + 2);
    history.add(new Fragment(Position.FIRST_CHILD, 2, Item.TEXT, Item.TEXT, false));
    history.add(new Fragment(Position.RIGHT_SIBLING, 2, Item.COMMENT, Item.TEXT, false));
    history.addAll(fragments);
    for (final boolean rolling : new boolean[] {false, true}) {
      for (final boolean automatic : new boolean[] {false, true}) {
        checkFragmentHistory(history, rolling, automatic);
      }
    }
  }

  private static void checkFragmentHistory(final List<Fragment> fragments, final boolean rolling,
      final boolean automatic) throws Exception {
    final Path directory = Files.createTempDirectory("boundary-counts-");
    final CountModel model = CountModel.XML;
    final Path database = model.create(directory, rolling
        ? CountModel.Settings.COUNTS_ROLLING
        : CountModel.Settings.COUNTS_NONE);
    try {
      try (final Database<?> db = model.open(database);
          final ResourceSession<?, ?> session = model.session(db);
          final NodeTrx writer = automatic
              ? session.beginNodeTrx(2)
              : session.beginNodeTrx()) {
        final XmlNodeTrx xml = (XmlNodeTrx) writer;
        xml.insertElementAsFirstChild(new QNm("r"));
        final long root = xml.getNodeKey();
        for (final Fragment fragment : fragments) {
          xml.moveTo(root);
          xml.insertElementAsFirstChild(new QNm("p"));
          final long parent = xml.getNodeKey();
          final boolean before = (fragment.neighbours() & 1) != 0;
          final boolean behind = (fragment.neighbours() & 2) != 0;
          if (fragment.position() == Position.FIRST_CHILD) {
            if (behind)
              xml.insertTextAsFirstChild("right");
            else
              xml.insertElementAsFirstChild(new QNm("a"));
            xml.moveTo(parent);
          } else {
            if (before)
              xml.insertTextAsFirstChild("left");
            else
              xml.insertElementAsFirstChild(new QNm("a"));
            final long left = xml.getNodeKey();
            if (behind)
              xml.insertTextAsRightSibling("right");
            else
              xml.insertElementAsRightSibling(new QNm("b"));
            if (fragment.position() == Position.RIGHT_SIBLING)
              xml.moveTo(left);
          }
          final long anchor = xml.getNodeKey();
          final boolean hasBoundary = switch (fragment.position()) {
            case FIRST_CHILD -> xml.moveToFirstChild();
            case LEFT_SIBLING -> true;
            case RIGHT_SIBLING -> xml.moveToRightSibling();
          };
          final long boundary = hasBoundary && xml.getKind() == NodeKind.TEXT
              ? xml.getNodeKey()
              : -1;
          xml.moveTo(anchor);
          final XMLEventFactory factory = XMLEventFactory.newInstance();
          final Queue<XMLEvent> events = new ArrayDeque<>();
          events.add(event(factory, fragment.first()));
          if (fragment.element()) {
            events.add(factory.createStartElement("", "", "i"));
            events.add(factory.createEndElement("", "", "i"));
          }
          events.add(event(factory, fragment.last()));
          insert(xml, fragment.position(), XmlShredder.createQueueReader(events));
          final boolean joined = boundary >= 0 && !xml.moveTo(boundary);
          Statistics.label("joined following text").collect(joined);
          Statistics.label("join configuration").collect(rolling, automatic, joined);
          Statistics.label("position").collect(fragment.position());
          Statistics.label("neighbours").collect(fragment.neighbours());
          model.assertExact(writer, fragment.toString());
          assertChildCounts(xml);
          writer.commit();
        }
        for (int revision = 1; revision <= session.getMostRecentRevisionNumber(); revision++) {
          try (final NodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
            model.assertExact(reader, "history revision " + revision);
            assertChildCounts((XmlNodeReadOnlyTrx) reader);
          }
        }
      }
    } finally {
      Databases.removeDatabase(database);
      Files.delete(directory);
    }
  }

  private static XMLEvent event(final XMLEventFactory factory, final Item item) {
    return switch (item) {
      case TEXT -> factory.createCharacters(" ");
      case COMMENT -> factory.createComment("comment");
      case PI -> factory.createProcessingInstruction("pi", "data");
    };
  }

  private static void insert(final XmlNodeTrx xml, final Position position, final XMLEventReader reader) {
    switch (position) {
      case FIRST_CHILD -> xml.insertSubtreeAsFirstChild(reader, XmlNodeTrx.Commit.No);
      case LEFT_SIBLING -> xml.insertSubtreeAsLeftSibling(reader, XmlNodeTrx.Commit.No);
      case RIGHT_SIBLING -> xml.insertSubtreeAsRightSibling(reader, XmlNodeTrx.Commit.No);
    }
  }

  private static void assertChildCounts(final XmlNodeReadOnlyTrx xml) {
    for (final long key : CountOracle.expectedCounts(xml).keySet()) {
      xml.moveTo(key);
      final long stored = xml.getChildCount();
      long children = 0;
      if (xml.moveToFirstChild()) {
        do {
          children++;
        } while (xml.moveToRightSibling());
      }
      assertEquals(children, stored, "child count of " + key);
    }
  }

  private static void assertCounts(final NodeReadOnlyTrx trx, final long top, final long anchor, final long baseRecords,
      final long anchorCount, final long fragmentRecords, final Position position, final String context) {
    final NodeCursor cursor = (NodeCursor) trx;
    cursor.moveToDocumentRoot();
    assertEquals(baseRecords + fragmentRecords, trx.getDescendantCount(), context + ": document root");
    assertTrue(cursor.moveTo(top));
    assertEquals(baseRecords - 1 + fragmentRecords, trx.getDescendantCount(), context + ": top-level record");
    assertTrue(cursor.moveTo(anchor));
    assertEquals(position == Position.FIRST_CHILD
        ? anchorCount + fragmentRecords
        : anchorCount, trx.getDescendantCount(), context + ": anchor");
  }
}
