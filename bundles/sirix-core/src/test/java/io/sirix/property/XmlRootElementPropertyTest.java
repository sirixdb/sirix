package io.sirix.property;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.counts.CountOracle;
import io.sirix.exception.SirixIOException;
import io.sirix.exception.SirixUsageException;
import io.sirix.index.IndexType;
import io.sirix.node.NodeKind;
import io.sirix.node.SirixDeweyID;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.service.InsertPosition;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.constraints.IntRange;
import net.jqwik.api.constraints.Size;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeMap;
import java.util.function.LongFunction;

import static io.sirix.access.trx.node.RollingHashOracle.assertStoredHashesEqualFullRehash;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * JAPI-304 for random scripts over the children of one node: the document node, where at most one
 * element may stand, or an element, where any number may. The reference is a list of the expected
 * children. An operation that brings an element to the document node succeeds exactly when the list
 * would hold at most one element afterwards. The nodes of the content stand together at the asked
 * place, in the order of the content. A refused or failed step changes nothing that can be
 * committed. Nodes no step touched keep their keys, every committed revision keeps its list, also
 * after a revert, a truncation and a reopen, and the stored hashes and descendant counts equal a
 * full recomputation.
 */
class XmlRootElementPropertyTest {

  private static final String ELEMENT = "<s><t/>x</s>";

  private enum Operation {
    IMPORT_FIRST, IMPORT_LEFT, IMPORT_RIGHT, SHRED_FIRST, SHRED_LEFT, SHRED_RIGHT, IMPORT_REPLACE, COPY_FIRST, COPY_LEFT, COPY_RIGHT, COPY_REPLACE, COMMENT, INSTRUCTION, REMOVE, REVERT;

    private boolean copies() {
      return this == COPY_FIRST || this == COPY_LEFT || this == COPY_RIGHT || this == COPY_REPLACE;
    }

    private boolean replaces() {
      return this == IMPORT_REPLACE || this == COPY_REPLACE;
    }

    private InsertPosition position() {
      return switch (this) {
        case IMPORT_FIRST, SHRED_FIRST, COPY_FIRST -> InsertPosition.AS_FIRST_CHILD;
        case IMPORT_LEFT, SHRED_LEFT, COPY_LEFT -> InsertPosition.AS_LEFT_SIBLING;
        case IMPORT_RIGHT, SHRED_RIGHT, COPY_RIGHT -> InsertPosition.AS_RIGHT_SIBLING;
        default -> throw new AssertionError(this);
      };
    }
  }

  /**
   * What an import reads: the nodes before the element, whether the reader comes to an element, and
   * whether the text is well-formed.
   */
  private enum Content {
    ELEMENT_ONLY(List.of(), true, true, ELEMENT), COMMENT_FIRST(List.of("<!--l-->"), true, true,
        ELEMENT), INSTRUCTION_FIRST(List.of("<?l d?>"), true, true, ELEMENT), SEVERAL_FIRST(
            List.of("<!--l-->", "<?l d?>", "<!--m-->"), true, true, ELEMENT), ELEMENT_BROKEN(List.of(), true, false,
                "<s><t/>"), COMMENT_THEN_BROKEN(List.of("<!--l-->"), true, false,
                    "<s><t/>"), NO_ELEMENT(List.of("<!--l-->"), false, false, ""), NOTHING(List.of(), false, false, "");

    private final List<String> leading;

    private final boolean hasElement;

    private final boolean wellFormed;

    private final String text;

    Content(final List<String> leading, final boolean hasElement, final boolean wellFormed, final String rest) {
      this.leading = leading;
      this.hasElement = hasElement;
      this.wellFormed = wellFormed;
      this.text = String.join("", leading) + rest;
    }
  }

  /** One step: an operation at one of the children, taken modulo their number. */
  private record Step(Operation operation, int target, Content content) {
  }

  /** One node of the list; a step that adds it learns its key from the resource. */
  private record Child(long key, String text) {

    private boolean isElement() {
      return text.startsWith("<s>");
    }
  }

  private record Settings(HashType hash, boolean deweyIds, VersioningType versioning, int window) {

    /** The two types that chain fragments do not combine pages with a window of one revision. */
    private boolean isSupported() {
      return window > 1 || versioning == VersioningType.FULL || versioning == VersioningType.DIFFERENTIAL;
    }
  }

  @Property(tries = 200)
  @Verifies("JAPI-304")
  void aDocumentNeverHoldsTwoRootElements(@ForAll("scripts") @Size(min = 1, max = 24) final List<Step> script,
      @ForAll("settings") final Settings settings, @ForAll @IntRange(max = 30) final int kept) {
    run(script, settings, kept, false);
  }

  @Property(tries = 100)
  @Verifies("JAPI-304")
  void contentStandsWhereItWasAskedBelowAnElement(@ForAll("scripts") @Size(min = 1, max = 24) final List<Step> script,
      @ForAll("settings") final Settings settings, @ForAll @IntRange(max = 30) final int kept) {
    run(script, settings, kept, true);
  }

  private static void run(final List<Step> script, final Settings settings, final int kept,
      final boolean belowElement) {
    final Path directory = temporaryDirectory();
    try {
      Databases.createXmlDatabase(new DatabaseConfiguration(directory));
      final Run run = new Run(belowElement);
      try (final var database = Databases.openXmlDatabase(directory)) {
        for (final String resource : new String[] {"target", "source"}) {
          database.createResource(ResourceConfiguration.newBuilder(resource)
                                                       .hashType(settings.hash())
                                                       .useDeweyIDs(settings.deweyIds())
                                                       .versioningApproach(settings.versioning())
                                                       .maxNumberOfRevisionsToRestore(settings.window())
                                                       .descendantCounts(true)
                                                       .build());
        }
        try (final XmlResourceSession source = database.beginResourceSession("source");
            final XmlResourceSession target = database.beginResourceSession("target")) {
          try (final XmlNodeTrx writer = source.beginNodeTrx()) {
            writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(ELEMENT), XmlNodeTrx.Commit.No);
            writer.commit();
          }
          run.start(target);
          try (final XmlNodeReadOnlyTrx stored = source.beginNodeReadOnlyTrx()) {
            for (final Step step : script) {
              assertTrue(stored.moveToDocumentRoot());
              assertTrue(stored.moveToFirstChild());
              run.step(target, stored, step);
            }
          }
          assertEquals(0, target.activeTrxCount(), "every transaction is closed");
        }
      }
      try (final var database = Databases.openXmlDatabase(directory);
          final XmlResourceSession target = database.beginResourceSession("target")) {
        run.assertRevisions(target, settings);
        run.truncate(target, kept);
      }
      try (final var database = Databases.openXmlDatabase(directory);
          final XmlResourceSession target = database.beginResourceSession("target")) {
        run.assertRevisions(target, settings);
      }
    } finally {
      discard(directory);
    }
  }

  /** The reference of one script: the expected list of every revision. */
  private static final class Run {

    private final boolean belowElement;

    private final TreeMap<Integer, List<Child>> revisions = new TreeMap<>();

    private long container;

    private List<Child> model = new ArrayList<>();

    private Run(final boolean belowElement) {
      this.belowElement = belowElement;
    }

    private void start(final XmlResourceSession target) {
      if (belowElement) {
        try (final XmlNodeTrx writer = target.beginNodeTrx()) {
          writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader("<p/>"), XmlNodeTrx.Commit.No);
          container = writer.getNodeKey();
          committed(target, writer, model);
        }
      }
    }

    private void committed(final XmlResourceSession target, final XmlNodeTrx writer, final List<Child> expected) {
      writer.commit();
      model = expected;
      revisions.put(target.getMostRecentRevisionNumber(), model);
    }

    private void step(final XmlResourceSession target, final XmlNodeReadOnlyTrx stored, final Step step) {
      try (final XmlNodeTrx writer = target.beginNodeTrx()) {
        switch (step.operation()) {
          case REVERT -> {
            if (!revisions.isEmpty()) {
              final int revision = pick(step.target());
              writer.revertTo(revision);
              committed(target, writer, revisions.get(revision));
            }
          }
          case COMMENT, INSTRUCTION, REMOVE -> single(target, writer, step);
          default -> subtree(target, writer, stored, step);
        }
      }
      if (!revisions.isEmpty()) {
        try (final XmlNodeReadOnlyTrx reader = target.beginNodeReadOnlyTrx()) {
          assertEquals(model, children(reader), step.toString());
        }
      }
    }

    private int pick(final int number) {
      final List<Integer> numbers = List.copyOf(revisions.keySet());
      return numbers.get(number % numbers.size());
    }

    private void truncate(final XmlResourceSession target, final int number) {
      if (!revisions.isEmpty()) {
        final int revision = pick(number);
        try (final XmlNodeTrx writer = target.beginNodeTrx()) {
          writer.truncateTo(revision);
        }
        revisions.tailMap(revision, false).clear();
        assertEquals(revision, target.getMostRecentRevisionNumber());
      }
    }

    private int place(final Step step) {
      return model.isEmpty()
          ? 0
          : step.target() % model.size();
    }

    /** Moves to the child a step names, or to the parent if there is none. */
    private void moveToTarget(final XmlNodeTrx writer, final Step step) {
      assertTrue(writer.moveTo(model.isEmpty()
          ? container
          : model.get(place(step)).key()));
    }

    /** One node that is no element, or a removal: these make the arrangements. */
    private void single(final XmlResourceSession target, final XmlNodeTrx writer, final Step step) {
      final List<Child> after = new ArrayList<>(model);
      final boolean empty = model.isEmpty();
      final int place = place(step);
      moveToTarget(writer, step);
      switch (step.operation()) {
        case COMMENT -> after.add(place, new Child((empty
            ? writer.insertCommentAsFirstChild("c")
            : writer.insertCommentAsLeftSibling("c")).getNodeKey(), "<!--c-->"));
        case INSTRUCTION -> after.add(empty
            ? 0
            : place + 1,
            new Child((empty
                ? writer.insertPIAsFirstChild("p", "d")
                : writer.insertPIAsRightSibling("p", "d")).getNodeKey(), "<?p d?>"));
        default -> {
          if (!empty) {
            writer.remove();
            after.remove(place);
          }
        }
      }
      assertEquals(after, children(writer), step.toString());
      committed(target, writer, after);
    }

    private void subtree(final XmlResourceSession target, final XmlNodeTrx writer, final XmlNodeReadOnlyTrx stored,
        final Step step) {
      final Operation operation = step.operation();
      final boolean empty = model.isEmpty();
      final boolean first = !operation.replaces() && operation.position() == InsertPosition.AS_FIRST_CHILD;
      if (empty && !first && (belowElement || operation.replaces())) {
        return;
      }
      if (first) {
        assertTrue(writer.moveTo(container));
      } else {
        moveToTarget(writer, step);
      }
      final Content content = operation.copies()
          ? Content.ELEMENT_ONLY
          : step.content();
      final long cursor = writer.getNodeKey();

      final List<Child> after = new ArrayList<>(model);
      if (operation.replaces()) {
        after.remove(place(step));
      }
      // Beside the document node of an empty document there is no place for any node.
      final boolean noPlace = empty && !first;
      final boolean second = !belowElement && content.hasElement && after.stream().anyMatch(Child::isElement);

      if (!noPlace && !second && content.wellFormed) {
        perform(writer, stored, operation, content);
        if (operation != Operation.IMPORT_REPLACE) {
          assertEquals("s", writer.getName().getLocalName(), "the cursor is on the element: " + step);
        }
        int at = first
            ? 0
            : place(step);
        if (!operation.replaces() && operation.position() == InsertPosition.AS_RIGHT_SIBLING) {
          at++;
        }
        final List<Child> stands = children(writer);
        for (final String node : content.leading) {
          after.add(at, new Child(keyAt(stands, at), node));
          at++;
        }
        after.add(at, new Child(keyAt(stands, at), ELEMENT));
        assertEquals(after, stands, step.toString());
        committed(target, writer, after);
        return;
      }

      final boolean refused = !content.leading.isEmpty() && noPlace || content.hasElement && (noPlace || second);
      final Class<? extends RuntimeException> expected = refused
          ? IllegalStateException.class
          : SirixIOException.class;
      final RuntimeException failure =
          assertThrows(RuntimeException.class, () -> perform(writer, stored, operation, content), step::toString);
      assertEquals(expected, failure.getClass(), () -> step + ": " + failure);

      final boolean changed = !noPlace && (!content.leading.isEmpty() || content.hasElement && !refused);
      final boolean marksAlways = switch (operation) {
        case IMPORT_FIRST, IMPORT_LEFT, IMPORT_RIGHT -> true;
        default -> false;
      };
      if (changed || marksAlways) {
        assertThrows(SirixUsageException.class, writer::commit, () -> "a part of the content is committed: " + step);
        writer.rollback();
        assertEquals(model, children(writer), "the rollback restores the document: " + step);
      } else {
        assertEquals(cursor, writer.getNodeKey(), "the cursor is where the call started: " + step);
        assertEquals(model, children(writer), "a refused step changes nothing: " + step);
      }
      // The writer goes on, in the one case with what it had, in the other after its rollback.
      committed(target, writer, model);
    }

    private static long keyAt(final List<Child> children, final int place) {
      return place < children.size()
          ? children.get(place).key()
          : -1;
    }

    private static void perform(final XmlNodeTrx writer, final XmlNodeReadOnlyTrx stored, final Operation operation,
        final Content content) {
      final var reader = XmlShredder.createStringReader(content.text);
      switch (operation) {
        case IMPORT_FIRST -> writer.insertSubtreeAsFirstChild(reader, XmlNodeTrx.Commit.No);
        case IMPORT_LEFT -> writer.insertSubtreeAsLeftSibling(reader, XmlNodeTrx.Commit.No);
        case IMPORT_RIGHT -> writer.insertSubtreeAsRightSibling(reader, XmlNodeTrx.Commit.No);
        case SHRED_FIRST, SHRED_LEFT, SHRED_RIGHT ->
          new XmlShredder.Builder(writer, reader, operation.position()).build().call();
        case IMPORT_REPLACE -> writer.replaceNode(reader);
        case COPY_FIRST -> writer.copySubtreeAsFirstChild(stored);
        case COPY_LEFT -> writer.copySubtreeAsLeftSibling(stored);
        case COPY_RIGHT -> writer.copySubtreeAsRightSibling(stored);
        case COPY_REPLACE -> writer.replaceNode(stored);
        default -> throw new AssertionError(operation);
      }
    }

    private void assertRevisions(final XmlResourceSession target, final Settings settings) {
      for (final var revision : revisions.entrySet()) {
        final String context = "revision " + revision.getKey() + " with " + settings;
        try (final XmlNodeReadOnlyTrx reader = target.beginNodeReadOnlyTrx(revision.getKey())) {
          assertEquals(revision.getValue(), children(reader), context);
          CountOracle.assertExact(reader, context);
          // The document node of an empty document is not compared: it holds no hash before the first node.
          if (settings.hash() == HashType.ROLLING && (belowElement || !revision.getValue().isEmpty())) {
            final LongFunction<DataRecord> records =
                key -> reader.getStorageEngineReader().getRecord(key, IndexType.DOCUMENT, -1);
            assertStoredHashesEqualFullRehash(records, context);
          }
          if (settings.deweyIds()) {
            assertOrderedIds(reader, revision.getValue(), context);
          }
        }
      }
    }

    private static void assertOrderedIds(final XmlNodeReadOnlyTrx reader, final List<Child> children,
        final String context) {
      SirixDeweyID previous = null;
      for (final Child child : children) {
        assertTrue(reader.moveTo(child.key()));
        final SirixDeweyID id = reader.getDeweyID();
        assertTrue(previous == null || previous.compareTo(id) < 0, context + ": " + previous + " before " + id);
        previous = id;
      }
    }

    private List<Child> children(final XmlNodeReadOnlyTrx rtx) {
      final List<Child> children = new ArrayList<>();
      assertTrue(rtx.moveTo(container));
      long left = -1;
      for (boolean child = rtx.moveToFirstChild(); child; child = rtx.moveToRightSibling()) {
        final long key = rtx.getNodeKey();
        assertEquals(left, rtx.getLeftSiblingKey(), "the links to both sides agree");
        assertEquals(container, rtx.getParentKey());
        children.add(new Child(key, text(rtx)));
        assertTrue(rtx.moveTo(key));
        left = key;
      }
      assertTrue(rtx.moveTo(container));
      assertEquals(children.size(), rtx.getChildCount());
      return children;
    }
  }

  private static String text(final XmlNodeReadOnlyTrx rtx) {
    return switch (rtx.getKind()) {
      case COMMENT -> "<!--" + rtx.getValue() + "-->";
      case PROCESSING_INSTRUCTION -> "<?" + rtx.getName().getLocalName() + ' ' + rtx.getValue() + "?>";
      case TEXT -> rtx.getValue();
      default -> {
        assertEquals(NodeKind.ELEMENT, rtx.getKind());
        final String name = rtx.getName().getLocalName();
        final StringBuilder inner = new StringBuilder();
        final long key = rtx.getNodeKey();
        for (boolean child = rtx.moveToFirstChild(); child; child = rtx.moveToRightSibling()) {
          final long childKey = rtx.getNodeKey();
          inner.append(text(rtx));
          assertTrue(rtx.moveTo(childKey));
        }
        assertTrue(rtx.moveTo(key));
        yield inner.isEmpty()
            ? "<" + name + "/>"
            : "<" + name + ">" + inner + "</" + name + ">";
      }
    };
  }

  @Provide
  Arbitrary<List<Step>> scripts() {
    return Combinators.combine(Arbitraries.of(Operation.class), Arbitraries.integers().between(0, 7),
        Arbitraries.of(Content.class)).as(Step::new).list();
  }

  @Provide
  Arbitrary<Settings> settings() {
    return Combinators.combine(Arbitraries.of(HashType.ROLLING, HashType.NONE), Arbitraries.of(true, false),
        Arbitraries.of(VersioningType.class), Arbitraries.of(1, 3, 8)).as(Settings::new).filter(Settings::isSupported);
  }

  private static void discard(final Path directory) {
    Databases.removeDatabase(directory);
    try {
      Files.deleteIfExists(directory.getParent());
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private static Path temporaryDirectory() {
    try {
      return Files.createTempDirectory("xml-root-property").resolve("database");
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }
}
