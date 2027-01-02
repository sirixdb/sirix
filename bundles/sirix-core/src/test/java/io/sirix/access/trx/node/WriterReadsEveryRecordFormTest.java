package io.sirix.access.trx.node;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeTrx;
import io.sirix.index.IndexType;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.PageLayout;
import io.sirix.settings.Constants;
import io.sirix.settings.Fixed;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-202: a write transaction reads every node of its revision as it is, in whichever form the
 * page stores the record. A string slightly too long for the short form of its record is stored
 * inline in the general form; longer ones leave the page. The strings here have every length around
 * both limits.
 */
@Verifies("TXN-202")
final class WriterReadsEveryRecordFormTest {

  private static final String RESOURCE = "record-forms";
  private static final int SHORTEST = Constants.MAX_RECORD_SIZE - 60;
  private static final int LONGEST = Constants.MAX_RECORD_SIZE + 10;

  @TempDir
  Path directory;

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  /** A child of the root; an element between two texts has the empty string as its value. */
  private record Child(long key, String value) {
  }

  /** What a cursor says about a child. */
  private record Position(long parent, long leftSibling, long rightSibling, String value) {
  }

  @ParameterizedTest(name = "JSON, {0}")
  @EnumSource(VersioningType.class)
  void aJsonWriterReadsEveryStringAsItIs(final VersioningType type) {
    final Path path = directory.resolve("json");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final var database = Databases.openJsonDatabase(path)) {
      database.createResource(configuration(type));
      try (final var session = database.beginResourceSession(RESOURCE);
          final var writer = session.beginNodeTrx(Integer.MAX_VALUE, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH)) {
        final long root = writer.insertArrayAsFirstChild().getNodeKey();
        final List<Child> children = new ArrayList<>();
        for (int length = SHORTEST; length <= LONGEST; length++) {
          assertTrue(writer.moveTo(root));
          final String value = "x".repeat(length);
          children.addFirst(new Child(writer.insertStringValueAsFirstChild(value).getNodeKey(), value));
        }
        writer.commit();

        changeAndRead(writer, root, children, writer::setStringValue, writer::getValue, writer::remove,
            () -> new Child(writer.insertStringValueAsLeftSibling("newer").getNodeKey(), "newer"));

        try (final var reader = session.beginNodeReadOnlyTrx()) {
          assertChildren(reader, root, children, reader::getValue);
        }
      }
    }
  }

  @ParameterizedTest(name = "XML, {0}")
  @EnumSource(VersioningType.class)
  void anXmlWriterReadsEveryTextAsItIs(final VersioningType type) {
    final Path path = directory.resolve("xml");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (final var database = Databases.openXmlDatabase(path)) {
      database.createResource(configuration(type));
      try (final var session = database.beginResourceSession(RESOURCE);
          final var writer = session.beginNodeTrx(Integer.MAX_VALUE, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH)) {
        final long root = writer.insertElementAsFirstChild(new QNm("root")).getNodeKey();
        final List<Child> children = new ArrayList<>();
        for (int length = SHORTEST; length <= LONGEST; length++) {
          assertTrue(writer.moveTo(root));
          final String value = "x".repeat(length);
          children.addFirst(new Child(writer.insertTextAsFirstChild(value).getNodeKey(), value));
          assertTrue(writer.moveTo(root));
          children.addFirst(new Child(writer.insertElementAsFirstChild(new QNm("between")).getNodeKey(), ""));
        }
        writer.commit();

        changeAndRead(writer, root, children, writer::setValue, writer::getValue, writer::remove,
            () -> new Child(writer.insertElementAsLeftSibling(new QNm("newer")).getNodeKey(), ""));

        try (final var reader = session.beginNodeReadOnlyTrx()) {
          assertChildren(reader, root, children, reader::getValue);
        }
      }
    }
  }

  /**
   * Changes the shortest string twice, with a flush between: the page written ahead of the commit is
   * read back for the second change, so under every versioning type the writer holds its records.
   * Then removes a string that the page stores in the general form, which relinks its neighbours. An
   * epoch leaves the two newest document pages open (TXN-701), so two are filled before the flush, next
   * to the changed string, where no string in the general form is relinked.
   */
  private static <W extends NodeTrx & NodeCursor> void changeAndRead(final W writer, final long root,
      final List<Child> children, final Consumer<String> setValue, final Supplier<String> value,
      final Runnable remove, final Supplier<Child> insertBefore) {
    for (final String changed : List.of("changed", "changed again")) {
      assertTrue(writer.moveTo(children.getLast().key()));
      setValue.accept(changed);
      children.set(children.size() - 1, new Child(children.getLast().key(), changed));
      if (changed.equals("changed")) {
        for (int i = 0; i < 2 * Constants.NDP_NODE_COUNT; i++) {
          assertTrue(writer.moveTo(children.getLast().key()));
          children.add(children.size() - 1, insertBefore.get());
        }
        writer.getStorageEngineWriter().asyncFlush();
        writer.getStorageEngineWriter().awaitPendingAsyncFlush();
      }
    }
    assertChildren(writer, root, children, value);

    final Child general = childInGeneralForm(writer, children);
    assertTrue(writer.moveTo(general.key()));
    remove.run();
    children.remove(general);
    assertChildren(writer, root, children, value);
    writer.commit();
  }

  private static void assertChildren(final NodeCursor cursor, final long root, final List<Child> children,
      final Supplier<String> value) {
    final long none = Fixed.NULL_NODE_KEY.getStandardProperty();
    for (int i = 0; i < children.size(); i++) {
      final Child child = children.get(i);
      final long left = i == 0
          ? none
          : children.get(i - 1).key();
      final long right = i == children.size() - 1
          ? none
          : children.get(i + 1).key();
      assertTrue(cursor.moveTo(child.key()), "node " + child.key());
      assertEquals(new Position(root, left, right, child.value()),
          new Position(cursor.getParentKey(), cursor.getLeftSiblingKey(), cursor.getRightSiblingKey(),
              child.value().isEmpty()
                  ? ""
                  : value.get()),
          "node " + child.key());
    }
  }

  /** The test proves nothing without such a record on the page the writer reads: directory kind 0. */
  private static Child childInGeneralForm(final NodeTrx writer, final List<Child> children) {
    final KeyValueLeafPage page =
        writer.getStorageEngineWriter().getModifiedPageForRead(0, IndexType.DOCUMENT, Constants.NULL_ID_INT);
    return children.stream()
                   .filter(child -> child.key() < Constants.NDP_NODE_COUNT
                       && PageLayout.isSlotPopulated(page.getSlottedPage(), (int) child.key())
                       && page.getSlotNodeKindId((int) child.key()) == 0)
                   .findFirst()
                   .orElseThrow();
  }

  /** With a window of 1 every page is stored in full, so the flushed page holds all strings. */
  private static ResourceConfiguration configuration(final VersioningType type) {
    return ResourceConfiguration.newBuilder(RESOURCE)
                                .versioningApproach(type)
                                .maxNumberOfRevisionsToRestore(1)
                                .storeDiffs(false)
                                .build();
  }
}
