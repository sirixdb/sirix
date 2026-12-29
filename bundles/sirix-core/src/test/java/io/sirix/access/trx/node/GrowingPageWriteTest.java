package io.sirix.access.trx.node;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.cache.FrameSlotAllocator;
import io.sirix.index.IndexType;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.PageLayout;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-912: a write takes effect also when one of its changes makes the page of a record grow that
 * it goes on reading. A page that grows moves to a larger frame and gives the former one back, so
 * nothing the write still needs may be read from there. The former frames are wiped here, which
 * makes such a read visible every time and not only when another page has taken the frame.
 */
@Verifies("TXN-912")
final class GrowingPageWriteTest {

  private static final String RESOURCE = "growing-page";

  private static final int PADDING_LENGTH = 400;

  /** Room the texts leave: more than one of them is refused for, and some records long. */
  private static final int ROOM_FOR_RECORDS = 160;

  @TempDir
  Path directory;

  @BeforeEach
  void setUp() {
    FrameSlotAllocator.setPoisonOnReleaseForTesting(true);
  }

  @AfterEach
  void tearDown() {
    FrameSlotAllocator.setPoisonOnReleaseForTesting(false);
    Databases.clearGlobalCaches();
  }

  @ParameterizedTest
  @CsvSource({"true, NONE", "false, NONE", "true, ROLLING", "false, ROLLING"})
  void aJsonMoveKeepsEveryLink(final boolean asFirstChild, final HashType hashes) {
    final Path database = directory.resolve("db");
    Databases.createJsonDatabase(new DatabaseConfiguration(database));
    try (final var db = Databases.openJsonDatabase(database)) {
      db.createResource(ResourceConfiguration.newBuilder(RESOURCE).hashType(hashes).build());
      try (final var session = db.beginResourceSession(RESOURCE)) {
        final Keys keys;
        try (final JsonNodeTrx wtx = session.beginNodeTrx()) {
          keys = build(wtx, new Json());
        }
        try (final JsonNodeTrx wtx = session.beginNodeTrx()) {
          moveInPagesOfEveryFilling(wtx, new Json(), keys, asFirstChild, hashes);
        }
      }
    }
  }

  @ParameterizedTest
  @CsvSource({"true, NONE", "false, NONE", "true, ROLLING", "false, ROLLING"})
  void anXmlMoveKeepsEveryLink(final boolean asFirstChild, final HashType hashes) {
    final Path database = directory.resolve("db");
    Databases.createXmlDatabase(new DatabaseConfiguration(database));
    try (final var db = Databases.openXmlDatabase(database)) {
      db.createResource(ResourceConfiguration.newBuilder(RESOURCE).hashType(hashes).build());
      try (final var session = db.beginResourceSession(RESOURCE)) {
        final Keys keys;
        try (final XmlNodeTrx wtx = session.beginNodeTrx()) {
          keys = build(wtx, new Xml());
        }
        try (final XmlNodeTrx wtx = session.beginNodeTrx()) {
          moveInPagesOfEveryFilling(wtx, new Xml(), keys, asFirstChild, hashes);
        }
      }
    }
  }

  @ParameterizedTest
  @EnumSource(HashType.class)
  void anXmlRenameFindsItsPathClass(final HashType hashes) {
    final Path database = directory.resolve("db");
    Databases.createXmlDatabase(new DatabaseConfiguration(database));
    try (final var db = Databases.openXmlDatabase(database)) {
      db.createResource(ResourceConfiguration.newBuilder(RESOURCE).buildPathSummary(true).hashType(hashes).build());
      try (final var session = db.beginResourceSession(RESOURCE)) {
        final Keys keys;
        try (final XmlNodeTrx wtx = session.beginNodeTrx()) {
          keys = build(wtx, new Xml());
        }
        try (final XmlNodeTrx wtx = session.beginNodeTrx()) {
          final QNm renamed = new QNm("urn:renamed", "p", "renamed");
          inPagesOfEveryFilling(wtx, new Xml(), keys, new long[] {keys.moved()}, hashes, context -> {
            wtx.moveTo(keys.moved());
            final long formerPath = wtx.getPathNodeKey();
            wtx.setName(renamed);
            return () -> {
              wtx.moveTo(keys.moved());
              assertEquals(renamed, wtx.getName(), context);
              assertEquals("p", wtx.getName().getPrefix(), context);
              assertNotEquals(formerPath, wtx.getPathNodeKey(), context);
              assertTrue(wtx.getPathSummary().moveTo(wtx.getPathNodeKey()), context);
              assertEquals(renamed, wtx.getPathSummary().getName(), context);
            };
          });
        }
      }
    }
  }

  /**
   * The children of {@code root} are {@code moved}, {@code right}, {@code padding} and
   * {@code target}. All records but {@code right} and the newest children of {@code target} are in
   * the first page, also {@code text}, which is {@code padding} or a record below it.
   */
  private record Keys(long root, long moved, long right, long padding, long text, long target,
      List<Long> targetChildren) {
  }

  private static <W extends NodeTrx & NodeReadOnlyTrx & NodeCursor> Keys build(final W wtx, final Format<W> format) {
    final long root = format.insertContainerAsFirstChild(wtx);
    final long target = format.insertContainerAsFirstChild(wtx);
    wtx.moveTo(root);
    final long text = format.insertTextAsFirstChild(wtx, "padding");
    wtx.moveTo(root);
    wtx.moveToFirstChild();
    final long padding = wtx.getNodeKey();
    wtx.moveTo(root);
    final long moved = format.insertContainerAsFirstChild(wtx);
    final List<Long> targetChildren = new ArrayList<>();
    for (int i = 0; i < 1_050; i++) {
      wtx.moveTo(target);
      targetChildren.add(0, format.insertContainerAsFirstChild(wtx));
    }
    wtx.moveTo(moved);
    final long right = format.insertContainerAsRightSibling(wtx);
    assertTrue(moved < 1_024 && right >= 1_024, "the moved record and its neighbour are in two pages");
    wtx.commit();
    return new Keys(root, moved, right, padding, text, target, targetChildren);
  }

  private static <W extends NodeTrx & NodeReadOnlyTrx & NodeCursor> void moveInPagesOfEveryFilling(final W wtx,
      final Format<W> format, final Keys keys, final boolean asFirstChild, final HashType hashes) {
    // The oldest child of the target is in the first page.
    final long anchor = asFirstChild
        ? keys.target()
        : keys.targetChildren().getLast();
    final List<Long> expected = new ArrayList<>(keys.targetChildren());
    expected.add(asFirstChild
        ? 0
        : expected.size(), keys.moved());
    inPagesOfEveryFilling(wtx, format, keys, new long[] {keys.moved(), anchor}, hashes, context -> {
      wtx.moveTo(anchor);
      if (asFirstChild) {
        format.moveToFirstChild(wtx, keys.moved());
      } else {
        format.moveToRightSibling(wtx, keys.moved());
      }
      return () -> {
        assertChildren(wtx, keys.root(), List.of(keys.right(), keys.padding(), keys.target()), context);
        assertChildren(wtx, keys.target(), expected, context);
      };
    });
  }

  /**
   * Runs an edit with every room left in the first page, so that the page grows at each of its
   * changes in turn.
   *
   * @param changed records the transaction has changed before the edit, which therefore reads them
   *        from the half of the page that grows
   * @param edit makes the change and returns the checks that follow it
   */
  private static <W extends NodeTrx & NodeReadOnlyTrx & NodeCursor> void inPagesOfEveryFilling(final W wtx,
      final Format<W> format, final Keys keys, final long[] changed, final HashType hashes,
      final Function<String, Runnable> edit) {
    int grown = 0;
    for (int room = 0; room < 400; room += 8) {
      final String context = "with " + room + " bytes left";
      for (final long key : changed) {
        wtx.getStorageEngineWriter().prepareRecordForModification(key, IndexType.DOCUMENT, -1);
      }
      fillFirstPage(wtx, format, keys, room);
      final long capacity = firstPage(wtx).getSlottedPage().byteSize();
      final Runnable checks = edit.apply(context);
      if (firstPage(wtx).getSlottedPage().byteSize() > capacity) {
        grown++;
      }
      checks.run();
      if (hashes == HashType.ROLLING) {
        RollingHashOracle.assertStoredHashesEqualFullRehash(
            key -> wtx.getStorageEngineWriter().getRecord(key, IndexType.DOCUMENT, -1), context);
      }
      wtx.rollback();
    }
    assertTrue(grown > 0, "no edit made the page grow");
  }

  /** Fills the first page until little more than the given room is left. */
  private static <W extends NodeTrx & NodeReadOnlyTrx & NodeCursor> void fillFirstPage(final W wtx,
      final Format<W> format, final Keys keys, final int room) {
    wtx.moveTo(keys.text());
    format.setText(wtx, "x".repeat(PADDING_LENGTH));
    final long capacity = firstPage(wtx).getSlottedPage().byteSize();
    final long before = roomInFirstPage(wtx);
    format.setText(wtx, "y".repeat(PADDING_LENGTH));
    final long size = before - roomInFirstPage(wtx);
    assertTrue(size > PADDING_LENGTH, "a rewrite takes room in the page");
    while (roomInFirstPage(wtx) > 2 * size + room) {
      format.setText(wtx, "x".repeat(PADDING_LENGTH));
    }
    // Two more texts take the rest but for some records, the second one with the length that does.
    final long rest = roomInFirstPage(wtx) - room - ROOM_FOR_RECORDS;
    format.setText(wtx, "y".repeat((int) (rest / 2 - (size - PADDING_LENGTH))));
    final long last = roomInFirstPage(wtx) - room - ROOM_FOR_RECORDS - (size - PADDING_LENGTH);
    format.setText(wtx, "x".repeat((int) last));
    // A text is refused some bytes before the end. The records of the target's middle children take
    // them: preparing one for a change copies it into the half of the page that is written.
    long copied = 0;
    for (int i = 100; roomInFirstPage(wtx) >= room + copied; i++) {
      final long roomBefore = roomInFirstPage(wtx);
      wtx.getStorageEngineWriter()
         .prepareRecordForModification(keys.targetChildren().get(keys.targetChildren().size() - i), IndexType.DOCUMENT,
             -1);
      copied = roomBefore - roomInFirstPage(wtx);
    }
    assertEquals(capacity, firstPage(wtx).getSlottedPage().byteSize(), "the page grew before the move");
  }

  private static KeyValueLeafPage firstPage(final NodeTrx wtx) {
    return wtx.getStorageEngineWriter().getModifiedPageForRead(0, IndexType.DOCUMENT, -1);
  }

  private static long roomInFirstPage(final NodeTrx wtx) {
    final KeyValueLeafPage page = firstPage(wtx);
    return page.getSlottedPage().byteSize() - PageLayout.HEAP_START - PageLayout.getHeapEnd(page.getSlottedPage());
  }

  private static <W extends NodeReadOnlyTrx & NodeCursor> void assertChildren(final W trx, final long parent,
      final List<Long> expected, final String context) {
    final List<Long> children = new ArrayList<>();
    final List<Long> leftSiblings = new ArrayList<>();
    assertTrue(trx.moveTo(parent));
    boolean moved = trx.moveToFirstChild();
    while (moved && children.size() <= expected.size()) {
      children.add(trx.getNodeKey());
      leftSiblings.add(trx.getLeftSiblingKey());
      assertEquals(parent, trx.getParentKey(), "parent of " + trx.getNodeKey() + " " + context);
      moved = trx.moveToRightSibling();
    }
    assertEquals(expected, children, "children of " + parent + " " + context);
    final List<Long> expectedLeft = new ArrayList<>(expected.subList(0, expected.size() - 1));
    expectedLeft.add(0, -1L);
    assertEquals(expectedLeft, leftSiblings, "left siblings below " + parent + " " + context);
  }

  /** The operations the test needs, for each data model. */
  private interface Format<W> {
    long insertContainerAsFirstChild(W wtx);

    long insertContainerAsRightSibling(W wtx);

    long insertTextAsFirstChild(W wtx, String text);

    void setText(W wtx, String text);

    void moveToFirstChild(W wtx, long key);

    void moveToRightSibling(W wtx, long key);
  }

  private static final class Json implements Format<JsonNodeTrx> {
    @Override
    public long insertContainerAsFirstChild(final JsonNodeTrx wtx) {
      return wtx.insertArrayAsFirstChild().getNodeKey();
    }

    @Override
    public long insertContainerAsRightSibling(final JsonNodeTrx wtx) {
      return wtx.insertArrayAsRightSibling().getNodeKey();
    }

    @Override
    public long insertTextAsFirstChild(final JsonNodeTrx wtx, final String text) {
      // A member of an object: its rewrites take room in the page, those of an array element do not.
      wtx.insertObjectAsFirstChild();
      return wtx.insertObjectRecordAsFirstChild("text", new StringValue(text)).getNodeKey();
    }

    @Override
    public void setText(final JsonNodeTrx wtx, final String text) {
      wtx.setStringValue(text);
    }

    @Override
    public void moveToFirstChild(final JsonNodeTrx wtx, final long key) {
      wtx.moveSubtreeToFirstChild(key);
    }

    @Override
    public void moveToRightSibling(final JsonNodeTrx wtx, final long key) {
      wtx.moveSubtreeToRightSibling(key);
    }
  }

  private static final class Xml implements Format<XmlNodeTrx> {
    @Override
    public long insertContainerAsFirstChild(final XmlNodeTrx wtx) {
      return wtx.insertElementAsFirstChild(new QNm("e")).getNodeKey();
    }

    @Override
    public long insertContainerAsRightSibling(final XmlNodeTrx wtx) {
      return wtx.insertElementAsRightSibling(new QNm("e")).getNodeKey();
    }

    @Override
    public long insertTextAsFirstChild(final XmlNodeTrx wtx, final String text) {
      return wtx.insertCommentAsFirstChild(text).getNodeKey();
    }

    @Override
    public void setText(final XmlNodeTrx wtx, final String text) {
      wtx.setValue(text);
    }

    @Override
    public void moveToFirstChild(final XmlNodeTrx wtx, final long key) {
      wtx.moveSubtreeToFirstChild(key);
    }

    @Override
    public void moveToRightSibling(final XmlNodeTrx wtx, final long key) {
      wtx.moveSubtreeToRightSibling(key);
    }
  }
}
