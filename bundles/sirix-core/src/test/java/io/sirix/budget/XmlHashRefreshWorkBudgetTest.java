package io.sirix.budget;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AbstractNodeHashing;
import io.sirix.access.trx.node.AbstractNodeTrxImpl;
import io.sirix.access.trx.node.HashType;
import io.sirix.access.trx.node.RollingHashOracle;
import io.sirix.api.StorageEngineWriter;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.index.IndexType;
import io.sirix.io.StorageType;
import io.sirix.node.BytesOut;
import io.sirix.node.NodeKind;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.node.interfaces.FlyweightNode;
import io.sirix.node.interfaces.StructNode;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import it.unimi.dsi.fastutil.longs.Long2LongOpenHashMap;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-910: the hash maintenance of a move that removes no record reads every record through the
 * write path, which creates no record view, prepares each record of the two paths below the lowest
 * common ancestor of the old and the new parent once for the capture and once for the finish,
 * touches no record above that ancestor beyond the capture's overshoot and one carry walk, and
 * computes an own hash only for a record whose hashed fields the move changes. A rename writes each
 * ancestor of the renamed record once. TXN-912: a record that no change moved out of its page is
 * not stored a second time. TXN-909 clause 3: a value record is read once for its contribution and
 * never persisted for a hash it does not store, for short and overflow values alike.
 */
@Isolated
final class XmlHashRefreshWorkBudgetTest {
  @TempDir
  Path directory;

  @ParameterizedTest
  @CsvSource({"insert", "remove", "import"})
  void structuralChangesCarryOncePerAncestor(final String operation) throws Exception {
    final Path path = directory.resolve("carry");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (final var database = Databases.openXmlDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("resource")
                                                   .storageType(StorageType.FILE_CHANNEL)
                                                   .hashType(HashType.ROLLING)
                                                   .build());
      try (final var session = database.beginResourceSession("resource"); final var writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader("<root><p><a/><b/></p></root>"),
            XmlNodeTrx.Commit.No);
        final long root = writer.getNodeKey();
        assertTrue(writer.moveToFirstChild());
        final long parent = writer.getNodeKey();
        if (operation.equals("remove")) {
          assertTrue(writer.moveToFirstChild());
        }
        try (final HashWrites writes = new HashWrites(writer, parent)) {
          final var total = WorkCounter.alwaysOn("ancestorPreparations", "one preparation for the hash carry",
              () -> writes.preparationsOf(parent, root, 0));
          final var maximum = WorkCounter.alwaysOn("mostPreparations", "most preparations of any ancestor",
              () -> writes.mostPreparationsOf(parent, root, 0));
          WorkCapture.of(total, maximum).run(() -> {
            switch (operation) {
              case "insert" -> writer.insertElementAsFirstChild(new QNm("new"));
              case "remove" -> writer.remove();
              case "import" -> writer.insertSubtreeAsFirstChild(
                  XmlShredder.createStringReader(
                      "<!--leading--><tree>" + "<d>".repeat(32) + "value" + "</d>".repeat(32) + "</tree>"),
                  XmlNodeTrx.Commit.No);
              default -> throw new AssertionError(operation);
            }
          })
                     .assertExactly(total, 3, "the parent, root element and document each receive the aggregate")
                     .assertExactly(maximum, 1,
                         "the whole operation shares one carry even for multiple imported roots");
        }
        writer.commit();
      }
    }
  }

  @ParameterizedTest
  @CsvSource({"first,0,<a>moved</a>", "right,0,<a>moved</a>", "left,0,<a>moved</a>", "first,6,<a>moved</a>",
      "right,6,<a>moved</a>", "left,6,<a>moved</a>", "first,0,<!--moved-->", "right,0,<!--moved-->",
      "left,0,<!--moved-->"})
  void boundaryAndParentChangesShareOneRefresh(final String position, final int containersAbove, final String movedXml)
      throws Exception {
    final Path path = directory.resolve("xml");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (final var database = Databases.openXmlDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("resource")
                                                   .storageType(StorageType.FILE_CHANNEL)
                                                   .hashType(HashType.ROLLING)
                                                   .build());
      try (final var session = database.beginResourceSession("resource"); final var writer = session.beginNodeTrx()) {
        // The containers lie above the common ancestor of the two parents: the move must not read them.
        writer.insertSubtreeAsFirstChild(
            XmlShredder.createStringReader("<root>" + "<d>".repeat(containersAbove) + "<p>" + movedXml
                + "<!--boundary--></p><q><!--target--></q>" + "</d>".repeat(containersAbove) + "</root>"),
            XmlNodeTrx.Commit.No);
        writer.moveToDocumentRoot();
        assertTrue(writer.moveToFirstChild());
        for (int i = 0; i < containersAbove; i++) {
          assertTrue(writer.moveToFirstChild());
        }
        assertTrue(writer.moveToFirstChild());
        final long parent = writer.getNodeKey();
        assertTrue(writer.moveToFirstChild());
        final long moved = writer.getNodeKey();
        assertTrue(writer.moveTo(parent));
        assertTrue(writer.moveToRightSibling());
        final long target = writer.getNodeKey();
        if (!position.equals("first")) {
          assertTrue(writer.moveToFirstChild());
        }
        // The move itself reads the moved record once and, for each of its two index notifications, the
        // parent of the value in the moved subtree. The hash maintenance reads through the write path,
        // which binds the engine's reusable record: a read of its own would create a record view.
        try (final HashWrites writes = new HashWrites(writer, parent)) {
          final var work = WorkCounter.alwaysOn("sourceParentHashWrites",
              "one preparation of the source parent's hash record", writes::parentPreparations);
          final var reads = WorkCounter.alwaysOn("moveRecordReads",
              "one document record read through a writer of the transaction during a move", writes::reads);
          WorkCapture.of(work, reads).run(() -> {
            switch (position) {
              case "first" -> writer.moveSubtreeToFirstChild(moved);
              case "right" -> writer.moveSubtreeToRightSibling(moved);
              case "left" -> writer.moveSubtreeToLeftSibling(moved);
              default -> throw new AssertionError(position);
            }
          })
                     .assertExactly(work, 2,
                         "the source parent is prepared once to capture its own hash and once to replace it together"
                             + " with what the moved subtree and the changed boundary contributed")
                     .assertExactly(reads, 3,
                         "the hash maintenance must add no record read to the move's own three, whatever the position,"
                             + " the moved kind or the depth of the two parents");
        }
        assertTrue(writer.moveTo(parent));
        assertEquals(1, writer.getChildCount());
        assertTrue(writer.moveToFirstChild());
        assertEquals("boundary", writer.getValue());
        assertTrue(writer.moveTo(target));
        assertEquals(2, writer.getChildCount());
        assertTrue(writer.moveToFirstChild());
        if (position.equals("right")) {
          assertTrue(writer.moveToRightSibling());
        }
        assertEquals(moved, writer.getNodeKey());
        writer.commit();
      }
    }
  }

  /**
   * The former and the new parent lie at different depths below their common ancestor, in both
   * directions. The capture walks both paths in turn, so the shorter one runs past the ancestor by
   * the difference of the two lengths and prepares those records once, for their parent keys alone;
   * the finish walks each path below the ancestor once and leaves the ancestor and every record above
   * it to exactly one carry walk.
   *
   * <p>
   * The own hashes it computes follow from the fields the move changes: the capture takes one for the
   * moved record, the two parents and the two records that get a new left sibling (5); the finish one
   * for each of those again (5) and two for each of the two records between a parent and the
   * ancestor, whose descendant count it changes itself (4). The ancestor and the records above it
   * keep every hashed field, so they receive none, in either direction.
   */
  @ParameterizedTest
  @CsvSource({"deepSource,1", "deepTarget,2"})
  void unequalPathsPrepareTheSharedPathOnce(final String direction, final int overshoot) throws Exception {
    final Path path = directory.resolve("unequal");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (final var database = Databases.openXmlDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("resource")
                                                   .storageType(StorageType.FILE_CHANNEL)
                                                   .hashType(HashType.ROLLING)
                                                   .build());
      try (final var session = database.beginResourceSession("resource"); final var writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(
            XmlShredder.createStringReader("<root><u><c><x><y><p><a>moved</a><!--boundary--></p></y></x>"
                + "<q><b>other</b><!--target--></q></c></u></root>"),
            XmlNodeTrx.Commit.No);
        writer.moveToDocumentRoot();
        final long documentRoot = writer.getNodeKey();
        assertTrue(writer.moveToFirstChild());
        final long root = writer.getNodeKey();
        assertTrue(writer.moveToFirstChild());
        final long aboveAncestor = writer.getNodeKey();
        assertTrue(writer.moveToFirstChild());
        final long commonAncestor = writer.getNodeKey();
        assertTrue(writer.moveToFirstChild());
        final long x = writer.getNodeKey();
        assertTrue(writer.moveToFirstChild());
        final long y = writer.getNodeKey();
        assertTrue(writer.moveToFirstChild());
        final long deepParent = writer.getNodeKey();
        assertTrue(writer.moveToFirstChild());
        final long deepChild = writer.getNodeKey();
        assertTrue(writer.moveTo(x));
        assertTrue(writer.moveToRightSibling());
        final long shallowParent = writer.getNodeKey();
        assertTrue(writer.moveToFirstChild());
        final long shallowChild = writer.getNodeKey();

        final boolean sourceIsDeep = direction.equals("deepSource");
        final long movedKey = sourceIsDeep
            ? deepChild
            : shallowChild;
        final long anchorKey = sourceIsDeep
            ? shallowParent
            : deepParent;
        assertTrue(writer.moveTo(anchorKey));

        try (final HashWrites writes = new HashWrites(writer, commonAncestor)) {
          final var ancestorPreparations = WorkCounter.alwaysOn("commonAncestorHashPreparations",
              "one preparation of the common ancestor for hash maintenance",
              () -> writes.preparationsOf(commonAncestor));
          final var abovePreparations = WorkCounter.alwaysOn("aboveAncestorHashPreparations",
              "one preparation of a record above the common ancestor for hash maintenance",
              () -> writes.preparationsOf(aboveAncestor, root, documentRoot));
          final var aboveMostPreparations = WorkCounter.alwaysOn("aboveAncestorMostHashPreparations",
              "the most preparations one record above the common ancestor took",
              () -> writes.mostPreparationsOf(aboveAncestor, root, documentRoot));
          final var pathPreparations = WorkCounter.alwaysOn("pathHashPreparations",
              "one preparation of a path record below the common ancestor for hash maintenance",
              () -> writes.preparationsOf(deepParent, y, x, shallowParent));
          final var aboveReads =
              WorkCounter.alwaysOn("aboveAncestorRecordReads", "one document record read above the common ancestor",
                  () -> writes.readsOf(aboveAncestor, root, documentRoot));
          final var ownHashes = WorkCounter.alwaysOn("ownHashComputations",
              "one own hash computed for the move's hash maintenance", writes::ownHashComputations);
          WorkCapture.of(ancestorPreparations, abovePreparations, aboveMostPreparations, pathPreparations, aboveReads,
              ownHashes)
                     .run(() -> writer.moveSubtreeToFirstChild(movedKey))
                     .assertExactly(ancestorPreparations, 2,
                         "the common ancestor is prepared once by the capture's path walk and once by the finish")
                     .assertExactly(abovePreparations, 3 + overshoot,
                         "each of the three records above the common ancestor takes one carry walk, and the"
                             + " capture's overshoot one preparation more")
                     .assertExactly(aboveMostPreparations, 2,
                         "no record above the common ancestor is prepared by a second carry walk")
                     .assertExactly(pathPreparations, 8,
                         "each of the four path records is prepared once by the capture and once by its path's walk")
                     .assertExactly(aboveReads, 0, "the hash maintenance reads through the write path alone")
                     .assertExactly(ownHashes, 14,
                         "an own hash is computed only for a record whose hashed fields the move changes: none for"
                             + " the common ancestor, the overshoot or any record above");
        }

        assertTrue(writer.moveTo(anchorKey));
        assertEquals(3, writer.getChildCount());
        assertTrue(writer.moveToFirstChild());
        assertEquals(movedKey, writer.getNodeKey());
        writer.commit();
      }
    }
  }

  /**
   * One parent lies on the other's path, so their lowest common ancestor is that parent itself: the
   * move leaves one path below the ancestor empty and starts the other at the ancestor. The ancestor
   * must still wait for the carry of the path below it, so that it and every record above it are
   * prepared by one carry walk rather than twice.
   */
  @ParameterizedTest
  @CsvSource({"newParentBelow,2", "formerParentBelow,1"})
  void aParentThatIsTheCommonAncestorIsPreparedOnce(final String direction, final int overshoot) throws Exception {
    final Path path = directory.resolve("nested");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (final var database = Databases.openXmlDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("resource")
                                                   .storageType(StorageType.FILE_CHANNEL)
                                                   .hashType(HashType.ROLLING)
                                                   .build());
      try (final var session = database.beginResourceSession("resource"); final var writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(
            XmlShredder.createStringReader("<root><u><p><a>moved</a><s><t><!--target--></t></s></p></u></root>"),
            XmlNodeTrx.Commit.No);
        writer.moveToDocumentRoot();
        final long documentRoot = writer.getNodeKey();
        assertTrue(writer.moveToFirstChild());
        final long root = writer.getNodeKey();
        assertTrue(writer.moveToFirstChild());
        final long aboveAncestor = writer.getNodeKey();
        assertTrue(writer.moveToFirstChild());
        final long commonAncestor = writer.getNodeKey();
        assertTrue(writer.moveToFirstChild());
        final long topChild = writer.getNodeKey();
        assertTrue(writer.moveToRightSibling());
        assertTrue(writer.moveToFirstChild());
        final long deepestParent = writer.getNodeKey();
        assertTrue(writer.moveToFirstChild());
        final long deepestChild = writer.getNodeKey();

        // The new parent below the ancestor moves the top child down; the former parent below it
        // moves the deepest child up to the ancestor.
        final boolean newParentBelow = direction.equals("newParentBelow");
        final long movedKey = newParentBelow
            ? topChild
            : deepestChild;
        final long anchorKey = newParentBelow
            ? deepestParent
            : commonAncestor;
        assertTrue(writer.moveTo(anchorKey));

        try (final HashWrites writes = new HashWrites(writer, commonAncestor)) {
          final var ancestorPreparations = WorkCounter.alwaysOn("commonAncestorHashPreparations",
              "one preparation of the common ancestor for hash maintenance",
              () -> writes.preparationsOf(commonAncestor));
          final var abovePreparations = WorkCounter.alwaysOn("aboveAncestorHashPreparations",
              "one preparation of a record above the common ancestor for hash maintenance",
              () -> writes.preparationsOf(aboveAncestor, root, documentRoot));
          final var aboveMostPreparations = WorkCounter.alwaysOn("aboveAncestorMostHashPreparations",
              "the most preparations one record above the common ancestor took",
              () -> writes.mostPreparationsOf(aboveAncestor, root, documentRoot));
          final var aboveReads =
              WorkCounter.alwaysOn("aboveAncestorRecordReads", "one document record read above the common ancestor",
                  () -> writes.readsOf(aboveAncestor, root, documentRoot));
          WorkCapture.of(ancestorPreparations, abovePreparations, aboveMostPreparations, aboveReads)
                     .run(() -> writer.moveSubtreeToFirstChild(movedKey))
                     .assertExactly(ancestorPreparations, 2,
                         "the common ancestor is prepared once by the capture and once by the finish, also when it"
                             + " is one of the two parents")
                     .assertExactly(abovePreparations, 3 + overshoot,
                         "each of the three records above the common ancestor takes one carry walk, and the"
                             + " capture's overshoot one preparation more")
                     .assertExactly(aboveMostPreparations, 2,
                         "no record above the common ancestor is prepared by a second carry walk")
                     .assertExactly(aboveReads, 0, "the hash maintenance reads through the write path alone");
        }

        assertTrue(writer.moveTo(anchorKey));
        assertTrue(writer.moveToFirstChild());
        assertEquals(movedKey, writer.getNodeKey());
        assertTrue(writer.moveTo(commonAncestor));
        assertEquals(newParentBelow
            ? 1
            : 3, writer.getChildCount());
        assertTrue(writer.moveTo(deepestParent));
        assertEquals(newParentBelow
            ? 2
            : 0, writer.getChildCount());
        writer.commit();
      }
    }
  }

  @ParameterizedTest
  @CsvSource({"TEXT,8", "TEXT,8192", "COMMENT,8", "COMMENT,8192", "PROCESSING_INSTRUCTION,8",
      "PROCESSING_INSTRUCTION,8192", "ATTRIBUTE,8", "ATTRIBUTE,8192"})
  void valueUpdatesAndRemovalsDoNotPersistLeafHashes(final NodeKind kind, final int length) throws Exception {
    final Path path = directory.resolve("leaf");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (final var database = Databases.openXmlDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("resource")
                                                   .storageType(StorageType.FILE_CHANNEL)
                                                   .hashType(HashType.ROLLING)
                                                   .useTextCompression(false)
                                                   .build());
      try (final var session = database.beginResourceSession("resource"); final var writer = session.beginNodeTrx()) {
        writer.insertElementAsFirstChild(new QNm("root"));
        final long parent = writer.getNodeKey();
        final long parentHash = writer.getHash();
        writer.moveToDocumentRoot();
        final long documentHash = writer.getHash();
        assertTrue(writer.moveTo(parent));
        final String value = "x".repeat(length);
        switch (kind) {
          case TEXT -> writer.insertTextAsFirstChild(value);
          case COMMENT -> writer.insertCommentAsFirstChild(value);
          case PROCESSING_INSTRUCTION -> writer.insertPIAsFirstChild("target", value);
          case ATTRIBUTE -> writer.insertAttribute(new QNm("attribute"), value);
          default -> throw new AssertionError(kind);
        }
        final long leaf = writer.getNodeKey();
        try (final HashWrites writes = new HashWrites(writer, leaf)) {
          final var preparations = WorkCounter.alwaysOn("leafHashPreparations",
              "one leaf prepared for hash maintenance", writes::parentPreparations);
          final var persists =
              WorkCounter.alwaysOn("leafHashWrites", "one leaf persisted for hash maintenance", writes::persists);
          WorkCapture.of(preparations, persists)
                     .run(() -> writer.setValue("y".repeat(length)))
                     .assertExactly(preparations, 1, "updating a leaf reads its new contribution once")
                     .assertExactly(persists, 0, "a leaf has no stored hash to update");
        }
        try (final HashWrites writes = new HashWrites(writer, leaf)) {
          final var preparations = WorkCounter.alwaysOn("leafHashPreparations",
              "one leaf prepared for hash maintenance", writes::parentPreparations);
          final var persists =
              WorkCounter.alwaysOn("leafHashWrites", "one leaf persisted for hash maintenance", writes::persists);
          WorkCapture.of(preparations, persists)
                     .run(writer::remove)
                     .assertExactly(preparations, 1, "removing a leaf reads its contribution once")
                     .assertExactly(persists, 0, "a leaf has no stored hash to clear");
        }
        assertTrue(writer.moveTo(parent));
        assertEquals(parentHash, writer.getHash(), "removal restores the parent's pre-insert contribution");
        writer.moveToDocumentRoot();
        assertEquals(documentHash, writer.getHash(), "removal restores every ancestor contribution");
        writer.commit();
      }
    }
  }

  /**
   * TXN-912 asks that what a move, an insert or an import changes on an ancestor is stored. A record
   * that stays where it is, in its page or outside it, has that already: the change is made in place.
   * Storing it again is work for a change that moved it out of its page, and there is none here. The
   * changed hash of every ancestor still has to reach the store: the committed revision, opened
   * again, holds the hashes of the transaction, and they equal a full rehash of its records.
   */
  @Verifies("TXN-912")
  @ParameterizedTest
  @CsvSource({"move,false", "move,true", "insert,false", "insert,true", "import,false", "import,true"})
  void anAncestorThatStaysWhereItIsIsNotStoredAgain(final String operation, final boolean outsideItsPage)
      throws Exception {
    final Path path = directory.resolve("ancestor");
    final long[] ancestors;
    final long[] changed;
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (final var database = Databases.openXmlDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("resource")
                                                   .storageType(StorageType.FILE_CHANNEL)
                                                   .hashType(HashType.ROLLING)
                                                   .build());
      try (final var session = database.beginResourceSession("resource"); final var writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader("<root><p><a/><b/></p><q/></root>"),
            XmlNodeTrx.Commit.No);
        final long root = writer.getNodeKey();
        assertTrue(writer.moveToFirstChild());
        final long parent = writer.getNodeKey();
        if (outsideItsPage) {
          keepOutsideItsPage(writer);
        }
        assertEquals(outsideItsPage, isOutsideItsPage(writer, parent));
        assertTrue(writer.moveToFirstChild());
        final long child = writer.getNodeKey();
        assertTrue(writer.moveTo(parent));
        if (operation.equals("move")) {
          assertTrue(writer.moveToRightSibling());
        }
        final long former = descendantCount(writer, parent);
        ancestors = new long[] {parent, root, 0};
        final long[] formerHashes = hashes(writer, ancestors);
        try (final HashWrites writes = new HashWrites(writer, parent)) {
          final var stores = WorkCounter.alwaysOn("ancestorStores", "one ancestor stored again by the hash maintenance",
              writes::persists);
          WorkCapture.of(stores).run(() -> {
            switch (operation) {
              case "move" -> writer.moveSubtreeToFirstChild(child);
              case "insert" -> writer.insertElementAsFirstChild(new QNm("new"));
              case "import" ->
                writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader("<new/>"), XmlNodeTrx.Commit.No);
              default -> throw new AssertionError(operation);
            }
          }).assertExactly(stores, 0, "its changes were made in place");
        }
        assertEquals(outsideItsPage, isOutsideItsPage(writer, parent));
        assertEquals(former + (operation.equals("move")
            ? -1
            : 1), descendantCount(writer, parent));
        changed = hashes(writer, ancestors);
        for (int i = 0; i < ancestors.length; i++) {
          assertNotEquals(formerHashes[i], changed[i], "the change must alter the hash of ancestor " + ancestors[i]);
        }
        writer.commit();
      }
    }
    try (final var database = Databases.openXmlDatabase(path);
        final var session = database.beginResourceSession("resource");
        final var reader = session.beginNodeReadOnlyTrx()) {
      assertArrayEquals(changed, hashes(reader, ancestors), "the changed hashes must be in the committed revision");
      RollingHashOracle.assertStoredHashesEqualFullRehash(
          key -> reader.getStorageEngineReader().getRecord(key, IndexType.DOCUMENT, -1), operation);
    }
  }

  /**
   * The other half of a rename that TXN-912 asks for: the new name keys of a record outside its page
   * are set on the stored record itself, so the rename stores it once, after its last change, which
   * is its path class.
   */
  @Verifies("TXN-912")
  @Test
  void aRenameStoresARecordOutsideItsPageOnce() throws Exception {
    final Path path = directory.resolve("outside");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (final var database = Databases.openXmlDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("resource")
                                                   .storageType(StorageType.FILE_CHANNEL)
                                                   .hashType(HashType.ROLLING)
                                                   .build());
      final QNm name = new QNm("urn:other", "p", "other");
      final long renamed;
      try (final var session = database.beginResourceSession("resource"); final var writer = session.beginNodeTrx()) {
        writer.insertElementAsFirstChild(new QNm("root"));
        renamed = writer.getNodeKey();
        keepOutsideItsPage(writer);
        assertTrue(isOutsideItsPage(writer, renamed));
        try (final HashWrites writes = new HashWrites(writer, renamed)) {
          final var stores = WorkCounter.alwaysOn("renamedRecordStores", "one time the renamed record is stored",
              writes::transactionPersists);
          WorkCapture.of(stores).run(() -> writer.setName(name)).assertExactly(stores, 1, "after its last change");
        }
        assertEquals(name, writer.getName());
        writer.commit();
      }
      try (final var session = database.beginResourceSession("resource");
          final var reader = session.beginNodeReadOnlyTrx()) {
        assertTrue(reader.moveTo(renamed));
        assertEquals(name, reader.getName());
        assertEquals("p", reader.getName().getPrefix());
      }
    }
  }

  /** TXN-912: disabled hash maintenance has no own-hash work, while names still persist. */
  @Verifies("TXN-912")
  @Test
  void aRenameWithoutHashesComputesNoHash() throws Exception {
    final Path path = directory.resolve("no-hashes");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (final var database = Databases.openXmlDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("resource")
                                                   .storageType(StorageType.FILE_CHANNEL)
                                                   .hashType(HashType.NONE)
                                                   .build());
      final QNm name = new QNm("urn:renamed", "p", "renamed");
      final long renamed;
      try (final var session = database.beginResourceSession("resource"); final var writer = session.beginNodeTrx()) {
        writer.insertElementAsFirstChild(new QNm("root"));
        renamed = writer.getNodeKey();
        writer.commit();
        final Field field = writer.getClass().getDeclaredField("bytes");
        field.setAccessible(true);
        final BytesOut<?> original = (BytesOut<?>) field.get(writer);
        final long[] computations = {0};
        final BytesOut<?> counting = (BytesOut<?>) Proxy.newProxyInstance(BytesOut.class.getClassLoader(),
            new Class<?>[] {BytesOut.class}, (proxy, method, arguments) -> {
              if (method.getName().equals("hashDirect")) {
                computations[0]++;
              }
              try {
                return method.invoke(original, arguments);
              } catch (final InvocationTargetException failure) {
                throw failure.getCause();
              }
            });
        final var hashes =
            WorkCounter.alwaysOn("disabledRenameOwnHashes", "one own-hash computation", () -> computations[0]);
        field.set(writer, counting);
        try {
          WorkCapture.of(hashes)
                     .run(() -> writer.setName(name))
                     .assertExactly(hashes, 0, "disabled hashing has no hash state to maintain");
        } finally {
          field.set(writer, original);
        }
        assertEquals(name, writer.getName());
        writer.commit();
      }
      try (final var session = database.beginResourceSession("resource");
          final var reader = session.beginNodeReadOnlyTrx()) {
        assertTrue(reader.moveTo(renamed));
        assertEquals(name, reader.getName());
      }
    }
  }

  /** Gives the element at the cursor more attributes than fit into a record of a page. */
  private static void keepOutsideItsPage(final XmlNodeTrx writer) {
    final long element = writer.getNodeKey();
    for (int i = 0; i < 700; i++) {
      writer.insertAttribute(new QNm("a" + i), "");
      assertTrue(writer.moveTo(element));
    }
  }

  private static boolean isOutsideItsPage(final XmlNodeTrx writer, final long key) {
    return writer.getStorageEngineWriter()
                 .prepareRecordForModification(key, IndexType.DOCUMENT, -1) instanceof FlyweightNode record
        && record.getOwnerPage() == null;
  }

  private static long[] hashes(final XmlNodeReadOnlyTrx trx, final long[] keys) {
    final long cursor = trx.getNodeKey();
    final long[] hashes = new long[keys.length];
    for (int i = 0; i < keys.length; i++) {
      assertTrue(trx.moveTo(keys[i]));
      hashes[i] = trx.getHash();
    }
    assertTrue(trx.moveTo(cursor));
    return hashes;
  }

  private static long descendantCount(final XmlNodeTrx writer, final long key) {
    final StructNode record = writer.getStorageEngineWriter().prepareRecordForModification(key, IndexType.DOCUMENT, -1);
    return record.getDescendantCount();
  }

  /**
   * TXN-910 clause 7: a rename changes the own hash of the renamed record alone, so each of its
   * ancestors takes the replacement in one write, no ancestor's own hash is computed and none is read
   * a second way. A second preparation or a read per ancestor is what the timed comparison showed as
   * a slower hashed rename.
   */
  @Test
  void aRenameWritesEachAncestorOnce() throws Exception {
    final Path path = directory.resolve("rename");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (final var database = Databases.openXmlDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("resource")
                                                   .storageType(StorageType.FILE_CHANNEL)
                                                   .hashType(HashType.ROLLING)
                                                   .build());
      try (final var session = database.beginResourceSession("resource"); final var writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(
            XmlShredder.createStringReader("<root><u><p><renamed><child>text</child></renamed><s/></p></u></root>"),
            XmlNodeTrx.Commit.No);
        writer.moveToDocumentRoot();
        final long documentRoot = writer.getNodeKey();
        final long documentHash = writer.getHash();
        assertTrue(writer.moveToFirstChild());
        final long root = writer.getNodeKey();
        assertTrue(writer.moveToFirstChild());
        final long grandparent = writer.getNodeKey();
        assertTrue(writer.moveToFirstChild());
        final long parent = writer.getNodeKey();
        assertTrue(writer.moveToFirstChild());
        final long renamed = writer.getNodeKey();

        try (final HashWrites writes = new HashWrites(writer, parent)) {
          final var ancestorPreparations = WorkCounter.alwaysOn("renameAncestorHashPreparations",
              "one preparation of an ancestor of the renamed record for hash maintenance",
              () -> writes.preparationsOf(parent, grandparent, root, documentRoot));
          final var mostPreparations = WorkCounter.alwaysOn("renameAncestorMostHashPreparations",
              "the most preparations one ancestor of the renamed record took",
              () -> writes.mostPreparationsOf(parent, grandparent, root, documentRoot));
          final var ancestorReads = WorkCounter.alwaysOn("renameAncestorRecordReads",
              "one document record read of an ancestor", () -> writes.readsOf(parent, grandparent, root, documentRoot));
          final var ownHashes = WorkCounter.alwaysOn("renameOwnHashComputations",
              "one own-hash computation of the hash maintenance", writes::ownHashComputations);
          WorkCapture.of(ancestorPreparations, mostPreparations, ancestorReads, ownHashes)
                     .run(() -> writer.setName(new QNm("other")))
                     .assertExactly(ancestorPreparations, 4, "each of the four ancestors is written once")
                     .assertExactly(mostPreparations, 1, "no ancestor is prepared a second time")
                     .assertExactly(ancestorReads, 0, "an ancestor is written, not read as well")
                     .assertExactly(ownHashes, 1,
                         "the maintenance computes the renamed record's present own hash and no ancestor's");
        }

        assertEquals(renamed, writer.getNodeKey());
        assertEquals(new QNm("other"), writer.getName());
        writer.moveToDocumentRoot();
        assertNotEquals(documentHash, writer.getHash(), "the rename reaches the document root's hash");
        writer.commit();
      }
    }
  }

  /**
   * Counts the document-record work of hash maintenance. Reads are counted through the hashing's
   * writer and the transaction's own, which reads records for the capture itself; preparations and
   * persists are counted through the hashing's writer, so they stay the hash maintenance's own work
   * rather than the pointer surgery's, whose persists are counted apart. Own hashes are counted
   * through the buffer the hashing computes them into: every {@code computeHash} of a record ends in
   * one {@code hashDirect} call on it.
   */
  private static final class HashWrites implements AutoCloseable {
    private final Object hashing;
    private final XmlNodeTrx transaction;
    private final Field hashingWriterField;
    private final Field transactionWriterField;
    private final Field hashingBytesField;
    private final StorageEngineWriter original;
    private final BytesOut<?> originalBytes;
    private final Long2LongOpenHashMap preparationsByKey = new Long2LongOpenHashMap();
    private final Long2LongOpenHashMap readsByKey = new Long2LongOpenHashMap();
    private final long watched;
    private long parentPreparations;
    private long persists;
    private long transactionPersists;
    private long reads;
    private long ownHashComputations;

    private HashWrites(final XmlNodeTrx transaction, final long watched) throws ReflectiveOperationException {
      this.transaction = transaction;
      this.watched = watched;
      final Field hashingField = AbstractNodeTrxImpl.class.getDeclaredField("nodeHashing");
      hashingField.setAccessible(true);
      hashing = hashingField.get(transaction);
      hashingWriterField = AbstractNodeHashing.class.getDeclaredField("storageEngineWriter");
      hashingWriterField.setAccessible(true);
      original = (StorageEngineWriter) hashingWriterField.get(hashing);
      transactionWriterField = AbstractNodeTrxImpl.class.getDeclaredField("storageEngineWriter");
      transactionWriterField.setAccessible(true);
      hashingBytesField = AbstractNodeHashing.class.getDeclaredField("bytes");
      hashingBytesField.setAccessible(true);
      originalBytes = (BytesOut<?>) hashingBytesField.get(hashing);
      hashingWriterField.set(hashing, counting(true));
      transactionWriterField.set(transaction, counting(false));
      hashingBytesField.set(hashing, countingBytes(originalBytes));
    }

    private BytesOut<?> countingBytes(final BytesOut<?> delegate) {
      return (BytesOut<?>) Proxy.newProxyInstance(BytesOut.class.getClassLoader(), new Class<?>[] {BytesOut.class},
          (proxy, method, arguments) -> {
            if (method.getName().equals("hashDirect")) {
              ownHashComputations++;
            }
            try {
              return method.invoke(delegate, arguments);
            } catch (final InvocationTargetException failure) {
              throw failure.getCause();
            }
          });
    }

    private StorageEngineWriter counting(final boolean hashMaintenance) {
      return (StorageEngineWriter) Proxy.newProxyInstance(StorageEngineWriter.class.getClassLoader(),
          new Class<?>[] {StorageEngineWriter.class}, (proxy, method, arguments) -> {
            if (method.getName().equals("getRecord") && arguments[1] == IndexType.DOCUMENT) {
              reads++;
              readsByKey.addTo((long) arguments[0], 1L);
            } else if (hashMaintenance && method.getName().equals("prepareRecordForModification")
                && arguments[1] == IndexType.DOCUMENT) {
              preparationsByKey.addTo((long) arguments[0], 1L);
              if ((long) arguments[0] == watched) {
                parentPreparations++;
              }
            } else if (method.getName().equals("persistRecord") && arguments[1] == IndexType.DOCUMENT
                && ((DataRecord) arguments[0]).getNodeKey() == watched) {
              if (hashMaintenance) {
                persists++;
              } else {
                transactionPersists++;
              }
            }
            try {
              return method.invoke(original, arguments);
            } catch (final InvocationTargetException failure) {
              throw failure.getCause();
            }
          });
    }

    private long parentPreparations() {
      return parentPreparations;
    }

    private long persists() {
      return persists;
    }

    private long transactionPersists() {
      return transactionPersists;
    }

    private long reads() {
      return reads;
    }

    private long ownHashComputations() {
      return ownHashComputations;
    }

    private long preparationsOf(final long... keys) {
      long total = 0;
      for (final long key : keys) {
        total += preparationsByKey.get(key);
      }
      return total;
    }

    private long mostPreparationsOf(final long... keys) {
      long most = 0;
      for (final long key : keys) {
        most = Math.max(most, preparationsByKey.get(key));
      }
      return most;
    }

    private long readsOf(final long... keys) {
      long total = 0;
      for (final long key : keys) {
        total += readsByKey.get(key);
      }
      return total;
    }

    @Override
    public void close() throws IllegalAccessException {
      hashingWriterField.set(hashing, original);
      transactionWriterField.set(transaction, original);
      hashingBytesField.set(hashing, originalBytes);
    }
  }
}
