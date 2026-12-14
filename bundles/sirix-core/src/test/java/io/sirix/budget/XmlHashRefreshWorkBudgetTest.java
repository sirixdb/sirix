package io.sirix.budget;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AbstractNodeHashing;
import io.sirix.access.trx.node.AbstractNodeTrxImpl;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.StorageEngineWriter;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.index.IndexType;
import io.sirix.io.StorageType;
import io.sirix.node.BytesOut;
import io.sirix.node.NodeKind;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.service.xml.shredder.XmlShredder;
import it.unimi.dsi.fastutil.longs.Long2LongOpenHashMap;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-910: a changed boundary and its parent's own hash share the same ancestor refresh, a move
 * reads no record above the lowest common ancestor of the old and the new parent beyond the
 * capture's overshoot, and the shared path from that ancestor to the document root is prepared by
 * one carry walk even when the two paths differ in length. TXN-909 clause 3: a value record is read
 * once for its contribution and never persisted for a hash it does not store, for short and
 * overflow values alike.
 */
@Isolated
final class XmlHashRefreshWorkBudgetTest {
  @TempDir
  Path directory;

  @ParameterizedTest
  @CsvSource({"first,0,<a>moved</a>,15", "right,0,<a>moved</a>,13", "left,0,<a>moved</a>,15", "first,6,<a>moved</a>,15",
      "right,6,<a>moved</a>,13", "left,6,<a>moved</a>,15", "first,0,<!--moved-->,14", "right,0,<!--moved-->,13",
      "left,0,<!--moved-->,14"})
  void boundaryAndParentChangesShareOneRefresh(final String position, final int containersAbove, final String movedXml,
      final int recordReads) throws Exception {
    final Path path = directory.resolve("xml");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (final var database = Databases.openXmlDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("resource")
                                                   .storageType(StorageType.FILE_CHANNEL)
                                                   .hashKind(HashType.ROLLING)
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
        // A moved leaf stores no hash: the move adds its present own hash to its new ancestors, so the
        // finish has nothing to replace for it and must not read it again.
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
                     .assertBetween(work, 1, 2,
                         "the source parent needs one detach write and at most one combined boundary/own-hash refresh")
                     .assertExactly(reads, recordReads,
                         "the refresh must read neither an ancestor it is about to prepare nor a record above the"
                             + " common ancestor of the two parents nor a moved leaf again");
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
   * the difference of the two lengths and reads those records once; the refresh then drops them,
   * drains each path below the ancestor before the ancestor itself, and leaves the ancestor and every
   * record above it to exactly one carry walk.
   *
   * <p>
   * The own hashes it computes follow from that: the capture takes one per record it reads, which is
   * both paths including the overshoot (6, and 7 with the deeper target) plus the moved record and
   * the two that get a new left sibling, and the finish one per capture it still holds, which is
   * those three, both paths below the ancestor and the ancestor itself (8). A record above the
   * ancestor must receive none, since the overshoot's captures are dropped before the finish.
   */
  @ParameterizedTest
  @CsvSource({"deepSource,1,17", "deepTarget,2,18"})
  void unequalPathsPrepareTheSharedPathOnce(final String direction, final int overshootReads,
      final int ownHashComputations) throws Exception {
    final Path path = directory.resolve("unequal");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (final var database = Databases.openXmlDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("resource")
                                                   .storageType(StorageType.FILE_CHANNEL)
                                                   .hashKind(HashType.ROLLING)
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
                     .assertExactly(ancestorPreparations, 3,
                         "the common ancestor takes the detach walk, the attach walk and one carry walk")
                     .assertExactly(abovePreparations, 9,
                         "each of the three records above the common ancestor takes those same three walks")
                     .assertExactly(aboveMostPreparations, 3,
                         "no record above the common ancestor is prepared by a second carry walk")
                     .assertExactly(pathPreparations, 8,
                         "each of the four path records takes the detach or attach walk and one refresh turn")
                     .assertExactly(aboveReads, overshootReads,
                         "only the capture's overshoot reads above the common ancestor; the refresh reads none")
                     .assertExactly(ownHashes, ownHashComputations,
                         "the capture computes one own hash per record it reads and the finish one per capture it"
                             + " still holds, so no record above the common ancestor is computed a second time");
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
  void aParentThatIsTheCommonAncestorIsPreparedOnce(final String direction, final int overshootReads) throws Exception {
    final Path path = directory.resolve("nested");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (final var database = Databases.openXmlDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("resource")
                                                   .storageType(StorageType.FILE_CHANNEL)
                                                   .hashKind(HashType.ROLLING)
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
          final var aboveMostPreparations = WorkCounter.alwaysOn("aboveAncestorMostHashPreparations",
              "the most preparations one record above the common ancestor took",
              () -> writes.mostPreparationsOf(aboveAncestor, root, documentRoot));
          final var aboveReads =
              WorkCounter.alwaysOn("aboveAncestorRecordReads", "one document record read above the common ancestor",
                  () -> writes.readsOf(aboveAncestor, root, documentRoot));
          WorkCapture.of(ancestorPreparations, aboveMostPreparations, aboveReads)
                     .run(() -> writer.moveSubtreeToFirstChild(movedKey))
                     .assertExactly(ancestorPreparations, 3,
                         "the common ancestor takes the detach walk, the attach walk and one carry walk, also when"
                             + " it is one of the two parents")
                     .assertExactly(aboveMostPreparations, 3,
                         "no record above the common ancestor is prepared by a second carry walk")
                     .assertExactly(aboveReads, overshootReads,
                         "only the capture's overshoot reads above the common ancestor; the refresh reads none");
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
                                                   .hashKind(HashType.ROLLING)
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
   * Counts the document-record work of hash maintenance. Reads are counted through the hashing's
   * writer and the transaction's own, which reads records for the capture itself; preparations and
   * persists are counted through the hashing's writer alone, so they stay the hash maintenance's own
   * work rather than the pointer surgery's. Own hashes are counted through the buffer the hashing
   * computes them into: every {@code computeHash} of a record ends in one {@code hashDirect} call on
   * it.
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
            } else if (hashMaintenance && method.getName().equals("persistRecord") && arguments[1] == IndexType.DOCUMENT
                && ((DataRecord) arguments[0]).getNodeKey() == watched) {
              persists++;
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
