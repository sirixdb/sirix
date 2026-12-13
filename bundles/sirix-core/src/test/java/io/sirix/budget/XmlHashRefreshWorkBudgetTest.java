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
import io.sirix.node.NodeKind;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.service.xml.shredder.XmlShredder;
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
 * TXN-910: a changed boundary and its parent's own hash share the same ancestor refresh, and a move
 * reads no record above the lowest common ancestor of the old and the new parent. TXN-909 clause 3:
 * a value record is read once for its contribution and never persisted for a hash it does not
 * store, for short and overflow values alike.
 */
@Isolated
final class XmlHashRefreshWorkBudgetTest {
  @TempDir
  Path directory;

  @ParameterizedTest
  @CsvSource({"first,0", "right,0", "left,0", "first,6", "right,6", "left,6"})
  void boundaryAndParentChangesShareOneRefresh(final String position, final int containersAbove) throws Exception {
    final Path path = directory.resolve("xml");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (final var database = Databases.openXmlDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("resource")
                                                   .storageType(StorageType.FILE_CHANNEL)
                                                   .hashKind(HashType.ROLLING)
                                                   .build());
      try (final var session = database.beginResourceSession("resource"); final var writer = session.beginNodeTrx()) {
        // The containers lie above the common ancestor of the two parents: the move must not read them.
        writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader("<root>" + "<d>".repeat(containersAbove)
            + "<p><a>moved</a><!--boundary--></p><q><!--target--></q>" + "</d>".repeat(containersAbove) + "</root>"),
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
        try (final HashWrites writes = new HashWrites(writer, parent)) {
          final var work = WorkCounter.alwaysOn("sourceParentHashWrites",
              "one preparation of the source parent's hash record", writes::parentPreparations);
          final var reads = WorkCounter.alwaysOn("hashRecordReads",
              "one document record read during move hash maintenance", writes::reads);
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
                     .assertExactly(reads, position.equals("right")
                         ? 8
                         : 10,
                         "the refresh must read neither an ancestor it is about to prepare nor a record above the"
                             + " common ancestor of the two parents");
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

  private static final class HashWrites implements AutoCloseable {
    private final Object hashing;
    private final Field writerField;
    private final StorageEngineWriter original;
    private long parentPreparations;
    private long persists;
    private long reads;

    private HashWrites(final XmlNodeTrx transaction, final long parent) throws ReflectiveOperationException {
      final Field hashingField = AbstractNodeTrxImpl.class.getDeclaredField("nodeHashing");
      hashingField.setAccessible(true);
      hashing = hashingField.get(transaction);
      writerField = AbstractNodeHashing.class.getDeclaredField("storageEngineWriter");
      writerField.setAccessible(true);
      original = (StorageEngineWriter) writerField.get(hashing);
      final var counted = Proxy.newProxyInstance(StorageEngineWriter.class.getClassLoader(),
          new Class<?>[] {StorageEngineWriter.class}, (proxy, method, arguments) -> {
            if (method.getName().equals("getRecord") && arguments[1] == IndexType.DOCUMENT) {
              reads++;
            } else if (method.getName().equals("prepareRecordForModification") && arguments[1] == IndexType.DOCUMENT
                && (long) arguments[0] == parent) {
              parentPreparations++;
            } else if (method.getName().equals("persistRecord") && arguments[1] == IndexType.DOCUMENT
                && ((DataRecord) arguments[0]).getNodeKey() == parent) {
              persists++;
            }
            try {
              return method.invoke(original, arguments);
            } catch (final InvocationTargetException failure) {
              throw failure.getCause();
            }
          });
      writerField.set(hashing, counted);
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

    @Override
    public void close() throws IllegalAccessException {
      writerField.set(hashing, original);
    }
  }
}
