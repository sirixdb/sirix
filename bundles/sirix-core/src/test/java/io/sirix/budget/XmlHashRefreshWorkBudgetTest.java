package io.sirix.budget;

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
import io.sirix.service.xml.shredder.XmlShredder;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** TXN-910: a changed boundary and its parent's own hash share the same ancestor refresh. */
@Isolated
final class XmlHashRefreshWorkBudgetTest {
  @TempDir
  Path directory;

  @ParameterizedTest
  @ValueSource(strings = {"first", "right", "left"})
  void boundaryAndParentChangesShareOneRefresh(final String position) throws Exception {
    final Path path = directory.resolve("xml");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (final var database = Databases.openXmlDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("resource")
                                                   .storageType(StorageType.FILE_CHANNEL)
                                                   .hashKind(HashType.ROLLING)
                                                   .build());
      try (final var session = database.beginResourceSession("resource"); final var writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(
            XmlShredder.createStringReader("<root><p><a>moved</a><!--boundary--></p><q><!--target--></q></root>"),
            XmlNodeTrx.Commit.No);
        writer.moveToDocumentRoot();
        assertTrue(writer.moveToFirstChild());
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
          WorkCapture.of(work).run(() -> {
            switch (position) {
              case "first" -> writer.moveSubtreeToFirstChild(moved);
              case "right" -> writer.moveSubtreeToRightSibling(moved);
              case "left" -> writer.moveSubtreeToLeftSibling(moved);
              default -> throw new AssertionError(position);
            }
          })
                     .assertBetween(work, 1, 2,
                         "the source parent needs one detach write and at most one combined boundary/own-hash refresh");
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

  private static final class HashWrites implements AutoCloseable {
    private final Object hashing;
    private final Field writerField;
    private final StorageEngineWriter original;
    private long parentPreparations;

    private HashWrites(final XmlNodeTrx transaction, final long parent) throws ReflectiveOperationException {
      final Field hashingField = AbstractNodeTrxImpl.class.getDeclaredField("nodeHashing");
      hashingField.setAccessible(true);
      hashing = hashingField.get(transaction);
      writerField = AbstractNodeHashing.class.getDeclaredField("storageEngineWriter");
      writerField.setAccessible(true);
      original = (StorageEngineWriter) writerField.get(hashing);
      final var counted = Proxy.newProxyInstance(StorageEngineWriter.class.getClassLoader(),
          new Class<?>[] {StorageEngineWriter.class}, (proxy, method, arguments) -> {
            if (method.getName().equals("prepareRecordForModification") && arguments[1] == IndexType.DOCUMENT
                && (long) arguments[0] == parent) {
              parentPreparations++;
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

    @Override
    public void close() throws IllegalAccessException {
      writerField.set(hashing, original);
    }
  }
}
