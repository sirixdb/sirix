package io.sirix.budget;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AbstractNodeReadOnlyTrx;
import io.sirix.access.trx.node.AbstractNodeTrxImpl;
import io.sirix.api.StorageEngineWriter;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.service.InsertPosition;
import io.sirix.service.xml.shredder.AbstractShredder;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Verifies(value = "JAPI-315", kind = "budget")
final class XmlContentBoundaryWorkTest {
  @TempDir
  Path directory;

  @Test
  void publicationAndBoundaryChecksAddConstantWorkToAnImport() throws Exception {
    final long small = reads(32, true) - reads(32, false);
    final long large = reads(128, true) - reads(128, false);
    assertTrue(small >= 0);
    assertEquals(small, large, "the content boundary adds no per-node page reads");
  }

  private long reads(final int nodes, final boolean scoped) throws Exception {
    final Path path = directory.resolve(nodes + "-" + scoped);
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (final var database = Databases.openXmlDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("r").buildPathSummary(false).build());
      try (final var session = database.beginResourceSession("r"); final var writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader("<r>right</r>"));
        try (final Reads reads = new Reads(writer)) {
          if (scoped) {
            new XmlShredder.Builder(writer, XmlShredder.createStringReader("<tree>" + "<n/>".repeat(nodes) + "</tree>"),
                InsertPosition.AS_FIRST_CHILD).build().call();
          } else {
            final AbstractShredder shredder = new AbstractShredder(writer, InsertPosition.AS_FIRST_CHILD) {};
            final QNm tree = new QNm("tree");
            final QNm child = new QNm("n");
            shredder.processStartTag(tree);
            for (int i = 0; i < nodes; i++) {
              shredder.processStartTag(child);
              shredder.processEndTag(child);
            }
            shredder.processEndTag(tree);
          }
          assertTrue(reads.count > nodes);
          writer.rollback();
          return reads.count;
        }
      }
    }
  }

  private static final class Reads implements AutoCloseable {
    private final Object cursor;
    private final Field writerField;
    private final StorageEngineWriter original;
    private long count;

    private Reads(final XmlNodeTrx transaction) throws ReflectiveOperationException {
      final Field cursorField = AbstractNodeTrxImpl.class.getDeclaredField("nodeReadOnlyTrx");
      cursorField.setAccessible(true);
      cursor = cursorField.get(transaction);
      writerField = AbstractNodeReadOnlyTrx.class.getDeclaredField("cachedWriter");
      writerField.setAccessible(true);
      original = (StorageEngineWriter) writerField.get(cursor);
      writerField.set(cursor, Proxy.newProxyInstance(StorageEngineWriter.class.getClassLoader(),
          new Class<?>[] {StorageEngineWriter.class}, (proxy, method, arguments) -> {
            if (method.getName().equals("getModifiedPageForRead")) {
              count++;
            }
            try {
              return method.invoke(original, arguments);
            } catch (final InvocationTargetException failure) {
              throw failure.getCause();
            }
          }));
    }

    @Override
    public void close() throws IllegalAccessException {
      writerField.set(cursor, original);
    }
  }
}
