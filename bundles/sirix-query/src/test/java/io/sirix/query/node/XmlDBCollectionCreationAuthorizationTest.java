package io.sirix.query.node;

import io.brackit.query.node.parser.DocumentParser;
import io.brackit.query.node.parser.NodeSubtreeParser;
import io.brackit.query.node.stream.ArrayStream;
import io.sirix.query.MutationAuthorization;
import io.sirix.query.MutationAuthorizer;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** REST-210: CREATE admits new resources; writing an existing one needs MODIFY. */
final class XmlDBCollectionCreationAuthorizationTest {
  @TempDir
  Path directory;

  @Test
  void createPermissionAdmitsEveryCreationPathWithoutGrantingWrites() {
    final MutationAuthorizer createOnly = new MutationAuthorizer() {
      @Override
      public void authorizeCreate(final String database, final String resource) {}

      @Override
      public void authorizeWrite(final String database, final String resource) {
        throw new SecurityException("MODIFY refused");
      }

      @Override
      public void authorizeDelete(final String database) {
        throw new SecurityException("DELETE refused");
      }
    };
    try (final BasicXmlDBStore store = BasicXmlDBStore.newBuilder().location(directory).build()) {
      MutationAuthorization.where(createOnly).run(() -> {
        assertEquals(1, store.create("parser", new DocumentParser("<created/>")).getDocumentCount());
        assertEquals(1,
            store.create("parser-metadata", new DocumentParser("<created/>"), "first", null).getDocumentCount());
        assertEquals(1, store.create("named", "r", new DocumentParser("<created/>")).getDocumentCount());
        assertEquals(1,
            store.create("named-metadata", "r", new DocumentParser("<created/>"), "first", null).getDocumentCount());
        assertEquals(1, store.create("named-options", "r", new DocumentParser("<created/>"), XmlStoreOptions.none())
                             .getDocumentCount());
        assertEquals(2, store
                             .create("stream",
                                 new ArrayStream<>(new NodeSubtreeParser[] {new DocumentParser("<first/>"),
                                     new DocumentParser("<second/>")}))
                             .getDocumentCount());
        assertEquals(2, store
                             .create("stream-options",
                                 new ArrayStream<>(new NodeSubtreeParser[] {new DocumentParser("<first/>"),
                                     new DocumentParser("<second/>")}),
                                 XmlStoreOptions.none())
                             .getDocumentCount());
      });
      final XmlDBCollection collection = store.create("db");
      MutationAuthorization.where(createOnly).run(() -> {
        assertNotNull(collection.add("add", new DocumentParser("<created/>")));
        assertNotNull(collection.add("metadata", new DocumentParser("<created/>"), "first", null));
        collection.importResource("legacy", new DocumentParser("<created/>"), null, null);
        collection.importResource("options", new DocumentParser("<created/>"), XmlStoreOptions.none());
      });
      final List<String> names = List.of("add", "metadata", "legacy", "options");
      assertEquals(names.size(), collection.getDocumentCount());
      for (final String name : names) {
        assertThrows(SecurityException.class,
            () -> MutationAuthorization.where(createOnly)
                                       .run(() -> collection.importResource(name, new DocumentParser("<refused/>"),
                                           XmlStoreOptions.none())));
        try (final var session = collection.getDatabase().beginResourceSession(name);
            final var reader = session.beginNodeReadOnlyTrx()) {
          assertEquals(1, session.getMostRecentRevisionNumber(), "a refused write must not create a revision");
          assertTrue(reader.moveToFirstChild());
          assertEquals("created", reader.getName().getLocalName());
        }
      }
    }
  }
}
