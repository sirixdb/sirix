package io.sirix.access.trx.node;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.ForwardingJsonNodeReadOnlyTrx;
import io.sirix.access.trx.node.xml.ForwardingXmlNodeReadOnlyTrx;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** QRY-814: a reader that forwards to another one says what that one says about its revision. */
@Verifies("QRY-814")
final class ForwardedRevisionOriginTest {

  @TempDir
  Path directory;

  @Test
  void aForwardingReaderHasTheOriginOfItsReader() {
    Databases.createJsonDatabase(new DatabaseConfiguration(directory.resolve("j")));
    try (final var database = Databases.openJsonDatabase(directory.resolve("j"))) {
      database.createResource(ResourceConfiguration.newBuilder("r").build());
      try (final var session = database.beginResourceSession("r");
          final var json = session.beginNodeReadOnlyTrx();
          final var plain = session.beginNodeReadOnlyTrx()) {
        assertForwards(json, ForwardingJsonNodeReadOnlyTrx.class);
        assertForwards(plain, ForwardingNodeReadOnlyTrx.class);
      }
    }
    Databases.createXmlDatabase(new DatabaseConfiguration(directory.resolve("x")));
    try (final var database = Databases.openXmlDatabase(directory.resolve("x"))) {
      database.createResource(ResourceConfiguration.newBuilder("r").build());
      try (final var session = database.beginResourceSession("r");
          final var xml = session.beginNodeReadOnlyTrx()) {
        assertForwards(xml, ForwardingXmlNodeReadOnlyTrx.class);
      }
    }
  }

  private static void assertForwards(final NodeReadOnlyTrx reader, final Class<? extends NodeReadOnlyTrx> type) {
    // Only the accessor of the reader has no default.
    final NodeReadOnlyTrx forwarded =
        type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type}, (proxy, method, arguments) ->
            method.isDefault()
                ? InvocationHandler.invokeDefault(proxy, method, arguments)
                : reader));
    assertFalse(forwarded.isRevisionRequested());
    forwarded.markRevisionRequested();
    assertTrue(reader.isRevisionRequested());
    assertTrue(forwarded.isRevisionRequested());
  }
}
