package io.sirix.query;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.net.httpserver.HttpServer;
import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.DocumentException;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jdm.json.Array;
import io.brackit.query.jsonitem.object.ArrayObject;
import io.sirix.access.Databases;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.spec.Verifies;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

@Timeout(120)
final class UriCreationOwnershipTest {
  @TempDir
  Path directory;

  private static ArrayObject options() {
    return new ArrayObject(new QNm[0], new Sequence[0]);
  }

  @Test
  @Verifies("JAPI-311")
  @Verifies("TXN-617")
  void incompleteTargetIsRefusedBeforeOpeningAnUnreadableUri() throws Exception {
    final Path location = directory.toRealPath();
    final Path target = Files.createDirectory(location.resolve("bt"));
    final Path other = Files.writeString(target.resolve("other.txt"), "kept");
    final AtomicInteger requests = new AtomicInteger();
    final HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext("/missing", exchange -> {
      requests.incrementAndGet();
      exchange.sendResponseHeaders(404, -1);
      exchange.close();
    });
    server.start();
    try (var store = BasicJsonDBStore.newBuilder().location(location).build()) {
      final String uri = "http://127.0.0.1:" + server.getAddress().getPort() + "/missing";
      final DocumentException failure =
          assertThrows(DocumentException.class, () -> store.createFromUris("bt", List.of(uri), options()));
      assertTrue(failure.getMessage().contains(target.toString()), failure.getMessage());
      assertTrue(failure.getMessage().contains("other.txt"), failure.getMessage());
      assertEquals(0, requests.get());
      assertEquals("kept", Files.readString(other));
      try (var children = Files.list(target)) {
        assertEquals(List.of(other), children.toList());
      }
    } finally {
      server.stop(0);
    }
  }

  @Test
  @Verifies("JAPI-311")
  @Verifies("TXN-617")
  void secondUriFailureClosesFirstInputBeforeAnyResourceIsLoaded() throws Exception {
    final Path location = directory.toRealPath();
    final Path target = location.resolve("bt");
    final CountDownLatch closed = new CountDownLatch(1);
    final AtomicInteger resourcesAtAcquisition = new AtomicInteger(-1);
    final HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    try (final ExecutorService requests = Executors.newFixedThreadPool(2)) {
      server.setExecutor(requests);
      server.createContext("/first", exchange -> {
        try (var database = Databases.openJsonDatabase(target)) {
          resourcesAtAcquisition.set(database.listResources().size());
        }
        try {
          exchange.sendResponseHeaders(200, 0);
          final byte[] bytes = new byte[65536];
          while (true) {
            exchange.getResponseBody().write(bytes);
            exchange.getResponseBody().flush();
          }
        } catch (final IOException failure) {
          closed.countDown();
        } finally {
          exchange.close();
        }
      });
      server.createContext("/missing", exchange -> {
        exchange.sendResponseHeaders(404, -1);
        exchange.close();
      });
      server.start();
      try (var store = BasicJsonDBStore.newBuilder().location(location).build()) {
        final String base = "http://127.0.0.1:" + server.getAddress().getPort();
        final UncheckedIOException failure = assertThrows(UncheckedIOException.class,
            () -> store.createFromUris("bt", List.of(base + "/first", base + "/missing"), options()));
        assertInstanceOf(IOException.class, failure.getCause());
        assertEquals(0, resourcesAtAcquisition.get());
        assertTrue(closed.await(10, TimeUnit.SECONDS), "unclaimed input must be closed");
        assertFalse(Files.exists(target));
        store.create("bt", "again", "[5]");
        assertTrue(Databases.existsDatabase(target));
      } finally {
        server.stop(0);
      }
    }
  }

  @Test
  @Verifies("JAPI-311")
  void successfulUrisLoadEveryResource() throws Exception {
    final Path first = Files.writeString(directory.resolve("first.json"), "[1]");
    final Path second = Files.writeString(directory.resolve("second.json"), "[2]");
    try (var store = BasicJsonDBStore.newBuilder().location(directory.toRealPath()).build()) {
      final var collection =
          store.createFromUris("bt", List.of(first.toUri().toString(), second.toUri().toString()), options());
      final Array firstDocument = (Array) collection.getDocument("resource1");
      final Array secondDocument = (Array) collection.getDocument("resource2");
      assertEquals(1, firstDocument.len());
      assertEquals(1, secondDocument.len());
      assertEquals("1", firstDocument.at(0).toString());
      assertEquals("2", secondDocument.at(0).toString());
    }
  }
}
