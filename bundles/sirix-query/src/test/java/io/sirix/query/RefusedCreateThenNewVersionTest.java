/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query;

import io.brackit.query.Query;
import io.brackit.query.jdm.DocumentException;
import io.sirix.access.RuntimeRequirements;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.exception.SirixUsageException;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.node.BasicXmlDBStore;
import io.sirix.service.json.JsonNewVersion;
import io.sirix.service.json.serialize.JsonSerializer;
import io.sirix.spec.Verifies;
import java.io.IOException;
import java.io.StringWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.MockedStatic;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mockStatic;

/**
 * Where two rules meet: {@code create} refuses a taken name (JAPI-311), and whoever holds the whole
 * new document stores it as the next revision instead (JAPI-118).
 */
final class RefusedCreateThenNewVersionTest {
  private static final String FIRST = "{\"id\":1,\"price\":100}";
  private static final String SECOND = "{\"id\":1,\"price\":95}";
  private static final String THIRD = "{\"id\":1,\"price\":90}";

  @TempDir
  Path directory;

  private BasicJsonDBStore store;

  @BeforeEach
  void storeTheFirstVersion() {
    store = BasicJsonDBStore.newBuilder().location(directory).build();
    store.create("shop", "orders", FIRST);
  }

  @AfterEach
  void closeTheStore() {
    store.close();
  }

  @Test
  @Verifies("JAPI-118")
  @Verifies("JAPI-311")
  void aRefusedCreateLeavesTheDocumentReadyForItsNextVersion() {
    assertRefused(assertThrows(DocumentException.class, () -> store.create("shop", "orders", SECOND)));

    final String changes = JsonNewVersion.store(session(), SECOND);

    assertTrue(changes.contains("\"old-revision\":1,\"new-revision\":2"), changes);
    assertTrue(changes.contains("\"path\":\"/price\",\"type\":\"number\",\"value\":95"), changes);
    assertHistory(FIRST, SECOND);
    assertRefused(assertThrows(DocumentException.class, () -> store.create("shop", "orders", THIRD)));
    assertHistory(FIRST, SECOND);
  }

  @Test
  @Verifies("JAPI-118")
  @Verifies("JAPI-311")
  void theImportFunctionGoesOnAfterARefusedCreate() {
    try (final var context = SirixQueryContext.createWithJsonStore(store);
        final var chain = SirixCompileChain.createWithJsonStore(store)) {
      assertRefused(assertThrows(DocumentException.class, () -> store.create("shop", "orders", SECOND)));
      new Query(chain, "jn:import('shop','orders','" + SECOND + "')").evaluate(context);
      assertHistory(FIRST, SECOND);
    }
  }

  /** The import stages the new document inside the directory of the database that is refused. */
  @Test
  @Verifies("JAPI-118")
  @Verifies("JAPI-311")
  void aCreateDuringTheImportIsRefusedAndTheImportCommits() throws Exception {
    final var creation = new AtomicReference<Future<?>>();
    try (ExecutorService other = Executors.newSingleThreadExecutor()) {
      final JsonResourceSession session = session();
      final String changes;
      // Seen by this thread only: the other one works on the real file system.
      try (MockedStatic<Files> files = mockStatic(Files.class, invocation -> {
        final Object result = invocation.callRealMethod();
        if (invocation.getMethod().getName().equals("createTempDirectory")) {
          final var started = new CountDownLatch(1);
          creation.set(other.submit(() -> {
            started.countDown();
            assertRefused(assertThrows(DocumentException.class, () -> store.create("shop", "orders", THIRD)));
          }));
          assertTrue(started.await(30, TimeUnit.SECONDS));
        }
        return result;
      })) {
        changes = JsonNewVersion.store(session, SECOND);
      }
      creation.get().get(30, TimeUnit.SECONDS);

      assertTrue(changes.contains("\"old-revision\":1,\"new-revision\":2"), changes);
      assertHistory(FIRST, SECOND);
      assertEquals(List.of(), stagedDocuments());
    }
  }

  /** The store creates and opens in one step; that step asks for the JVM option as well. */
  @Test
  @Verifies("JAPI-115")
  @Verifies("JAPI-311")
  void aStoreNamesTheMissingJvmOptionAndLeavesTheNameFree() {
    final var refusal = new SirixUsageException("SirixDB needs the JVM option --add-modules=jdk.incubator.vector");
    try (BasicXmlDBStore xml = BasicXmlDBStore.newBuilder().location(directory).build()) {
      try (MockedStatic<RuntimeRequirements> runtime = mockStatic(RuntimeRequirements.class)) {
        runtime.when(RuntimeRequirements::check).thenThrow(refusal);
        assertNamesTheOption(assertThrows(DocumentException.class, () -> store.create("new", "orders", FIRST)));
        assertNamesTheOption(assertThrows(DocumentException.class, () -> xml.create("new")));
      }
      assertFalse(Files.exists(directory.resolve("new")));
      store.create("new", "orders", FIRST);
    }
  }

  private static void assertNamesTheOption(final DocumentException failure) {
    assertTrue(failure.getMessage().contains("--add-modules=jdk.incubator.vector"), failure::toString);
  }

  private static void assertRefused(final DocumentException failure) {
    assertTrue(failure.getMessage().contains("Database shop already exists"), failure::toString);
  }

  private void assertHistory(final String... versions) {
    final JsonResourceSession session = session();
    assertEquals(versions.length, session.getMostRecentRevisionNumber());
    for (int revision = 1; revision <= versions.length; revision++) {
      final var text = new StringWriter();
      JsonSerializer.newBuilder(session, text, revision).build().call();
      assertEquals(versions[revision - 1], text.toString());
    }
  }

  private List<Path> stagedDocuments() throws IOException {
    try (Stream<Path> children = Files.list(directory.resolve("shop"))) {
      return children.filter(child -> child.getFileName().toString().startsWith(".sirix-json-import-")).toList();
    }
  }

  private JsonResourceSession session() {
    return store.lookup("shop").getDatabase().beginResourceSession("orders");
  }
}
