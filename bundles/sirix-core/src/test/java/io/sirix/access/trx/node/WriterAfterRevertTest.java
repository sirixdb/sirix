/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.node;

import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.StorageEngineWriter;
import io.sirix.io.StorageType;
import io.sirix.io.fault.FaultedStore;
import io.sirix.io.fault.FaultedStore.Flavor;
import io.sirix.io.fault.InterceptingProvider;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BiConsumer;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** A writer that has staged an older revision (TXN-403) keeps nothing of the work it gave up. */
@Isolated("shows the storage calls of the process to the test")
final class WriterAfterRevertTest {

  private static final String FLUSH_INTO_THE_STORE = "flushBufferedWrites";

  private static final String FLUSH_BESIDE_THE_STORE = "flushSpilledBufferedWrites";

  @TempDir
  Path root;

  @AfterEach
  void tearDown() throws ReflectiveOperationException {
    InterceptingProvider.uninstall(StorageType.FILE_CHANNEL);
    Databases.clearGlobalCaches();
  }

  @ParameterizedTest
  @EnumSource(Flavor.class)
  @Verifies("TXN-403")
  void theSameWriterGoesOnAndItsSequencesGrow(final Flavor flavor) throws IOException {
    withWriter(flavor, AfterCommitState.KEEP_OPEN, (_, writer) -> {
      FaultedStore.insert(writer, 7);
      final long mutations = writer.getMutationSequence();
      final long structure = writer.getStructuralMutationSequence();

      assertSame(writer, writer.revertTo(1));

      assertTrue(writer.getMutationSequence() > mutations, "what was derived from the old state is stale");
      assertTrue(writer.getStructuralMutationSequence() > structure, "so is what was derived from its order");
      writer.rollback();
    });
  }

  /** Every revert gives up the pages and channels it replaces, also those of an earlier revert. */
  @ParameterizedTest
  @EnumSource(Flavor.class)
  @Verifies("TXN-403")
  void aSecondRevertAndTheRollbackCloseWhatTheFirstOpened(final Flavor flavor) throws IOException {
    withWriter(flavor, AfterCommitState.KEEP_OPEN, (_, writer) -> {
      writer.revertTo(1);
      final StorageEngineWriter first = writer.getStorageEngineWriter();

      writer.revertTo(2);
      final StorageEngineWriter second = writer.getStorageEngineWriter();
      assertTrue(first.isClosed(), "the second revert left the pages of the first open");

      writer.rollback();
      assertTrue(second.isClosed(), "the rollback left the pages of the revert open");
    });
  }

  /**
   * The changes a writer noted are relative to the state it gave up, so they are no diff of the
   * revert.
   */
  @Test
  @Verifies("TXN-403")
  void theChangesGivenUpAreInNoDiff() throws IOException {
    withWriter(Flavor.JSON, AfterCommitState.KEEP_OPEN, (session, writer) -> {
      FaultedStore.insert(writer, 7);
      writer.revertTo(1);
      assertTrue(((AbstractNodeTrxImpl<?, ?, ?, ?, ?>) writer).updateOperationsUnordered.isEmpty(),
          "the changes given up are not kept in memory");

      FaultedStore.insert(writer, 8);
      writer.commit();
      FaultedStore.insert(writer, 9);
      writer.commit();

      assertEquals(List.of("diffFromRev1toRev2.json", "diffFromRev3toRev4.json"), diffs(session));
    });
  }

  /** A flush goes where the flushes of a writer of the same kind go that never reverted. */
  @ParameterizedTest
  @EnumSource(value = AfterCommitState.class, names = {"KEEP_OPEN", "KEEP_OPEN_ASYNC_FLUSH"})
  void aFlushGoesWhereItWentBefore(final AfterCommitState kind) throws IOException, ReflectiveOperationException {
    final Set<String> calls = ConcurrentHashMap.newKeySet();
    InterceptingProvider.install(StorageType.FILE_CHANNEL, (_, _, result) -> result, (method, _, result) -> {
      calls.add(method.getName());
      return result;
    });
    withWriter(Flavor.JSON, kind, (_, writer) -> {
      final Set<String> before = flushed(writer, calls);
      writer.revertTo(1);
      final Set<String> after = flushed(writer, calls);
      writer.rollback();

      assertEquals(Set.of(kind == AfterCommitState.KEEP_OPEN
          ? FLUSH_BESIDE_THE_STORE
          : FLUSH_INTO_THE_STORE), before);
      assertEquals(before, after);
    });
  }

  private static Set<String> flushed(final NodeTrx writer, final Set<String> calls) {
    FaultedStore.bulkInsert(writer, 3_000);
    writer.getStorageEngineWriter().awaitPendingAsyncFlush();
    calls.clear();
    writer.getStorageEngineWriter().asyncFlush();
    writer.getStorageEngineWriter().awaitPendingAsyncFlush();
    calls.retainAll(Set.of(FLUSH_INTO_THE_STORE, FLUSH_BESIDE_THE_STORE));
    return Set.copyOf(calls);
  }

  /** Revision 2 is the newest when the writer opens. */
  private void withWriter(final Flavor flavor, final AfterCommitState kind,
      final BiConsumer<ResourceSession<?, ?>, NodeTrx> test) throws IOException {
    final Path store = root.toRealPath().resolve("db");
    FaultedStore.create(store, flavor,
        ResourceConfiguration.newBuilder(FaultedStore.RESOURCE).storageType(StorageType.FILE_CHANNEL).storeDiffs(true));
    try (final Database<? extends ResourceSession<?, ?>> database = FaultedStore.open(store, flavor);
        final ResourceSession<?, ?> session = database.beginResourceSession(FaultedStore.RESOURCE)) {
      try (final NodeTrx first = session.beginNodeTrx()) {
        FaultedStore.insert(first, 2);
        first.commit();
      }
      try (final NodeTrx writer = session.beginNodeTrx(kind)) {
        test.accept(session, writer);
      }
    }
  }

  private static List<String> diffs(final ResourceSession<?, ?> session) {
    final Path directory = session.getResourceConfig()
                                  .getResource()
                                  .resolve(ResourceConfiguration.ResourcePaths.UPDATE_OPERATIONS.getPath());
    try (final Stream<Path> files = Files.list(directory)) {
      return files.map(file -> file.getFileName().toString()).filter(name -> name.endsWith(".json")).sorted().toList();
    } catch (final IOException e) {
      throw new AssertionError(e);
    }
  }
}
