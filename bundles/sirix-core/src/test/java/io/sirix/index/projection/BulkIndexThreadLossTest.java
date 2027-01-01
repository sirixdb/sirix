/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.projection;

import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexDef.DbType;
import io.sirix.index.IndexDefs;
import io.sirix.index.IndexType;
import io.sirix.index.cas.CASFilter;
import io.sirix.io.StorageType;
import io.sirix.io.fault.FaultedStore;
import io.sirix.io.fault.FaultedStore.Flavor;
import io.sirix.io.fault.OwnJvm;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.ForkJoinPool.ForkJoinWorkerThreadFactory;
import java.util.concurrent.ForkJoinTask;
import java.util.concurrent.ForkJoinWorkerThread;

import static io.brackit.query.util.path.Path.parse;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A commit that builds an index in bulk does not depend on the threads that help it (TXN-707): a
 * thread of the common pool that takes a part and dies with it leaves the commit whole. Each case
 * runs in its own JVM, because it damages the common pool.
 */
@Verifies("TXN-707")
final class BulkIndexThreadLossTest {

  private static final String DONE = "case complete";

  private static final int ENTRIES = 60_000;

  @ParameterizedTest
  @CsvSource({"projection,FILE_CHANNEL", "projection,MEMORY_MAPPED", "path,FILE_CHANNEL", "cas,FILE_CHANNEL"})
  void aLostHelperLosesNoPartOfTheIndex(final String index, final StorageType storage, @TempDir final Path root)
      throws Exception {
    final String output = OwnJvm.run(root, 40,
        OwnJvm.command(Child.class,
            List.of("-Djava.util.concurrent.ForkJoinPool.common.parallelism=3",
                "-Djava.util.concurrent.ForkJoinPool.common.threadFactory=" + DyingThreads.class.getName()),
            index, storage.name(), root.toRealPath().resolve("db").toString()));
    assertTrue(output.contains(DONE), output);
  }

  /** Makes threads that take a submitted task and die before they run it. */
  public static final class DyingThreads implements ForkJoinWorkerThreadFactory {

    @Override
    public ForkJoinWorkerThread newThread(final ForkJoinPool pool) {
      return new DyingThread(pool);
    }
  }

  private static final class DyingThread extends ForkJoinWorkerThread {

    private DyingThread(final ForkJoinPool pool) {
      super(pool);
    }

    @Override
    protected void onStart() {
      Thief.takeOne();
      throw new OutOfMemoryError("injected: the thread dies with its task");
    }
  }

  /** Reaches the queue of the pool, which only a task may. */
  private static final class Thief extends ForkJoinTask<Void> {

    private static void takeOne() {
      for (int look = 0; look < 1_000 && pollSubmission() == null; look++) {
        Thread.onSpinWait();
      }
    }

    @Override
    public Void getRawResult() {
      return null;
    }

    @Override
    protected void setRawResult(final Void value) {
      // no result
    }

    @Override
    protected boolean exec() {
      return true;
    }
  }

  /** The program of the own JVM. */
  public static final class Child {

    private Child() {}

    public static void main(final String[] arguments) throws Exception {
      final Path store = Path.of(arguments[2]);
      FaultedStore.create(store, Flavor.JSON,
          ResourceConfiguration.newBuilder(FaultedStore.RESOURCE).storageType(StorageType.valueOf(arguments[1])));
      try (final var database = FaultedStore.open(store, Flavor.JSON);
          final var session = (JsonResourceSession) database.beginResourceSession(FaultedStore.RESOURCE)) {
        if (arguments[0].equals("projection")) {
          projection(session);
        } else {
          valueIndex(session, arguments[0].equals("cas"));
        }
      }
      System.out.println(DONE);
      Runtime.getRuntime().halt(0);
    }

    private static void projection(final JsonResourceSession session) {
      try (final JsonNodeTrx writer = session.beginNodeTrx()) {
        final ProjectionIndexHOTStorage storage = new ProjectionIndexHOTStorage(writer.getStorageEngineWriter(), 0);
        storage.beginBulkSlotAccumulation();
        for (int slot = 0; slot < ENTRIES; slot++) {
          final long scattered = slot * 7_919L % ENTRIES;
          storage.putBlob(1L + scattered, payload(scattered));
        }
        storage.finalizeBulkSlotAccumulation();
        writer.commit();
      }
      try (final var reader = session.beginNodeReadOnlyTrx()) {
        for (int slot = 0; slot < ENTRIES; slot++) {
          assertArrayEquals(payload(slot),
              ProjectionIndexHOTStorage.readBlob(reader.getStorageEngineReader(), 0, 1L + slot), "slot " + slot);
        }
      }
    }

    private static byte[] payload(final long slot) {
      return new byte[] {1, (byte) slot, (byte) (slot >>> 8), (byte) (slot >>> 16)};
    }

    private static void valueIndex(final JsonResourceSession session, final boolean cas) {
      try (final JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.moveToDocumentRoot();
        writer.moveToFirstChild();
        final StringBuilder records = new StringBuilder("[");
        for (int value = 0; value < ENTRIES; value++) {
          records.append(value == 0
              ? ""
              : ",").append("{\"n\":").append(value).append('}');
        }
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(records.append(']').toString()),
            JsonNodeTrx.Commit.NO);
        final var controller = session.getWtxIndexController(writer.getRevisionNumber());
        final var paths = Set.of(parse("/[]/[]/n", PathParser.Type.JSON));
        controller.createIndexes(Set.of(cas
            ? IndexDefs.createCASIdxDef(false, Type.INR, paths, 0, DbType.JSON)
            : IndexDefs.createPathIdxDef(paths, 0, DbType.JSON)), writer);
        writer.commit();
      }
      try (final var reader = session.beginNodeReadOnlyTrx()) {
        final var controller = session.getRtxIndexController(reader.getRevisionNumber());
        final var definition = controller.getIndexes()
                                         .getIndexDef(0, cas
                                             ? IndexType.CAS
                                             : IndexType.PATH);
        final var postings = cas
            ? controller.openCASIndex(reader.getStorageEngineReader(), definition, (CASFilter) null)
            : controller.openPathIndex(reader.getStorageEngineReader(), definition, null);
        long found = 0L;
        while (postings.hasNext()) {
          found += postings.next().getNodeKeys().getLongCardinality();
        }
        assertEquals(ENTRIES, found, "every number is in the index");
      }
    }
  }
}
