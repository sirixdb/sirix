package cost;

import com.sun.management.ThreadMXBean;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.axis.DescendantAxis;
import io.sirix.io.StorageType;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.VersioningType;

import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Random;

/** Runs the operations whose cost must not grow and prints the smallest counts of several runs. */
public final class Operations {

  private static final ThreadMXBean THREADS = (ThreadMXBean) ManagementFactory.getThreadMXBean();

  private static final int RECORDS = 4_000;

  private static final int STEPS = 1_000;

  private interface Operation {
    void run() throws Exception;
  }

  private Operations() {}

  public static void main(final String[] arguments) throws Exception {
    System.out.println("operation\t" + String.join("\t", Counter.NAMES) + "\tbytes allocated by the thread");
    for (final StorageType storage : new StorageType[] {StorageType.FILE_CHANNEL, StorageType.MEMORY_MAPPED}) {
      final Path store = Files.createTempDirectory(Path.of(arguments[0]), "cost").resolve("db");
      Databases.createJsonDatabase(new DatabaseConfiguration(store));
      try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(store)) {
        database.createResource(ResourceConfiguration.newBuilder("r")
                                                     .storageType(storage)
                                                     .versioningApproach(VersioningType.SLIDING_SNAPSHOT)
                                                     .buildPathSummary(true)
                                                     .build());
        try (final JsonResourceSession session = database.beginResourceSession("r")) {
          commits(storage, session);
          reads(storage, session);
        }
      }
    }
    // Threads of the pools must not keep the process.
    System.exit(0);
  }

  private static void commits(final StorageType storage, final JsonResourceSession session) throws Exception {
    final StringBuilder json = new StringBuilder("[");
    for (int i = 0; i < RECORDS; i++) {
      json.append(i == 0 ? "" : ",").append("{\"id\":").append(i).append(",\"n\":\"v").append(i % 97).append("\"}");
    }
    try (final JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json.append(']').toString()),
          JsonNodeTrx.Commit.NO);
      writer.commit();
      count(storage + " 1000 ordinary inserts", 20, 10, () -> {
        for (int i = 0; i < STEPS; i++) {
          writer.moveToDocumentRoot();
          writer.moveToFirstChild();
          writer.insertObjectAsFirstChild();
        }
      });
      writer.rollback();
      for (final int records : new int[] {1, 200}) {
        count(storage + " commit of " + records + " records", 12, 8, () -> {
          for (int i = 0; i < records; i++) {
            writer.moveToDocumentRoot();
            writer.moveToFirstChild();
            writer.insertObjectAsFirstChild();
          }
          writer.commit();
        });
      }
    }
  }

  private static void reads(final StorageType storage, final JsonResourceSession session) throws Exception {
    final int revision = session.getMostRecentRevisionNumber();
    count(storage + " open and close a storage reader", 50, 20,
        () -> session.beginStorageEngineReader(revision).close());
    count(storage + " open and close a node reader", 50, 20, () -> session.beginNodeReadOnlyTrx(revision).close());
    count(storage + " open a node reader, cold caches", 3, 5, () -> {
      clearCaches();
      session.beginNodeReadOnlyTrx(revision).close();
    });
    try (final JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
      final Random random = new Random(1);
      final long[] keys = new long[STEPS];
      Arrays.setAll(keys, _ -> 1 + (long) (random.nextDouble() * reader.getMaxNodeKey()));
      count(storage + " 1000 point reads", 20, 10, () -> {
        for (final long key : keys) {
          reader.moveTo(key);
        }
      });
      count(storage + " scan of all nodes", 10, 5, () -> scan(reader));
      count(storage + " 1000 steps to the right sibling", 20, 10, () -> {
        reader.moveToDocumentRoot();
        reader.moveToFirstChild();
        reader.moveToFirstChild();
        for (int i = 0; i < STEPS; i++) {
          reader.moveToRightSibling();
        }
      });
    }
    count(storage + " scan of all nodes, cold caches", 2, 3, () -> {
      clearCaches();
      try (final JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
        scan(reader);
      }
    });
  }

  private static void scan(final JsonNodeReadOnlyTrx reader) {
    reader.moveToDocumentRoot();
    final DescendantAxis axis = new DescendantAxis(reader);
    while (axis.hasNext()) {
      axis.nextLong();
    }
  }

  private static void clearCaches() {
    final boolean counted = Counter.on;
    Counter.on = false;
    Databases.clearGlobalCaches();
    Counter.on = counted;
  }

  private static void count(final String name, final int warmUps, final int runs, final Operation operation)
      throws Exception {
    for (int i = 0; i < warmUps; i++) {
      operation.run();
    }
    final int kinds = Counter.NAMES.length;
    final long[] least = new long[kinds + 1];
    Arrays.fill(least, Long.MAX_VALUE);
    for (int run = 0; run < runs; run++) {
      for (int kind = 0; kind < kinds; kind++) {
        Counter.COUNTS.set(kind, 0);
      }
      final long before = THREADS.getCurrentThreadAllocatedBytes();
      Counter.on = true;
      operation.run();
      Counter.on = false;
      least[kinds] = Math.min(least[kinds], THREADS.getCurrentThreadAllocatedBytes() - before);
      for (int kind = 0; kind < kinds; kind++) {
        least[kind] = Math.min(least[kind], Counter.COUNTS.get(kind));
      }
    }
    final StringBuilder line = new StringBuilder(name);
    for (final long value : least) {
      line.append('\t').append(value);
    }
    System.out.println(line);
  }
}
