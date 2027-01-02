/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.benchmark;

import com.sun.management.ThreadMXBean;
import io.brackit.query.atomic.QNm;
import io.brackit.query.atomic.Str;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.Path;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.JsonIndexController;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.cache.Allocators;
import io.sirix.cache.ScratchUse;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.IndexType;
import io.sirix.index.SearchMode;
import io.sirix.index.cas.CASFilter;
import io.sirix.index.interval.IntervalDomain;
import io.sirix.index.interval.ValidTimeIntervalIndexFactory;
import io.sirix.index.path.json.JsonPCRCollector;
import io.sirix.index.redblacktree.keyvalue.NodeReferences;
import io.sirix.io.StorageType;
import io.sirix.page.PageConstants;
import io.sirix.service.json.shredder.JsonShredder;
import org.roaringbitmap.longlong.LongIterator;

import java.io.EOFException;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Random;
import java.util.Set;
import java.util.stream.Stream;

/**
 * The cases of {@code packed-gaps-timing.sh}: reads, commits, a load and an index built afterwards,
 * over a JSON store with secondary indexes. It uses only what the builds before and after FMT-290
 * both have, so the same code runs on both.
 *
 * <pre>
 *   PackedGapsKitMain store &lt;directory&gt; &lt;records&gt;
 *   PackedGapsKitMain run &lt;directory&gt; &lt;records&gt; &lt;scale&gt; &lt;loaded records&gt; [case...]
 * </pre>
 *
 * A run prints one line for each case, separated by tabs: {@code CASE}, name, operations of a round,
 * nanoseconds, allocated bytes and page reads of one operation, bytes that the data file grew by, and
 * a number that depends on the answers. A line {@code ANSWER} holds the same number for the store that the
 * commits before it left. Times are the middle of the measured rounds. {@code scale} is
 * the percentage of the usual number of rounds, and the loads take {@code loaded records}.
 */
public final class PackedGapsKitMain {

  private static final String RESOURCE = "records";
  private static final long DAY = 86_400;
  private static final long START = Instant.parse("2024-01-01T00:00:00Z").getEpochSecond();
  private static final int DAYS = 40;
  private static final ThreadMXBean THREADS = (ThreadMXBean) ManagementFactory.getThreadMXBean();

  /** One operation; its result goes into the number that is compared between the builds. */
  @FunctionalInterface
  private interface Operation {
    long run(int number) throws IOException;
  }

  private final java.nio.file.Path directory;
  private final int records;
  private final int scale;
  private final int loaded;
  private final Set<String> only;

  private PackedGapsKitMain(final java.nio.file.Path directory, final int records, final int scale,
      final int loaded, final Set<String> only) {
    this.directory = directory;
    this.records = records;
    this.scale = scale;
    this.loaded = loaded;
    this.only = only;
  }

  public static void main(final String[] args) throws IOException {
    if (args.length < 3) {
      throw new IllegalArgumentException("store|run <directory> <records> [<scale> <loaded records> [case...]]");
    }
    BenchLogging.silenceRootLogger();
    final java.nio.file.Path directory = java.nio.file.Path.of(args[1]);
    final int records = Integer.parseInt(args[2]);
    if (args[0].equals("store")) {
      load(directory.resolve("store"), json(records, 0), true);
      return;
    }
    final Set<String> only = Set.copyOf(Arrays.asList(args).subList(5, args.length));
    final PackedGapsKitMain kit = new PackedGapsKitMain(directory, records, Integer.parseInt(args[3]), Integer.parseInt(args[4]), only);
    kit.reads();
    kit.cold();
    kit.commits();
    kit.loads();
  }

  // ---------------------------------------------------------------------------------------------
  // The store
  // ---------------------------------------------------------------------------------------------

  /**
   * Lists of about 100, 1,000 and a fifth of all keys: half of the records have one of many rare
   * values, three tenths one of fewer, a fifth the same one.
   */
  private static String value(final int records, final Random random) {
    final int kind = random.nextInt(10);
    if (kind < 2) {
      return "all";
    }
    return kind < 5
        ? "some" + random.nextInt(Math.max(1, records * 3 / 10_000))
        : "few" + random.nextInt(Math.max(1, records / 200));
  }

  private static String json(final int records, final long seed) {
    final Random random = new Random(seed);
    final StringBuilder json = new StringBuilder(records * 96).append('[');
    for (int recordNumber = 0; recordNumber < records; recordNumber++) {
      final int from = random.nextInt(DAYS);
      if (recordNumber > 0) {
        json.append(',');
      }
      json.append("{\"v\":\"")
          .append(value(records, random))
          .append("\",\"lo\":\"")
          .append(time(from))
          .append("\",\"hi\":\"")
          .append(time(from + 1 + random.nextInt(DAYS)))
          .append("\"}");
    }
    return json.append(']').toString();
  }

  private static String time(final int day) {
    return Instant.ofEpochSecond(START + day * DAY).toString();
  }

  private static Path<QNm> path(final String text) {
    return Path.parse(text, PathParser.Type.JSON);
  }

  private static Set<IndexDef> definitions() {
    return Set.of(IndexDefs.createNameIdxDef(0, IndexDef.DbType.JSON),
        IndexDefs.createPathIdxDef(Set.of(path("/[]/v")), 0, IndexDef.DbType.JSON),
        IndexDefs.createCASIdxDef(false, Type.STR, Set.of(path("/[]/v")), 0, IndexDef.DbType.JSON),
        IndexDefs.createValidTimeIdxDef(Set.of(path("/[]/lo"), path("/[]/hi")), 0, IndexDef.DbType.JSON));
  }

  /** Makes a store of one commit, with the indexes before the records or without any. */
  private static void load(final java.nio.file.Path store, final String json, final boolean indexes) {
    Databases.createJsonDatabase(new DatabaseConfiguration(store));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(store)) {
      final ResourceConfiguration.Builder resource = ResourceConfiguration.newBuilder(RESOURCE)
                                                                          .storageType(StorageType.FILE_CHANNEL)
                                                                          .buildPathSummary(true)
                                                                          .storeDiffs(false)
                                                                          .validTimePaths("lo", "hi");
      database.createResource(resource.build());
      try (JsonResourceSession session = database.beginResourceSession(RESOURCE);
          JsonNodeTrx writer = session.beginNodeTrx()) {
        if (indexes) {
          session.getWtxIndexController(writer.getRevisionNumber()).createIndexes(definitions(), writer);
        }
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json), JsonNodeTrx.Commit.NO);
        writer.commit();
      }
    }
  }

  // ---------------------------------------------------------------------------------------------
  // The cases
  // ---------------------------------------------------------------------------------------------

  /** Reads of an open store. Its index leaves are in memory; a list on a side page is read from the file each time. */
  private void reads() throws IOException {
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(directory.resolve("store"));
        JsonResourceSession session = database.beginResourceSession(RESOURCE);
        JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
      final JsonIndexController controller = session.getRtxIndexController(reader.getRevisionNumber());
      final int few = Math.max(1, records / 200);
      final int some = Math.max(1, records * 3 / 10_000);
      final CASFilter[] rare = new CASFilter[few];
      for (int value = 0; value < few; value++) {
        rare[value] = filter(controller, reader, "few" + value, SearchMode.EQUAL);
      }
      final CASFilter[] frequent = new CASFilter[some];
      for (int value = 0; value < some; value++) {
        frequent[value] = filter(controller, reader, "some" + value, SearchMode.EQUAL);
      }
      final CASFilter fifth = filter(controller, reader, "all", SearchMode.EQUAL);
      final CASFilter range = filter(controller, reader, "some", SearchMode.GREATER);
      measure("point lookup, list of 100", 60, 20, 2_000, number -> cas(controller, reader, rare[number % few]));
      measure("point lookup, list of 1,000", 60, 20, 300, number -> cas(controller, reader, frequent[number % some]));
      measure("point lookup, a fifth of all", 60, 20, 20, _ -> cas(controller, reader, fifth));
      measure("range, three tenths of all", 60, 20, 10, _ -> cas(controller, reader, range));
      measure("whole CAS index", 60, 20, 4, _ -> cas(controller, reader, null));
      final StorageEngineReader storage = reader.getStorageEngineReader();
      final IndexDef paths = controller.getIndexes().getIndexDef(0, IndexType.PATH);
      measure("whole PATH index", 150, 20, 4, _ -> sum(controller.openPathIndex(storage, paths, null)));
      final IndexDef names = controller.getIndexes().getIndexDef(PageConstants.JSON_NAME_INDEX_OFFSET, IndexType.NAME);
      measure("one name of the NAME index", 150, 20, 4,
          _ -> sum(controller.openNameIndex(storage, names, controller.createNameFilter(Set.of("v")))));
      final IntervalDomain domain = new IntervalDomain();
      final var tree = ValidTimeIntervalIndexFactory.createReaderTree(storage, 0, domain);
      measure("valid at an instant", 30, 20, 2 * DAYS, number -> {
        final long[] sum = new long[1];
        tree.stab(domain.point(Instant.ofEpochSecond(START + number % (2 * DAYS) * DAY + DAY / 2)),
            key -> sum[0] += key * key);
        return sum[0];
      });
    }
  }

  private static CASFilter filter(final JsonIndexController controller, final JsonNodeReadOnlyTrx reader,
      final String value, final SearchMode mode) {
    return controller.createCASFilter(Set.of("/[]/v"), new Str(value), mode, new JsonPCRCollector(reader));
  }

  private static long cas(final JsonIndexController controller, final JsonNodeReadOnlyTrx reader,
      final CASFilter filter) {
    return sum(controller.openCASIndex(reader.getStorageEngineReader(),
        controller.getIndexes().getIndexDef(0, IndexType.CAS), filter));
  }

  /** The keys of every index of the last revision, each one weighted by its place. */
  private static long answers(final java.nio.file.Path store) {
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(store);
        JsonResourceSession session = database.beginResourceSession(RESOURCE);
        JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
      final JsonIndexController controller = session.getRtxIndexController(reader.getRevisionNumber());
      final StorageEngineReader storage = reader.getStorageEngineReader();
      final IndexDef paths = controller.getIndexes().getIndexDef(0, IndexType.PATH);
      final IndexDef names = controller.getIndexes().getIndexDef(PageConstants.JSON_NAME_INDEX_OFFSET, IndexType.NAME);
      return 31 * (31 * cas(controller, reader, null) + sum(controller.openPathIndex(storage, paths, null)))
          + sum(controller.openNameIndex(storage, names, controller.createNameFilter(Set.of("v", "lo", "hi"))));
    }
  }

  private static long sum(final Iterator<NodeReferences> lists) {
    long sum = 0;
    while (lists.hasNext()) {
      final LongIterator keys = lists.next().getNodeKeys().getLongIterator();
      while (keys.hasNext()) {
        sum = 31 * sum + keys.next();
      }
    }
    return sum;
  }

  /** Opens the store with empty caches for each read; the pages come from the file. */
  private void cold() throws IOException {
    measure("open, then a list of 1,000", 150, 40, 2, number -> cold("some" + number % 3, SearchMode.EQUAL));
    measure("open, then a range", 150, 40, 1, _ -> cold("some", SearchMode.GREATER));
  }

  private long cold(final String value, final SearchMode mode) {
    Databases.clearGlobalCaches();
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(directory.resolve("store"));
        JsonResourceSession session = database.beginResourceSession(RESOURCE);
        JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
      final JsonIndexController controller = session.getRtxIndexController(reader.getRevisionNumber());
      return cas(controller, reader, filter(controller, reader, value, mode));
    }
  }

  /** Commits that change one value, and with it one key in two lists. */
  private void commits() throws IOException {
    for (final int changes : new int[] {1, 100}) {
      final String name = changes == 1
          ? "commit that changes one key"
          : "commit that changes 100 keys";
      if (skips(name)) {
        continue;
      }
      final java.nio.file.Path store = directory.resolve("commits");
      removed(store);
      copy(directory.resolve("store"), store);
      Databases.clearGlobalCaches();
      try (Database<JsonResourceSession> database = Databases.openJsonDatabase(store);
          JsonResourceSession session = database.beginResourceSession(RESOURCE);
          JsonNodeTrx writer = session.beginNodeTrx()) {
        final List<Long> keys = new ArrayList<>(records);
        writer.moveToDocumentRoot();
        writer.moveToFirstChild();
        writer.moveToFirstChild();
        do {
          final long key = writer.getNodeKey();
          writer.moveToFirstChild();
          keys.add(writer.getNodeKey());
          writer.moveTo(key);
        } while (writer.moveToRightSibling());
        final Random random = new Random(1);
        // The small commit takes longest to be compiled: its code runs least often.
        measure(name, changes == 1
            ? 500
            : 150, 100, 1, _ -> {
          for (int change = 0; change < changes; change++) {
            writer.moveTo(keys.get(random.nextInt(keys.size())));
            writer.setStringValue(value(records, random));
          }
          writer.commit();
          return writer.getRevisionNumber();
        }, store);
      }
      Databases.clearGlobalCaches();
      System.out.println("ANSWER\t" + name + '\t' + answers(store));
      removed(store);
    }
  }

  private void loads() throws IOException {
    final String json = json(loaded, 2);
    final java.nio.file.Path store = directory.resolve("load");
    removed(store);
    measureWithRemoval("load with four indexes", 8, 9, store, () -> {
    }, () -> load(store, json, true));
    measureWithRemoval("indexes built afterwards", 8, 9, store, () -> load(store, json, false), () -> {
      try (Database<JsonResourceSession> database = Databases.openJsonDatabase(store);
          JsonResourceSession session = database.beginResourceSession(RESOURCE);
          JsonNodeTrx writer = session.beginNodeTrx()) {
        session.getWtxIndexController(writer.getRevisionNumber()).createIndexes(definitions(), writer);
        writer.commit();
      }
    });
  }

  // ---------------------------------------------------------------------------------------------
  // Measuring
  // ---------------------------------------------------------------------------------------------

  private boolean skips(final String name) {
    return !only.isEmpty() && !only.contains(name);
  }

  private void measure(final String name, final int warmRounds, final int rounds, final int operations,
      final Operation operation) throws IOException {
    measure(name, warmRounds, rounds, operations, operation, null);
  }

  private void measure(final String name, final int warmRounds, final int rounds, final int operations,
      final Operation operation, final java.nio.file.Path grows) throws IOException {
    if (skips(name)) {
      return;
    }
    int number = 0;
    for (int round = scaled(warmRounds); round > 0; round--) {
      for (int done = 0; done < operations; done++) {
        operation.run(number++);
      }
    }
    final int measured = scaled(rounds);
    final long[] times = new long[measured];
    long answers = 0;
    final long size = grows == null
        ? 0
        : dataBytes(grows);
    final long reads = pageReads();
    final long allocated = THREADS.getTotalThreadAllocatedBytes();
    for (int round = 0; round < measured; round++) {
      final long began = System.nanoTime();
      for (int done = 0; done < operations; done++) {
        answers = 31 * answers + operation.run(number++);
      }
      times[round] = System.nanoTime() - began;
    }
    final long allocatedAfter = THREADS.getTotalThreadAllocatedBytes();
    final long all = (long) measured * operations;
    report(name, all, middle(times) / (double) operations, (allocatedAfter - allocated) / (double) all,
        (pageReads() - reads) / (double) all, grows == null
            ? 0
            : (dataBytes(grows) - size) / (double) all, answers);
  }

  /** An operation that needs a store of its own each time. Only {@code operation} is measured. */
  private void measureWithRemoval(final String name, final int warmRounds, final int rounds,
      final java.nio.file.Path store, final Runnable before, final Runnable operation) throws IOException {
    if (skips(name)) {
      return;
    }
    final int warm = scaled(warmRounds);
    final int measured = scaled(rounds);
    final long[] times = new long[measured];
    long allocated = 0;
    long answers = 0;
    long reads = 0;
    long bytes = 0;
    for (int round = -warm; round < measured; round++) {
      before.run();
      Databases.clearGlobalCaches();
      final long size = Files.exists(store)
          ? dataBytes(store)
          : 0;
      final long readsBefore = pageReads();
      final long allocatedBefore = THREADS.getTotalThreadAllocatedBytes();
      final long began = System.nanoTime();
      operation.run();
      final long time = System.nanoTime() - began;
      final long allocatedAfter = THREADS.getTotalThreadAllocatedBytes();
      if (round >= 0) {
        times[round] = time;
        allocated += allocatedAfter - allocatedBefore;
        reads += pageReads() - readsBefore;
        bytes += dataBytes(store) - size;
      }
      Databases.clearGlobalCaches();
      if (round == measured - 1) {
        answers = answers(store);
        Databases.clearGlobalCaches();
      }
      removed(store);
    }
    report(name, measured, middle(times), allocated / (double) measured, reads / (double) measured,
        bytes / (double) measured, answers);
  }

  private int scaled(final int rounds) {
    return Math.max(1, rounds * scale / 100);
  }

  private static long middle(final long[] times) {
    final long[] sorted = times.clone();
    Arrays.sort(sorted);
    return sorted[sorted.length / 2];
  }

  private static long pageReads() {
    return Allocators.getInstance().scratchStats().acquisitions(ScratchUse.READ);
  }

  private static void report(final String name, final long operations, final double nanoseconds,
      final double allocated, final double reads, final double bytes, final long answers) {
    System.out.println(String.format(Locale.ROOT, "CASE\t%s\t%d\t%.1f\t%.1f\t%.3f\t%.1f\t%d", name, operations,
        nanoseconds, allocated, reads, bytes, answers));
  }

  /** The bytes of the data file up to its last one that is not zero: the file grows ahead of its content. */
  private static long dataBytes(final java.nio.file.Path store) throws IOException {
    final java.nio.file.Path data;
    try (Stream<java.nio.file.Path> files = Files.walk(store)) {
      data = files.filter(file -> file.endsWith("sirix.data")).findFirst().orElseThrow();
    }
    final ByteBuffer block = ByteBuffer.allocate(1 << 16);
    try (FileChannel channel = FileChannel.open(data)) {
      for (long end = channel.size(); end > 0;) {
        final long start = Math.max(0, end - block.capacity());
        block.clear().limit((int) (end - start));
        while (block.hasRemaining()) {
          if (channel.read(block, start + block.position()) < 0) {
            throw new EOFException(data.toString());
          }
        }
        for (int index = block.limit() - 1; index >= 0; index--) {
          if (block.get(index) != 0) {
            return start + index + 1;
          }
        }
        end = start;
      }
      return 0;
    }
  }

  private static void copy(final java.nio.file.Path from, final java.nio.file.Path to) throws IOException {
    try (Stream<java.nio.file.Path> files = Files.walk(from)) {
      for (final java.nio.file.Path file : files.toList()) {
        Files.copy(file, to.resolve(from.relativize(file).toString()));
      }
    }
  }

  private static void removed(final java.nio.file.Path store) throws IOException {
    if (!Files.exists(store)) {
      return;
    }
    final List<java.nio.file.Path> files;
    try (Stream<java.nio.file.Path> all = Files.walk(store)) {
      files = new ArrayList<>(all.toList());
    }
    Collections.reverse(files);
    for (final java.nio.file.Path file : files) {
      Files.delete(file);
    }
  }
}
