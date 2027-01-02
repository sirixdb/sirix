/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.budget;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.axis.AbstractTemporalAxis;
import io.sirix.axis.IncludeSelf;
import io.sirix.axis.temporal.AllTimeAxis;
import io.sirix.axis.temporal.FirstAxis;
import io.sirix.axis.temporal.FutureAxis;
import io.sirix.axis.temporal.LastAxis;
import io.sirix.axis.temporal.NextAxis;
import io.sirix.axis.temporal.PastAxis;
import io.sirix.axis.temporal.PreviousAxis;
import io.sirix.node.NodeKind;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.VersioningType;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * What the axes cost that go from one revision of a node to others: next, previous, first, last, past, future and all
 * times. Used like {@link RowReadCounts}. The store has the first lines of a file, each a JSON object, as one array, and
 * eight more revisions with a change on every page. An axis starts at a node of the middle revision, which a cursor holds, and
 * each node that it gives is read: its key, its name and the text if it has one.
 *
 * <pre>
 *   RowRevisionCounts callgrind|allocation SLOTTED|ROWS PAGE|STORE LINES RECORDS WARMUP BATCHES
 * </pre>
 *
 * The unit is a node that an axis gave. PAGE starts at nodes of one page, STORE at nodes of all pages.
 */
public final class RowRevisionCounts {

  private static final int PAGE = 1_024;
  private static final int CHANGES = 8;
  private static final int STARTS = 64;

  @FunctionalInterface
  private interface Kind {
    AbstractTemporalAxis<JsonNodeReadOnlyTrx, JsonNodeTrx> from(JsonNodeReadOnlyTrx cursor);
  }

  private RowRevisionCounts() {}

  private static void write(final Path file, final Path lines, final int records) throws Exception {
    final String document;
    try (final Stream<String> objects = Files.lines(lines)) {
      document = objects.limit(records).collect(Collectors.joining(",", "[", "]"));
    }
    Databases.createJsonDatabase(new DatabaseConfiguration(file));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(file)) {
      database.createResource(ResourceConfiguration.newBuilder("resource")
                                                   .versioningApproach(VersioningType.SLIDING_SNAPSHOT)
                                                   .maxNumberOfRevisionsToRestore(3)
                                                   .build());
      try (final JsonResourceSession session = database.beginResourceSession("resource");
          final JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(document));
        for (int revision = 0; revision < CHANGES; revision++) {
          for (long key = 100L + revision; key < writer.getMaxNodeKey(); key += PAGE) {
            long text = key;
            while (text <= writer.getMaxNodeKey()
                && (!writer.moveTo(text) || writer.getKind() != NodeKind.OBJECT_NAMED_STRING)) {
              text++;
            }
            if (text <= writer.getMaxNodeKey()) {
              writer.setStringValue("changed " + key + " in " + revision);
            }
          }
          writer.commit();
        }
      }
    }
    Databases.clearGlobalCaches();
  }

  /** Go along the axis from each start, and return how many nodes it gave. */
  private static long run(final Kind kind, final JsonNodeReadOnlyTrx cursor, final long[] starts) {
    long nodes = 0;
    long read = 0;
    for (final long start : starts) {
      if (!cursor.moveTo(start)) {
        throw new IllegalStateException("no node " + start);
      }
      try (final AbstractTemporalAxis<JsonNodeReadOnlyTrx, JsonNodeTrx> axis = kind.from(cursor)) {
        while (axis.hasNext()) {
          try (final JsonNodeReadOnlyTrx reached = axis.next()) {
            nodes++;
            read += reached.getNodeKey() + reached.getNameKey();
            if (reached.getKind() == NodeKind.OBJECT_NAMED_STRING) {
              read += reached.getValue().length();
            }
          }
        }
      }
    }
    if (nodes == 0 || read == 0) {
      throw new IllegalStateException("nothing was read");
    }
    return nodes;
  }

  private static Map<String, Kind> axes(final JsonResourceSession session) {
    final Map<String, Kind> axes = new LinkedHashMap<>();
    axes.put("next", cursor -> new NextAxis<>(session, cursor));
    axes.put("previous", cursor -> new PreviousAxis<>(session, cursor));
    axes.put("first", cursor -> new FirstAxis<>(session, cursor));
    axes.put("last", cursor -> new LastAxis<>(session, cursor));
    axes.put("past", cursor -> new PastAxis<>(session, cursor, IncludeSelf.YES));
    axes.put("future", cursor -> new FutureAxis<>(session, cursor, IncludeSelf.YES));
    axes.put("all-times", cursor -> new AllTimeAxis<>(session, cursor));
    return axes;
  }

  public static void main(final String[] arguments) throws Exception {
    if (arguments.length != 7) {
      throw new IllegalArgumentException("callgrind|allocation SLOTTED|ROWS PAGE|STORE LINES RECORDS WARMUP BATCHES");
    }
    final boolean callgrind = arguments[0].equals("callgrind");
    final int warmup = Integer.parseInt(arguments[5]);
    final int batches = Integer.parseInt(arguments[6]);
    final Path directory = Files.createTempDirectory("row-revision-counts");
    final Path file = directory.resolve("db");
    try (final AutoCloseable _ = RowReadCounts.form(arguments[1])) {
      write(file, Path.of(arguments[3]), Integer.parseInt(arguments[4]));
    }
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(file);
        final JsonResourceSession session = database.beginResourceSession("resource");
        final JsonNodeReadOnlyTrx cursor =
            session.beginNodeReadOnlyTrx(session.getMostRecentRevisionNumber() / 2 + 1)) {
      final long pages = cursor.getMaxNodeKey() / PAGE;
      final long page = pages / 2 * PAGE;
      final boolean one = arguments[2].equals("PAGE");
      final long[] starts = new SplittableRandom(20_270_102).longs(STARTS, one
          ? page
          : 1, one
              ? page + PAGE
              : pages * PAGE).toArray();
      final Map<String, Kind> axes = axes(session);
      for (int part = 0; part < 4; part++) {
        RowReadCounts.settle(() -> {
          for (int round = 0; round < warmup / 4; round++) {
            for (final Kind kind : axes.values()) {
              run(kind, cursor, starts);
            }
          }
        });
      }
      if (callgrind) {
        // The first commands for callgrind run code that no compiler has seen, which would stand in the count of the first axis.
        for (int round = 0; round < 3; round++) {
          RowReadCounts.control("--instr=on");
          run(axes.get("next"), cursor, starts);
          RowReadCounts.control("--dump=warm");
          RowReadCounts.control("--instr=off");
        }
      }
      for (final Map.Entry<String, Kind> axis : axes.entrySet()) {
        RowReadCounts.settle(() -> {
          for (int round = 0; round < 10; round++) {
            run(axis.getValue(), cursor, starts);
          }
        });
        long nodes = 0;
        if (callgrind) {
          System.gc();
          RowReadCounts.control("--instr=on");
          run(axis.getValue(), cursor, starts); // the simulated caches start empty
          RowReadCounts.control("--dump=warm"); // zero would leave what the compiler thread has done so far in the count
          final long compilation = RowReadCounts.compilation();
          for (int batch = 0; batch < batches; batch++) {
            nodes += run(axis.getValue(), cursor, starts);
          }
          RowReadCounts.requireNoCompilation(compilation, axis.getKey());
          RowReadCounts.control("--dump=" + axis.getKey() + "/" + nodes);
          RowReadCounts.control("--instr=off");
        } else {
          final long before = RowReadCounts.allocated();
          for (int batch = 0; batch < batches; batch++) {
            nodes += run(axis.getValue(), cursor, starts);
          }
          System.out.println("allocation " + arguments[1] + " " + axis.getKey() + " "
              + (RowReadCounts.allocated() - before) / (double) nodes);
        }
      }
    }
    Databases.removeDatabase(file);
    Files.delete(directory);
  }
}
