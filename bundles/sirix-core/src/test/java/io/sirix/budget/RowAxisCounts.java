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
import io.sirix.axis.AbstractAxis;
import io.sirix.axis.AncestorAxis;
import io.sirix.axis.ChildAxis;
import io.sirix.axis.DescendantAxis;
import io.sirix.axis.FollowingAxis;
import io.sirix.axis.FollowingSiblingAxis;
import io.sirix.axis.LevelOrderAxis;
import io.sirix.axis.PostOrderAxis;
import io.sirix.axis.PrecedingAxis;
import io.sirix.axis.PrecedingSiblingAxis;
import io.sirix.node.NodeKind;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.VersioningType;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.LongFunction;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * What a step of a whole axis costs, in the slotted form and in rows. A program and not a test: it runs under
 * {@code callgrind} like {@link RowReadCounts}. The store has the first lines of a file, each a JSON object, as one
 * array, and two more revisions with a change on every page. An axis goes over all of it, or over one page that the
 * cursor holds, with a read-only transaction or with one that writes and has changed nothing.
 *
 * <p>
 * The unit is a node that the axis gave. {@code docs/ROW_FORM_BUILD.md} has the numbers.
 * </p>
 */
final class RowAxisCounts {

  private static final int PAGE = 1_024;

  /** An axis, and the nodes to start it at. */
  record Walk(LongFunction<AbstractAxis> axis, long[] starts) {
  }

  private RowAxisCounts() {}

  private static void write(final Path file, final Path lines, final int records) throws IOException {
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
        for (int revision = 0; revision < 2; revision++) {
          for (long key = 100L + revision; key < writer.getMaxNodeKey(); key += PAGE) {
            long text = key;
            while (text <= writer.getMaxNodeKey()
                && (!writer.moveTo(text) || writer.getKind() != NodeKind.OBJECT_NAMED_STRING)) {
              text++;
            }
            if (text <= writer.getMaxNodeKey()) {
              writer.setStringValue("changed " + key);
            }
          }
          writer.commit();
        }
      }
    }
    Databases.clearGlobalCaches();
  }

  private static long[] of(final List<Long> keys) {
    return keys.stream().mapToLong(Long::longValue).toArray();
  }

  static Map<String, Walk> walks(final JsonNodeReadOnlyTrx cursor, final long from, final long to) {
    final List<Long> all = new ArrayList<>();
    final List<Long> parents = new ArrayList<>();
    final List<Long> first = new ArrayList<>();
    final List<Long> last = new ArrayList<>();
    for (long key = Math.max(from, 1); key < to; key++) {
      if (!cursor.moveTo(key)) {
        throw new IllegalStateException("no node " + key);
      }
      all.add(key);
      if (cursor.hasFirstChild() && cursor.getFirstChildKey() < to && cursor.getLastChildKey() < to) {
        parents.add(key);
        first.add(cursor.getFirstChildKey());
        last.add(cursor.getLastChildKey());
      }
    }
    final boolean whole = from == 0;
    // On one page the axes that go over a tree start at the subtrees that are there.
    final List<Long> tops = new ArrayList<>();
    long end = -1;
    for (final long parent : parents) {
      if (parent > end) {
        tops.add(parent);
        end = last.get(parents.indexOf(parent));
      }
    }
    final long[] trees = whole
        ? new long[] {0}
        : of(tops);
    final Map<String, Walk> walks = new LinkedHashMap<>();
    walks.put("child", new Walk(_ -> new ChildAxis(cursor), of(parents)));
    walks.put("descendant", new Walk(_ -> new DescendantAxis(cursor), trees));
    walks.put("following", new Walk(_ -> new FollowingAxis(cursor), new long[] {of(first)[whole
        ? 1
        : 0]}));
    walks.put("preceding", new Walk(_ -> new PrecedingAxis(cursor), new long[] {of(last)[last.size() - 1]}));
    walks.put("following-sibling", new Walk(_ -> new FollowingSiblingAxis(cursor), of(first)));
    walks.put("preceding-sibling", new Walk(_ -> new PrecedingSiblingAxis(cursor), of(last)));
    walks.put("ancestor", new Walk(_ -> new AncestorAxis(cursor), of(all)));
    walks.put("post-order", new Walk(_ -> new PostOrderAxis(cursor), trees));
    walks.put("level-order", new Walk(_ -> LevelOrderAxis.newBuilder(cursor).build(), trees));
    return walks;
  }

  /** Go along an axis from each start until it ends or leaves the keys that count, and return how many nodes it gave. */
  static long run(final Walk walk, final JsonNodeReadOnlyTrx cursor, final long from, final long to) {
    long nodes = 0;
    for (final long start : walk.starts) {
      if (!cursor.moveTo(start)) {
        throw new IllegalStateException("no node " + start);
      }
      final AbstractAxis axis = walk.axis.apply(start);
      while (axis.hasNext()) {
        final long key = axis.peek();
        if (key < from || key >= to) {
          break;
        }
        axis.nextLong();
        nodes++;
      }
    }
    return nodes;
  }

  public static void main(final String[] arguments) throws Exception {
    if (arguments.length != 7) {
      throw new IllegalArgumentException("SLOTTED|ROWS READ|WRITE STORE|PAGE LINES RECORDS WARMUP BATCHES");
    }
    final int warmup = Integer.parseInt(arguments[5]);
    final int batches = Integer.parseInt(arguments[6]);
    final Path directory = Files.createTempDirectory("row-axis-counts");
    final Path file = directory.resolve("db");
    final Path lines = Path.of(arguments[3]);
    final int records = Integer.parseInt(arguments[4]);
    if (arguments[0].equals("ROWS")) {
      // By name, for this class is also compiled against commits that have no rows.
      try (final AutoCloseable _ = (AutoCloseable) Class.forName("io.sirix.access.trx.page.RowPagesSwitch")
                                                        .getMethod("on")
                                                        .invoke(null)) {
        write(file, lines, records);
      }
    } else {
      write(file, lines, records);
    }
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(file);
        final JsonResourceSession session = database.beginResourceSession("resource");
        final JsonNodeReadOnlyTrx cursor = arguments[1].equals("WRITE")
            ? session.beginNodeTrx()
            : session.beginNodeReadOnlyTrx()) {
      final long max = cursor.getMaxNodeKey();
      final boolean whole = arguments[2].equals("STORE");
      final long from = whole
          ? 0
          : max / PAGE / 2 * PAGE;
      final long to = whole
          ? max + 1
          : from + PAGE;
      final Map<String, Walk> walks = walks(cursor, from, to);
      for (int round = 0; round < warmup; round++) {
        for (final Walk walk : walks.values()) {
          run(walk, cursor, from, to);
        }
      }
      control("--instr=on");
      control("--dump=settle");
      control("--instr=off");
      for (final Map.Entry<String, Walk> walk : walks.entrySet()) {
        // Alone, too: the compiler looks at a walk again when no other one comes between, and that must not be counted.
        for (int round = 0; round <= warmup; round++) {
          run(walk.getValue(), cursor, from, to);
        }
        System.gc();
        control("--instr=on");
        run(walk.getValue(), cursor, from, to);
        control("--dump=warm"); // zero would leave what the compiler thread has done so far in the count
        long nodes = 0;
        for (int batch = 0; batch < batches; batch++) {
          nodes += run(walk.getValue(), cursor, from, to);
        }
        control("--dump=" + walk.getKey() + "/" + nodes);
        control("--instr=off");
      }
    }
    Databases.removeDatabase(file);
    Files.delete(directory);
  }

  private static void control(final String command) throws IOException, InterruptedException {
    final Process process =
        new ProcessBuilder("callgrind_control", command, Long.toString(ProcessHandle.current().pid())).inheritIO()
                                                                                                      .start();
    if (!process.waitFor(5, TimeUnit.MINUTES) || process.exitValue() != 0) {
      process.destroyForcibly();
      throw new IllegalStateException("callgrind_control " + command + " failed");
    }
  }
}
