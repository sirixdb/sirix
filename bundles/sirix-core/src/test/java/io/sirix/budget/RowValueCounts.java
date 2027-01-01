/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.budget;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.FusedStringCursor;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.Constants;
import io.sirix.settings.VersioningType;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.SplittableRandom;

import static io.sirix.budget.RowReadCounts.OPERATIONS;

/**
 * What each way to read a value costs on the page that the cursor holds: as a string, as an array of bytes, into a buffer
 * and by a comparison, for a text and for each form of a time. Used like {@link RowReadCounts}, which has the moves and the
 * other reads, also against a commit that has no rows.
 *
 * <pre>
 *   RowValueCounts callgrind|allocation SLOTTED|ROWS RECORDS WARMUP BATCHES
 * </pre>
 */
public final class RowValueCounts {

  private static final int PAGE = 1 << Constants.NDP_NODE_COUNT_EXPONENT;
  private static final String[] TEXTS = {"name", "day", "at", "blank", "zulu", "millis"};

  @FunctionalInterface
  private interface Operation {
    long run(JsonNodeReadOnlyTrx cursor, int index);
  }

  /** One way to read one kind of value, which finds the node and what it asks for by the index. */
  private record Work(Operation operation) {
  }

  private RowValueCounts() {}

  private static String document(final int records) {
    final StringBuilder document = new StringBuilder(records * 260).append('[');
    for (int i = 0; i < records; i++) {
      final String day = String.format(Locale.ROOT, "2024-%02d-%02d", 1 + i % 12, 1 + i % 28);
      final String clock = String.format(Locale.ROOT, "%02d:%02d:%02d", i % 24, i * 7 % 60, i * 13 % 60);
      document.append(i == 0
          ? "{"
          : ",{").append("\"name\":\"record number ").append(1_000 + i).append("\",\"day\":\"").append(day);
      document.append("\",\"at\":\"").append(day).append('T').append(clock);
      document.append("\",\"blank\":\"").append(day).append(' ').append(clock);
      document.append("\",\"zulu\":\"").append(day).append('T').append(clock).append('Z');
      document.append("\",\"millis\":\"").append(day).append('T').append(clock);
      document.append(String.format(Locale.ROOT, ".%03dZ", i * 17 % 1_000));
      document.append("\",\"open\":").append((i & 1) == 0).append(",\"count\":").append(i % 997);
      document.append(",\"large\":").append(5_000_000_000L + 3L * i).append(",\"price\":").append(i % 97).append(".25");
      document.append(",\"list\":[\"record number ").append(1_000 + i).append("\",\"").append(day).append('T');
      document.append(clock).append("Z\"]}");
    }
    return document.append(']').toString();
  }

  private static void write(final Path file, final int records) {
    Databases.createJsonDatabase(new DatabaseConfiguration(file));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(file)) {
      database.createResource(ResourceConfiguration.newBuilder("resource")
                                                   .versioningApproach(VersioningType.SLIDING_SNAPSHOT)
                                                   .maxNumberOfRevisionsToRestore(3)
                                                   .build());
      try (final JsonResourceSession session = database.beginResourceSession("resource");
          final JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(document(records)));
        writer.commit();
      }
    }
    Databases.clearGlobalCaches();
  }

  private static void move(final JsonNodeReadOnlyTrx cursor, final long key) {
    if (!cursor.moveTo(key)) {
      throw new IllegalStateException("no node " + key);
    }
  }

  /** The nodes of one field of the records that start on one page from the middle, in any order. */
  private static long[] keys(final JsonNodeReadOnlyTrx cursor, final String field, final int item) {
    final long first = cursor.getMaxNodeKey() / 2 / PAGE * PAGE;
    final long[] found = new long[PAGE];
    int count = 0;
    for (long key = first; key < first + PAGE; key++) {
      move(cursor, key);
      if (cursor.getName() != null && cursor.getName().getLocalName().equals(field)) {
        if (item >= 0) {
          if (!cursor.moveToFirstChild() || item > 0 && !cursor.moveToRightSibling()) {
            throw new IllegalStateException("no item");
          }
        }
        if (cursor.getNodeKey() < first + PAGE) {
          found[count++] = cursor.getNodeKey();
        }
      }
    }
    final SplittableRandom random = new SplittableRandom(20_270_101);
    final long[] keys = new long[OPERATIONS];
    for (int i = 0; i < keys.length; i++) {
      keys[i] = found[random.nextInt(count)];
    }
    return keys;
  }

  private static void texts(final Map<String, Work> works, final JsonNodeReadOnlyTrx cursor, final String field,
      final int item) {
    final long[] keys = keys(cursor, field, item);
    final byte[][] same = new byte[keys.length][];
    final byte[][] other = new byte[keys.length][];
    for (int i = 0; i < keys.length; i++) {
      move(cursor, keys[i]);
      same[i] = cursor.getValue().getBytes(StandardCharsets.UTF_8);
      other[i] = same[i].clone();
      other[i][9]++;
    }
    final String name = item < 0
        ? field
        : "item-" + item;
    works.put(name + ":move", new Work((on, i) -> {
      move(on, keys[i]);
      return on.getNodeKey();
    }));
    works.put(name + ":string", new Work((on, i) -> {
      move(on, keys[i]);
      return on.getValue().length();
    }));
    works.put(name + ":bytes", new Work((on, i) -> {
      move(on, keys[i]);
      return on.getValueBytes().length;
    }));
    works.put(name + ":equals", new Work((on, i) -> {
      move(on, keys[i]);
      return on.valueEquals(same[i])
          ? 1
          : 0;
    }));
    works.put(name + ":equals-not", new Work((on, i) -> {
      move(on, keys[i]);
      return on.valueEquals(other[i])
          ? 1
          : 0;
    }));
    if (item < 0) {
      final byte[] buffer = new byte[64];
      works.put(name + ":copy", new Work((on, i) -> {
        move(on, keys[i]);
        return ((FusedStringCursor) on).readFusedStringUtf8(buffer);
      }));
    }
  }

  private static Map<String, Work> works(final JsonNodeReadOnlyTrx cursor) {
    final Map<String, Work> works = new LinkedHashMap<>();
    for (final String field : TEXTS) {
      texts(works, cursor, field, -1);
    }
    texts(works, cursor, "list", 0);
    texts(works, cursor, "list", 1);
    final long[] booleans = keys(cursor, "open", -1);
    works.put("open:boolean", new Work((on, i) -> {
      move(on, booleans[i]);
      return on.getBooleanValue()
          ? 1
          : 0;
    }));
    for (final String field : new String[] {"count", "large", "price"}) {
      final long[] keys = keys(cursor, field, -1);
      works.put(field + ":number", new Work((on, i) -> {
        move(on, keys[i]);
        return on.getNumberValue().intValue();
      }));
      works.put(field + ":string", new Work((on, i) -> {
        move(on, keys[i]);
        return on.getValue().length();
      }));
    }
    return works;
  }

  private static long run(final Work work, final JsonNodeReadOnlyTrx cursor) {
    long sum = 0;
    final Operation operation = work.operation;
    for (int i = 0; i < OPERATIONS; i++) {
      sum += operation.run(cursor, i);
    }
    return sum;
  }

  public static void main(final String[] arguments) throws Exception {
    if (arguments.length != 5) {
      throw new IllegalArgumentException("callgrind|allocation SLOTTED|ROWS RECORDS WARMUP BATCHES");
    }
    final boolean callgrind = arguments[0].equals("callgrind");
    final int warmup = Integer.parseInt(arguments[3]);
    final int batches = Integer.parseInt(arguments[4]);
    final Path directory = Files.createTempDirectory("row-value-counts");
    final Path file = directory.resolve("db");
    try (final AutoCloseable _ = RowReadCounts.form(arguments[1])) {
      write(file, Integer.parseInt(arguments[2]));
    }
    long sum = 0;
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(file);
        final JsonResourceSession session = database.beginResourceSession("resource");
        final JsonNodeReadOnlyTrx cursor = session.beginNodeReadOnlyTrx()) {
      final Map<String, Work> works = works(cursor);
      for (int part = 0; part < 4; part++) {
        RowReadCounts.settle(() -> {
          for (int round = 0; round < warmup / 4; round++) {
            for (final Work work : works.values()) {
              run(work, cursor);
            }
          }
        });
      }
      for (final Map.Entry<String, Work> work : works.entrySet()) {
        RowReadCounts.settle(() -> {
          for (int round = 0; round < 10; round++) {
            run(work.getValue(), cursor);
          }
        });
        if (callgrind) {
          System.gc();
          final long collections = RowReadCounts.collections();
          RowReadCounts.control("--instr=on");
          // The simulated caches start empty; what fills them belongs to no operation.
          sum += run(work.getValue(), cursor);
          RowReadCounts.control("--dump=warm"); // zero would leave what the compiler thread has done so far in the count
          final long compilation = RowReadCounts.compilation();
          for (int batch = 0; batch < batches; batch++) {
            sum += run(work.getValue(), cursor);
          }
          RowReadCounts.requireNoCompilation(compilation, work.getKey());
          RowReadCounts.control("--dump=" + work.getKey());
          RowReadCounts.control("--instr=off");
          if (RowReadCounts.collections() != collections) {
            throw new IllegalStateException("the garbage collector ran while " + work.getKey() + " was counted");
          }
        } else {
          final long before = RowReadCounts.allocated();
          for (int batch = 0; batch < batches; batch++) {
            sum += run(work.getValue(), cursor);
          }
          System.out.println("allocation " + arguments[1] + " " + work.getKey() + " "
              + (RowReadCounts.allocated() - before) / (double) ((long) batches * OPERATIONS));
        }
      }
    }
    Databases.removeDatabase(file);
    Files.delete(directory);
    System.out.println("sum " + sum);
  }
}
