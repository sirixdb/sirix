/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import com.sun.management.ThreadMXBean;
import io.sirix.access.Databases;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.cache.IndexLogKey;
import io.sirix.index.IndexType;
import io.sirix.node.NodeKind;
import io.sirix.page.KeyValueLeafPage;

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Counts what {@link PackedLane} does for each row of the store that {@link GapTextReads} makes.
 *
 * <pre>
 * GapLaneReads callgrind|allocation &lt;database&gt; &lt;warmup&gt; &lt;field&gt; ...
 * </pre>
 */
public final class GapLaneReads {

  private record Column(RowPage page, long reference, int rows) {}

  private static final String[] OPERATIONS = {"open", "lengths", "select", "numbers"};
  private static final long[] TARGET = new long[RowRecords.SLOTS];
  private static final int[] SCALES = new int[RowRecords.SLOTS];

  private GapLaneReads() {}

  public static void main(final String[] args) throws IOException, InterruptedException {
    if (args.length < 4) {
      throw new IllegalArgumentException("callgrind|allocation <database> <warmup> <field> ...");
    }
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(Path.of(args[1]).toAbsolutePath());
        JsonResourceSession session = database.beginResourceSession("r");
        JsonNodeReadOnlyTrx cursor = session.beginNodeReadOnlyTrx()) {
      for (final String field : Arrays.asList(args).subList(3, args.length)) {
        count(cursor, field, args[0].equals("callgrind"), Integer.parseInt(args[2]));
      }
    }
    System.exit(0);
  }

  private static void count(final JsonNodeReadOnlyTrx cursor, final String field, final boolean callgrind,
      final int warmup) throws IOException, InterruptedException {
    final Map<String, Column> columns = new LinkedHashMap<>();
    byte[] constant = {'1'};
    boolean texts = false;
    long rows = 0;
    final RowRecord reader = new RowRecord();
    for (long key = 1; key <= cursor.getMaxNodeKey(); key++) {
      if (cursor.moveTo(key) && (cursor.getKind() == NodeKind.OBJECT_NAMED_STRING
          || cursor.getKind() == NodeKind.OBJECT_NAMED_NUMBER) && cursor.getName().getLocalName().equals(field)) {
        final KeyValueLeafPage page = (KeyValueLeafPage) cursor.getStorageEngineReader()
            .getRecordPage(new IndexLogKey(IndexType.DOCUMENT, key >> 10, -1, cursor.getRevisionNumber())).page();
        final RowPage rowPage = page.rows();
        if (rowPage == null || reader.moveTo(rowPage, (int) key & 1023) < 0) {
          throw new IllegalStateException("no row for " + key);
        }
        final long reference = reader.valueReference();
        columns.merge(page.getPageKey() + "/" + (reference >>> 10), new Column(rowPage, reference & -1024, 1),
            (known, one) -> new Column(known.page, known.reference, known.rows + 1));
        texts = cursor.getKind() == NodeKind.OBJECT_NAMED_STRING;
        if (rows++ == 0 && texts) {
          constant = cursor.getValueBytes();
        }
      }
    }
    final List<Column> all = new ArrayList<>(columns.values());
    final PackedLane lane = new PackedLane();
    if (!lane.open(all.getFirst().page, all.getFirst().reference)) {
      throw new IllegalStateException(field + " is not packed");
    }
    final boolean letters = lane.hasLetters();
    long sum = 0;
    for (int round = 0; round < warmup; round++) {
      for (int operation = 0; operation < OPERATIONS.length; operation++) {
        sum += run(lane, all, operation, constant, texts, letters);
      }
    }
    final ThreadMXBean thread = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    if (callgrind) {
      control("--instr=on");
    }
    for (int operation = 0; operation < OPERATIONS.length; operation++) {
      if (callgrind) {
        sum += run(lane, all, operation, constant, texts, letters);
        control("--zero");
      }
      final long before = thread.getCurrentThreadAllocatedBytes();
      sum += run(lane, all, operation, constant, texts, letters);
      final long allocated = thread.getCurrentThreadAllocatedBytes() - before;
      if (callgrind) {
        control("--dump=" + field + '/' + OPERATIONS[operation] + '/' + rows);
      } else {
        System.out.println("allocation " + field + '/' + OPERATIONS[operation] + ' ' + allocated + " bytes for " + rows
            + " rows of " + all.size() + " columns");
      }
    }
    if (callgrind) {
      control("--instr=off");
    }
    System.out.println("sum " + sum);
  }

  private static long run(final PackedLane lane, final List<Column> columns, final int operation, final byte[] constant,
      final boolean texts, final boolean letters) {
    long sum = 0;
    for (int i = 0; i < columns.size(); i++) {
      final Column column = columns.get(i);
      lane.open(column.page, column.reference);
      switch (operation) {
        case 1 -> {
          for (int row = 0; texts && row < column.rows; row++) {
            sum += lane.textOfRow(row) >>> 32;
          }
        }
        case 2 -> {
          if (texts) {
            lane.selectText(column.rows, constant, TARGET);
            sum += TARGET[0];
          }
        }
        case 3 -> {
          if (!texts) {
            lane.decimals(column.rows, TARGET, SCALES);
            sum += TARGET[0] + SCALES[0];
          } else if (!letters) {
            lane.numbers(column.rows, TARGET);
            sum += TARGET[0];
          }
        }
        default -> sum++;
      }
    }
    return sum;
  }

  private static void control(final String command) throws IOException, InterruptedException {
    final Process process =
        new ProcessBuilder("callgrind_control", command, Long.toString(ProcessHandle.current().pid())).inheritIO().start();
    if (!process.waitFor(2, TimeUnit.MINUTES) || process.exitValue() != 0) {
      process.destroyForcibly();
      throw new IllegalStateException("callgrind_control " + command + " failed");
    }
  }
}
