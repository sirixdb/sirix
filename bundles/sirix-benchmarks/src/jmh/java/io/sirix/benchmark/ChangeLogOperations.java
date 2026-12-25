package io.sirix.benchmark;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.StorageEngineWriter;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.changelog.ChangeLogSlab;
import io.sirix.index.changelog.ChangeLogSlab.Entry;
import io.sirix.index.changelog.ChangeLogSlab.Row;
import io.sirix.index.changelog.ChangeLogStorage;
import io.sirix.io.StorageType;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;

/**
 * The single steps of the projection change log, each as one repeatable operation: encoding and
 * decoding a slab, committing and reading one, looking flags up, and keeping flags in one
 * maintenance. {@link #NAMES} includes the shapes that are worst for slabs stored as columns and
 * for flags stored in blocks. Uses only API that main at 1ca9f8879 has too, so that the same source
 * is built against either arm.
 *
 * <p>
 * Not thread-safe. An operation returns a value that depends on its work.
 * </p>
 */
public final class ChangeLogOperations implements AutoCloseable {
  /**
   * {@code encode-*} and {@code decode-*}: a slab of that many updates, or {@code insert}s, of 8
   * columns; {@code text} with four string columns, {@code shapes} with 64 columns and different
   * flags in every record, {@code outlier} with one value near 2^63 per column, {@code seconds} with
   * times of day. {@code flags-*}: 20,000 records whose keys lie 27 apart and which share few flag
   * rows. {@code rows-*}: 64 columns, keys 2 apart and a flag row of its own for every record, so
   * that rows lie outside part 0. {@code same} keeps the flags of a record, the usual update.
   * {@code write-*} commits a revision that has only such a slab, {@code read-*} reads one back with
   * empty caches; {@code long} has a text of its own of 300 characters before and after each change,
   * which no encoding here makes smaller, so that the slab lies in as many leaves as can be.
   */
  public static final List<String> NAMES = List.of("encode-1", "encode-20", "encode-200", "encode-5000",
      "encode-insert-5000", "encode-text-200", "encode-shapes-200", "encode-outlier-200", "encode-insert-outlier-200",
      "encode-seconds-5000", "decode-1", "decode-20", "decode-200", "decode-5000", "decode-insert-5000",
      "decode-text-200", "decode-shapes-200", "decode-outlier-200", "decode-insert-outlier-200", "decode-seconds-5000",
      "flags-found", "flags-absent", "flags-same-1", "flags-change-1", "flags-change-20", "flags-change-200",
      "flags-insert-remove-1", "flags-load-20000", "rows-found", "rows-absent", "rows-same-1", "rows-change-1",
      "rows-change-20", "rows-insert-remove-1", "rows-load-4096", "write-1", "write-200", "write-long-200", "read-1",
      "read-200", "read-long-200");

  private static final int RECORDS = 20_000;
  private static final int COLUMNS = 8;
  private static final int WIDE = 64;
  /** Nodes of one object in the store of the bitemporal kit. */
  private static final int GAP = 27;
  /** Revisions with a slab in the log that {@code read-*} reads from. */
  private static final int SLABS = 12;

  private final Path directory;
  private final String name;
  private final Runnable operation;
  private final Random random = new Random(7);
  private Database<JsonResourceSession> database;
  private JsonResourceSession session;
  private JsonNodeTrx writer;
  private ChangeLogStorage reading;
  private long sum;
  private long turn;
  private long slots;
  private long bytes;

  /**
   * @param directory a directory that does not exist, used by the operations that need a store
   * @param name one of {@link #NAMES}
   */
  public ChangeLogOperations(final Path directory, final String name) {
    if (!NAMES.contains(name)) {
      throw new IllegalArgumentException("Unknown operation " + name + ", expected one of " + NAMES);
    }
    this.directory = directory;
    this.name = name;
    final int dash = name.indexOf('-');
    final String shape = name.substring(dash + 1);
    operation = switch (name.substring(0, dash)) {
      case "encode" -> encode(slab(shape));
      case "decode" -> decode(slab(shape).encode());
      case "write" -> write(slab(shape));
      case "read" -> read(slab(shape));
      case "flags" -> flags(shape, COLUMNS, GAP);
      // Dense record keys and a flag row of its own for nearly every record.
      case "rows" -> flags(shape, WIDE, 2);
      default -> throw new AssertionError(name);
    };
  }

  /** Run the operation once. */
  public long run() {
    operation.run();
    return sum;
  }

  /** Slots written by the last operation, 0 for one that writes none. */
  public long slotsWritten() {
    return slots;
  }

  /**
   * Bytes of the slab of a slab operation or of the average commit of {@code write-*}, 0 for others.
   */
  public long slabBytes() {
    return turn != 0 && name.startsWith("write")
        ? (end() - bytes) / turn
        : bytes;
  }

  /** Where the pages of the last commit end. */
  private long end() {
    try (StorageEngineReader reader = session.beginStorageEngineReader()) {
      return reader.getReader().getRevisionFileData(reader.getActualRevisionRootPage().getRevision()).offset();
    }
  }

  private Runnable encode(final ChangeLogSlab slab) {
    bytes = slab.encode().length;
    return () -> sum += slab.encode().length;
  }

  private Runnable decode(final byte[] stored) {
    bytes = stored.length;
    return () -> sum += ChangeLogSlab.decode(stored).entries().size();
  }

  private Runnable write(final ChangeLogSlab slab) {
    openLog(slab.kinds().length).close();
    writer.commit();
    bytes = end();
    return () -> {
      commit(slab);
      turn++;
    };
  }

  private Runnable read(final ChangeLogSlab slab) {
    openLog(slab.kinds().length).close();
    writer.commit();
    final int first = writer.getRevisionNumber();
    for (int i = 0; i < SLABS; i++) {
      commit(slab);
    }
    bytes = slab.encode().length;
    return () -> {
      Databases.clearGlobalCaches();
      final int revision = first + (int) (turn++ % SLABS);
      try (StorageEngineReader reader = session.beginStorageEngineReader(revision)) {
        sum += ChangeLogStorage.read(reader, 0, revision).entries().size();
      }
    };
  }

  /** Commit a revision whose log has a slab with these entries. */
  private void commit(final ChangeLogSlab slab) {
    final int revision = writer.getRevisionNumber();
    try (ChangeLogStorage log = new ChangeLogStorage(writer.getStorageEngineWriter(), 0)) {
      log.write(new ChangeLogSlab(0, revision, revision - 1, slab.kinds(), slab.entries()));
      slots = log.slotsWritten();
    }
    writer.commit();
  }

  private static ChangeLogSlab slab(final String shape) {
    final int dash = shape.lastIndexOf('-');
    final int count = Integer.parseInt(shape.substring(dash + 1));
    final String kind = dash < 0
        ? "update"
        : shape.substring(0, dash);
    final Random random = new Random(5);
    final int columns = kind.equals("shapes")
        ? WIDE
        : COLUMNS;
    final byte[] kinds = new byte[columns];
    Arrays.fill(kinds, ChangeLogSlab.LONG);
    kinds[columns - 2] = ChangeLogSlab.TIMESTAMP;
    kinds[columns - 1] = ChangeLogSlab.TIMESTAMP;
    if (kind.equals("text")) {
      kinds[0] = ChangeLogSlab.STRING;
      kinds[1] = ChangeLogSlab.STRING;
      kinds[columns - 2] = ChangeLogSlab.STRING;
      kinds[columns - 1] = ChangeLogSlab.STRING;
    } else if (kind.equals("long")) {
      kinds[0] = ChangeLogSlab.STRING;
    }
    final List<Entry> entries = new ArrayList<>(count);
    for (int i = 0; i < count; i++) {
      final Row before = row(kind, columns, random);
      final Row after = before.copy();
      long changed = 1L << 3;
      if (kind.equals("shapes")) {
        // Every record its own flags and its own set of changed columns.
        changed = random.nextLong();
        for (int column = 0; column < columns; column++) {
          before.flags[column] = (byte) (1 | (random.nextInt(4) << 1));
          after.flags[column] = (byte) (1 | (random.nextInt(4) << 1));
        }
      }
      for (int column = 0; column < columns - 2; column++) {
        if ((changed >>> column & 1) != 0 && kinds[column] == ChangeLogSlab.LONG) {
          after.numbers[column] = random.nextInt(5_000);
        }
      }
      if (kind.equals("long")) {
        changed |= 1;
        before.text[0] = longText(random);
        after.text[0] = longText(random);
      }
      if (kind.endsWith("outlier") && i == count / 2) {
        // One far value makes a whole lane 63 bits wide.
        for (int column = 0; column < columns - 2; column++) {
          before.numbers[column] = Long.MAX_VALUE - column;
          after.numbers[column] = Long.MAX_VALUE - column;
        }
      }
      entries.add(new Entry(1_000 + i * (long) GAP, new long[] {changed}, kind.startsWith("insert")
          ? null
          : before, after));
    }
    return new ChangeLogSlab(0, 1, 0, kinds, entries);
  }

  private static String longText(final Random random) {
    final char[] text = new char[300];
    for (int i = 0; i < text.length; i++) {
      text[i] = (char) (' ' + random.nextInt(95));
    }
    return new String(text);
  }

  private static Row row(final String kind, final int columns, final Random random) {
    final Row row = new Row(true, columns);
    Arrays.fill(row.flags, (byte) 1);
    final boolean outlier = kind.endsWith("outlier");
    for (int column = 0; column < columns - 2; column++) {
      row.numbers[column] = outlier
          ? random.nextInt(60)
          : random.nextInt(1 << (4 + 2 * (column % 6)));
    }
    // Whole days, as in the bitemporal kit; times of day have no common divisor.
    final long unit = kind.equals("seconds")
        ? 1
        : 86_400;
    row.numbers[columns - 2] = 1_704_067_200L / unit * unit + random.nextInt((int) (31_622_400 / unit)) * unit;
    row.numbers[columns - 1] = row.numbers[columns - 2] + (1 + random.nextInt((int) (31_622_400 / unit))) * unit;
    if (kind.equals("text")) {
      row.text[0] = "sensor-" + random.nextInt(500);
      row.text[1] = List.of("ok", "degraded", "failed", "offline").get(random.nextInt(4));
      for (int column = columns - 2; column < columns; column++) {
        row.numbers[column] = 0;
        row.text[column] = "2026-0" + (1 + random.nextInt(9)) + "-1" + random.nextInt(10) + "T1" + random.nextInt(10)
            + ":0" + random.nextInt(10) + ":0" + random.nextInt(10) + ".123Z";
      }
    } else {
      row.flags[columns - 1] = 3;
    }
    return row;
  }

  /** The empty log of a new resource, in a revision that is not committed yet. */
  private ChangeLogStorage openLog(final int columns) {
    Databases.createJsonDatabase(new DatabaseConfiguration(directory));
    database = Databases.openJsonDatabase(directory);
    database.createResource(ResourceConfiguration.newBuilder("log").storageType(StorageType.FILE_CHANNEL).build());
    session = database.beginResourceSession("log");
    writer = session.beginNodeTrx();
    writer.insertObjectAsFirstChild();
    final byte[] kinds = new byte[columns];
    Arrays.fill(kinds, ChangeLogSlab.LONG);
    final ChangeLogStorage log = new ChangeLogStorage(writer.getStorageEngineWriter(), 0);
    log.initialize(1, kinds);
    return log;
  }

  private Runnable flags(final String shape, final int columns, final int gap) {
    final int dash = shape.lastIndexOf('-');
    final String kind = dash < 0
        ? shape
        : shape.substring(0, dash);
    final int count = dash < 0
        ? 1
        : Integer.parseInt(shape.substring(dash + 1));
    try (ChangeLogStorage log = openLog(columns)) {
      if (!kind.equals("load")) {
        for (int record = 0; record < RECORDS; record++) {
          log.provenance(record * (long) gap, flagRow(columns, columns == WIDE
              ? record + 1
              : 0));
        }
      }
    }
    if (!kind.equals("load")) {
      writer.commit();
    }
    final StorageEngineWriter current = writer.getStorageEngineWriter();
    switch (kind) {
      case "found", "absent" -> {
        reading = new ChangeLogStorage(current, 0);
        final int offset = kind.equals("found")
            ? 0
            : 1;
        return () -> {
          final byte[] flags = reading.provenance(random.nextInt(RECORDS) * (long) gap + offset);
          sum += flags == null
              ? 1
              : flags.length;
        };
      }
      case "same" -> {
        // An update of a record whose flags stay: the usual update of a record with flags.
        return () -> {
          final int record = random.nextInt(RECORDS);
          final Row row = flagRow(columns, columns == WIDE
              ? record + 1
              : 0);
          maintain(current, record * (long) gap, 0, 1, row);
        };
      }
      case "change" -> {
        return () -> {
          final int first = (int) (turn * count % RECORDS);
          final Row row = flagRow(columns, columns == WIDE
              ? (int) (RECORDS + 1 + turn)
              : 1 + (int) (turn / (RECORDS / count) & 1));
          turn++;
          maintain(current, first * (long) gap, gap, count, row);
        };
      }
      case "insert-remove" -> {
        final Row row = flagRow(columns, 3);
        return () -> {
          final long record = random.nextInt(RECORDS) * (long) gap + 1;
          maintain(current, record, 0, 1, row);
          maintain(current, record, 0, 1, null);
        };
      }
      case "load" -> {
        final Row[] rows = new Row[count];
        for (int record = 0; record < count; record++) {
          rows[record] = flagRow(columns, columns == WIDE
              ? record + 1
              : 0);
        }
        return () -> {
          try (ChangeLogStorage log = new ChangeLogStorage(current, 0)) {
            final long base = (turn++ & 15) * ((long) count * gap + 1_024);
            for (int record = 0; record < count; record++) {
              log.provenance(base + record * (long) gap, rows[record]);
            }
            slots = log.slotsWritten();
          }
          try (ChangeLogStorage log = new ChangeLogStorage(current, 0)) {
            log.clearProvenance();
          }
        };
      }
      default -> throw new AssertionError(kind);
    }
  }

  private void maintain(final StorageEngineWriter storage, final long first, final int gap, final int count,
      final Row row) {
    final ChangeLogStorage log = new ChangeLogStorage(storage, 0);
    for (int i = 0; i < count; i++) {
      log.provenance(first + i * (long) gap, row);
    }
    log.close();
    slots = log.slotsWritten();
    sum += slots;
  }

  /** A row whose flags besides the last columns' are the base-4 digits of {@code number}. */
  private static Row flagRow(final int columns, final int number) {
    final Row row = new Row(true, columns);
    Arrays.fill(row.flags, (byte) 1);
    row.flags[columns - 1] = 3;
    row.flags[columns - 2] = 3;
    for (int column = 0, rest = number; rest != 0; column++, rest >>>= 2) {
      row.flags[column] |= (byte) ((rest & 3) << 2);
    }
    return row;
  }

  @Override
  public void close() {
    if (writer == null) {
      return;
    }
    if (reading != null) {
      reading.close();
    }
    writer.rollback();
    writer.close();
    session.close();
    database.close();
    writer = null;
  }

  @Override
  public String toString() {
    return name;
  }
}
