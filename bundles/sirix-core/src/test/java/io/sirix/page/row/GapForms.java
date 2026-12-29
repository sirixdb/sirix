/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import io.sirix.access.Databases;
import io.sirix.index.path.summary.PathSummaryReader;
import io.sirix.api.Database;
import io.sirix.api.json.JsonResourceSession;
import it.unimi.dsi.fastutil.ints.Int2ObjectOpenHashMap;
import it.unimi.dsi.fastutil.longs.Long2IntOpenHashMap;
import it.unimi.dsi.fastutil.longs.LongOpenHashSet;
import org.jspecify.annotations.Nullable;

import java.io.BufferedOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

/**
 * Stores every row page of a resource again in the forms of docs/ENCODING_GAP.md and reads each back. Every form
 * takes, column by column, the smallest of what it allows.
 *
 * <pre>
 * GapForms &lt;database directory&gt; &lt;resource&gt; &lt;directory for the results&gt; [threads]
 * </pre>
 *
 * For each thread and form a file has the bodies, their lengths in front of them as big-endian ints, and
 * {@code pages.csv} has one line for each page in the same order. {@code columns.csv} has the bytes of each path in
 * each form, {@code dictionary.csv} what a dictionary of whole texts of the resource would take.
 */
public final class GapForms {

  /** With {@code -Dgap.proposal=true} simple and packed are exactly the layouts that docs/ENCODING_GAP.md proposes. */
  private static final boolean PROPOSAL = Boolean.getBoolean("gap.proposal");

  /** What a form allows for a column of texts or of number bytes. */
  private static final int PLAIN = 0;
  private static final int PAGE_TABLE = 1;
  private static final int RESOURCE_TABLE = 2;
  private static final int PATH_TABLE = 3;
  private static final int SIMPLE = 4;
  private static final int PACKED = 5;
  private static final int PACKED_PATH_TABLE = 6;
  private static final int PACKED_RESOURCE_TABLE = 7;
  private static final int ENTRIES_PATH_TABLE = 8;
  private static final String[] FORMS = {"plain", "fsst-page", "fsst-resource", "fsst-path", "simple", "packed",
      "packed-fsst-path", "packed-fsst-resource", "fsst-path-entries"};
  private static final int ROWS = 22;
  private static final int MOST_SAMPLES_OF_PATH = 1 << 16;
  private static final int MOST_SAMPLES = 1 << 20;
  /** A coded column names its table: the number of the table of the resource, or the generation of the one of the path. */
  private static final int TABLE_NUMBER_BYTES = 1;

  /** The texts that a table is trained with. */
  private static final class Sample {
    private byte[] texts = new byte[1024];
    private int[] starts = new int[64];
    private int count;

    boolean add(final byte[] from, final int at, final int length, final int most) {
      final int end = starts[count];
      if (end + length > most) {
        return false;
      }
      if (end + length + Long.BYTES > texts.length) {
        texts = Arrays.copyOf(texts, Math.max(end + length + Long.BYTES, texts.length << 1));
      }
      System.arraycopy(from, at, texts, end, length);
      if (count + 2 > starts.length) {
        starts = Arrays.copyOf(starts, starts.length << 1);
      }
      starts[++count] = end + length;
      return true;
    }

    GapSymbolTable table() {
      return GapSymbolTable.train(texts, starts, count);
    }
  }

  /** What the resource has for one path: a table, and its texts by their hash. */
  private static final class OfPath {
    private final Sample sample = new Sample();
    private @Nullable GapSymbolTable table;
    private final LongOpenHashSet texts = new LongOpenHashSet();
    private long differentBytes;
    /** What the pages have now: values, the texts they store and all bytes of the columns. */
    private long values;
    private long stored;
    private long storedBytes;
    private long columnBits;
    private final long[] bytesOfForm = new long[FORMS.length];
    private final Map<String, Long> chosen = new TreeMap<>();
  }

  private final GapFrames frames;
  private final ShapeTable shapes;
  private final Path results;
  private final Int2ObjectOpenHashMap<OfPath> paths = new Int2ObjectOpenHashMap<>();
  private final Sample sample = new Sample();
  private GapSymbolTable resourceTable = new GapSymbolTable();
  /** How many columns have a descriptor, for each path and class; the most frequent one could stand in the shape. */
  private final Long2IntOpenHashMap descriptors = new Long2IntOpenHashMap();
  private final Long2IntOpenHashMap mostOfDescriptors = new Long2IntOpenHashMap();
  private final Map<String, Long> totals = new TreeMap<>();

  private GapForms(final GapFrames frames, final ShapeTable shapes, final Path results) {
    this.frames = frames;
    this.shapes = shapes;
    this.results = results;
  }

  public static void main(final String[] args) throws Exception {
    if (args.length < 3) {
      throw new IllegalArgumentException("usage: GapForms <database directory> <resource> <results> [threads]");
    }
    final Path directory = Path.of(args[2]);
    Files.createDirectories(directory);
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(Path.of(args[0]).toAbsolutePath());
        JsonResourceSession session = database.beginResourceSession(args[1]);
        var trx = session.beginNodeReadOnlyTrx();
        GapFrames frames = new GapFrames(session.getResourceConfig().getResource().resolve("data").resolve("sirix.data"));
        PathSummaryReader summary = session.openPathSummary()) {
      final GapForms forms = new GapForms(frames, trx.getStorageEngineReader().shapes(), directory);
      forms.first();
      forms.second(args.length > 3
          ? Integer.parseInt(args[3])
          : 1);
      forms.report(summary);
    }
    System.exit(0);
  }

  private void add(final String what, final long number) {
    synchronized (totals) {
      totals.merge(what, number, Long::sum);
    }
  }

  private static long hash(final byte[] bytes, final int from, final int length) {
    long hash = length;
    for (int i = from; i < from + length; i++) {
      hash = (hash ^ bytes[i]) * 0x9E37_79B9_7F4A_7C15L;
      hash ^= hash >>> 29;
    }
    return hash;
  }

  private static GapPage open(final byte[] image, final int length, final GapPage page, final ShapeTable shapes) {
    final int body = GapCensus.bodyOf(image);
    page.open(Arrays.copyOfRange(image, body, image.length), length - body, GapCensus.pageKeyOf(image), shapes);
    return page;
  }

  private static long descriptorOf(final GapPage page, final int column) {
    return ((long) page.columns.pathOfColumn[column] << 8 | page.columns.classOfColumn[column]) * 0x9E37_79B9_7F4A_7C15L
        ^ page.descriptorHash[column];
  }

  /** Take the samples and the texts of each path. */
  private void first() throws IOException {
    int rowPages = 0;
    for (int frame = 0; frame < frames.size(); frame++) {
      rowPages += frames.kind(frame) == ROWS ? 1 : 0;
    }
    final GapPage page = new GapPage();
    int seen = 0;
    // A load of n pages gives samples from about 256 of them, spread over all.
    final int step = Math.max(1, rowPages / 256);
    for (int frame = 0; frame < frames.size(); frame++) {
      if (frames.kind(frame) != ROWS) {
        continue;
      }
      open(frames.image(frame), frames.length(frame), page, shapes);
      final byte[] texts = page.decoder.records.textArray;
      final boolean sampled = seen++ % step == 0;
      for (int column = 0; column < page.columns.columns; column++) {
        final int before = descriptors.addTo(descriptorOf(page, column), 1);
        final long key = (long) page.columns.pathOfColumn[column] << 8 | page.columns.classOfColumn[column];
        mostOfDescriptors.put(key, Math.max(mostOfDescriptors.get(key), before + 1));
        if (page.columns.classOfColumn[column] != ValueClass.TEXT) {
          continue;
        }
        final OfPath path = paths.computeIfAbsent(page.columns.pathOfColumn[column], ignored -> new OfPath());
        final LongOpenHashSet ofPage = new LongOpenHashSet();
        path.values += page.columns.valuesOfColumn[column];
        path.columnBits +=
            page.wordBits[column] + page.offsetBits[column] + page.textBits[column] + page.descriptorBits[column];
        path.storedBytes += page.textBits[column] >> 3;
        for (int value = page.firstValue[column]; value < page.firstValue[column + 1]; value++) {
          final int record = page.recordOfValue[value];
          final int at = (int) page.decoder.records.textAt[record];
          final int length = page.decoder.records.textLength[record];
          final long hash = hash(texts, at, length);
          final boolean isNew = ofPage.add(hash);
          if (isNew || page.directory.ownTexts[column]) {
            path.stored++;
          }
          if (isNew && sampled) {
            path.sample.add(texts, at, length, MOST_SAMPLES_OF_PATH);
            sample.add(texts, at, length, MOST_SAMPLES);
          }
          if (path.texts.add(hash)) {
            path.differentBytes += length;
          }
        }
      }
    }
    resourceTable = GapSymbolTable.read(sample.table().store());
    paths.values().parallelStream().filter(path -> path.sample.starts[path.sample.count] >= 64).forEach(path -> {
      path.table = GapSymbolTable.read(path.sample.table().store());
    });
    totals.put("descriptors, different", (long) descriptors.size());
  }

  private void second(final int threads) throws Exception {
    final List<Thread> all = new ArrayList<>();
    final List<Throwable> failures = new ArrayList<>();
    final int[] frame = {0};
    for (int thread = 0; thread < threads; thread++) {
      final int number = thread;
      all.add(new Thread(() -> {
        try {
          work(number, frame);
        } catch (final Throwable failure) {
          synchronized (failures) {
            failures.add(failure);
          }
        }
      }));
      all.getLast().start();
    }
    for (final Thread thread : all) {
      thread.join();
    }
    if (!failures.isEmpty()) {
      throw new IllegalStateException(failures.getFirst());
    }
  }

  /** The columns of one page in all forms. */
  private final class Work {
    private final GapPage page = new GapPage();
    private byte[] target = new byte[1 << 16];
    private int targetEnd;
    private final long[] at = new long[RowRecords.SLOTS];
    private final int[] length = new int[RowRecords.SLOTS];
    private final int[] codedAs = new int[RowRecords.SLOTS];
    /** Tables: that of the page, of the resource and of the path of each column. */
    private GapSymbolTable pageTable = new GapSymbolTable();
    /** Copies for this thread, for a table has the memory in which it cuts a text. */
    private final GapSymbolTable ofResource = GapSymbolTable.read(resourceTable.store());
    private final Int2ObjectOpenHashMap<GapSymbolTable> ofPaths = new Int2ObjectOpenHashMap<>();

    private byte[] value(final int value) {
      final int record = page.recordOfValue[value];
      final int from = (int) page.decoder.records.textAt[record];
      return Arrays.copyOfRange(page.decoder.records.textArray, from, from + page.decoder.records.textLength[record]);
    }

    private @Nullable GapSymbolTable table(final int form, final int column) {
      return switch (form) {
        case PAGE_TABLE -> pageTable;
        case RESOURCE_TABLE, PACKED_RESOURCE_TABLE -> ofResource;
        case PATH_TABLE, PACKED_PATH_TABLE, ENTRIES_PATH_TABLE -> ofPath(page.columns.pathOfColumn[column]);
        default -> null;
      };
    }

    private @Nullable GapSymbolTable ofPath(final int path) {
      GapSymbolTable table = ofPaths.get(path);
      final GapSymbolTable shared = paths.get(path).table;
      if (table == null && shared != null) {
        table = GapSymbolTable.read(shared.store());
        ofPaths.put(path, table);
      }
      return table;
    }

    /** The bytes of the texts of a column that are stored, coded with a table. */
    private long codedBytes(final int column, final GapSymbolTable table) {
      final LongOpenHashSet seen = new LongOpenHashSet();
      final byte[] texts = page.decoder.records.textArray;
      long bytes = 0;
      for (int value = page.firstValue[column]; value < page.firstValue[column + 1]; value++) {
        final int record = page.recordOfValue[value];
        final int from = (int) page.decoder.records.textAt[record];
        final int size = page.decoder.records.textLength[record];
        if (page.directory.ownTexts[column] || seen.add(hash(texts, from, size))) {
          bytes += table.encodedLength(texts, from, size);
        }
      }
      return bytes;
    }

    private void trainPageTable() {
      final Sample texts = new Sample();
      for (int column = 0; column < page.columns.columns; column++) {
        if (page.columns.classOfColumn[column] != ValueClass.TEXT) {
          continue;
        }
        final LongOpenHashSet seen = new LongOpenHashSet();
        for (int value = page.firstValue[column]; value < page.firstValue[column + 1]; value++) {
          final int record = page.recordOfValue[value];
          final int from = (int) page.decoder.records.textAt[record];
          final int size = page.decoder.records.textLength[record];
          if (seen.add(hash(page.decoder.records.textArray, from, size))) {
            texts.add(page.decoder.records.textArray, from, size, MOST_SAMPLES);
          }
        }
      }
      pageTable = GapSymbolTable.read(texts.table().store());
    }

    /** The body of the page in a form; the columns that have a form of their own stand behind it. */
    private byte[] body(final int form) {
      final RowRecords records = page.decoder.records;
      final int columns = page.columns.columns;
      System.arraycopy(records.textAt, 0, at, 0, records.count);
      System.arraycopy(records.textLength, 0, length, 0, records.count);
      final int textEnd = records.textArray.length;
      targetEnd = textEnd;
      if (target.length < textEnd) {
        target = new byte[textEnd * 2];
      }
      System.arraycopy(records.textArray, 0, target, 0, textEnd);
      final boolean[] dropped = new boolean[columns];
      final byte[][] own = new byte[columns][];
      long ownBytes = 0;
      boolean coded = false;
      for (int column = 0; column < columns; column++) {
        codedAs[column] = PLAIN;
        final int valueClass = page.columns.classOfColumn[column];
        if (!ValueClass.isBytes(valueClass)) {
          continue;
        }
        final int values = page.columns.valuesOfColumn[column];
        final long now = page.descriptorBits[column] + page.wordBits[column] + page.offsetBits[column]
            + page.textBits[column] + 7 >>> 3;
        long least = now;
        String name = "plain";
        if (form >= SIMPLE && form != ENTRIES_PATH_TABLE) {
          final byte[][] all = new byte[values][];
          for (int i = 0; i < values; i++) {
            all[i] = value(page.firstValue[column] + i);
          }
          final int last = valueClass == ValueClass.TEXT
              ? form == SIMPLE
                  ? GapColumn.DIGITS
                  : GapColumn.TEMPLATE
              : GapColumn.MIXED_DECIMALS;
          for (int kind = valueClass == ValueClass.TEXT
              ? GapColumn.DIGITS
              : GapColumn.DECIMALS; kind <= last; kind++) {
            if (PROPOSAL && kind > (valueClass == ValueClass.TEXT
                ? GapColumn.LETTERS
                : GapColumn.DECIMALS)) {
              break;
            }
            final byte[] stored = PROPOSAL
                ? GapProposal.encode(all, kind == GapColumn.LETTERS
                    ? GapProposal.LETTERS
                    : GapProposal.NUMBERS)
                : GapColumn.encode(all, kind);
            if (stored != null && stored.length < least) {
              final byte[][] back = PROPOSAL
                  ? GapProposal.decode(stored, values)
                  : GapColumn.decode(stored, values);
              if (!Arrays.deepEquals(back, all)) {
                throw new IllegalStateException("form " + kind + " gives other values");
              }
              least = stored.length;
              own[column] = stored;
              name = "form " + kind;
            }
          }
        }
        final GapSymbolTable table = valueClass == ValueClass.TEXT && (form != ENTRIES_PATH_TABLE || !page.directory.ownTexts[column])
            ? table(form, column)
            : null;
        if (table != null && table.size > 0) {
          final long saved = (page.textBits[column] >> 3) - codedBytes(column, table);
          // The table itself of a page is counted below; a tenth of the texts is the least that is worth a decoder.
          if (saved * 10 >= page.textBits[column] >> 3 && now - saved + TABLE_NUMBER_BYTES < least) {
            least = now - saved + TABLE_NUMBER_BYTES;
            own[column] = null;
            codedAs[column] = form;
            coded = true;
            ownBytes += form == PAGE_TABLE ? 0 : TABLE_NUMBER_BYTES;
            name = "coded";
          }
        }
        dropped[column] = own[column] != null;
        if (own[column] != null) {
          ownBytes += own[column].length;
        }
        final OfPath path = paths.get(page.columns.pathOfColumn[column]);
        if (path != null) {
          synchronized (path) {
            path.bytesOfForm[form] += least;
            path.chosen.merge(FORMS[form] + ": " + name, 1L, Long::sum);
          }
        }
      }
      for (int column = 0; coded && column < columns; column++) {
        if (codedAs[column] == PLAIN) {
          continue;
        }
        final GapSymbolTable table = Objects.requireNonNull(table(form, column));
        for (int value = page.firstValue[column]; value < page.firstValue[column + 1]; value++) {
          final int record = page.recordOfValue[value];
          final int from = (int) records.textAt[record];
          final int size = records.textLength[record];
          if (target.length < targetEnd + 2 * size + Long.BYTES) {
            target = Arrays.copyOf(target, Math.max(target.length << 1, targetEnd + 2 * size + Long.BYTES));
          }
          final int end = table.encode(records.textArray, from, size, target, targetEnd);
          final int decoded = table.decodedLength(target, targetEnd, end - targetEnd);
          final byte[] text = table.decode(target, targetEnd, end - targetEnd, decoded);
          if (decoded != size || !Arrays.equals(text, 0, size, records.textArray, from, from + size)) {
            throw new IllegalStateException("a coded text gives another one");
          }
          at[record] = targetEnd;
          length[record] = end - targetEnd;
          targetEnd = end;
        }
      }
      final RowBodyEncoder encoder = page.encodeWith(target, at, length, dropped);
      final byte[] table = form == PAGE_TABLE && coded
          ? pageTable.store()
          : new byte[0];
      final byte[] body = Arrays.copyOf(encoder.out.bytes, encoder.out.size + table.length + (int) ownBytes);
      int end = encoder.out.size;
      System.arraycopy(table, 0, body, end, table.length);
      end += table.length;
      for (final byte[] column : own) {
        if (column != null) {
          System.arraycopy(column, 0, body, end, column.length);
          end += column.length;
        }
      }
      return body;
    }

    /** A page table that takes more than it saves is not stored. */
    private byte[] body(final int form, final byte[] plain) {
      final byte[] body = body(form);
      return body.length < plain.length
          ? body
          : plain;
    }

    /** Numbers: what forms with outliers, runs, a dictionary or differences would take beside the one there is. */
    private void numbers() {
      for (int column = 0; column < page.columns.columns; column++) {
        final int valueClass = page.columns.classOfColumn[column];
        if (ValueClass.isBytes(valueClass)) {
          continue;
        }
        final int count = page.columns.valuesOfColumn[column];
        final long[] numbers = new long[count];
        for (int i = 0; i < count; i++) {
          numbers[i] = page.decoder.records.number[page.recordOfValue[page.firstValue[column] + i]];
        }
        final long now = page.wordBits[column];
        final long[] sorted = numbers.clone();
        Arrays.sort(sorted);
        int different = 1;
        int runs = 1;
        long largestStep = 0;
        for (int i = 1; i < count; i++) {
          different += sorted[i] != sorted[i - 1] ? 1 : 0;
          runs += numbers[i] != numbers[i - 1] ? 1 : 0;
          final long step = numbers[i] - numbers[i - 1];
          largestStep |= step << 1 ^ step >> 63;
        }
        final int width = page.directory.widthOfColumn[column];
        final long dictionary = 16 + (long) different * width + (long) count * GapColumn.width(different - 1L);
        final long run = 16 + (long) runs * (width + GapColumn.width(count));
        final long steps = (long) count * GapColumn.width(largestStep);
        // Outliers: a lane of fewer bits, and for each number that does not fit ten bits of place and the number.
        long outliers = now;
        for (int narrow = 0; narrow < width; narrow++) {
          int fitting = 0;
          for (int from = 0, to = 0; to < count; to++) {
            while (sorted[to] - sorted[from] < 0 || GapColumn.width(sorted[to] - sorted[from]) > narrow) {
              from++;
            }
            fitting = Math.max(fitting, to - from + 1);
          }
          outliers = Math.min(outliers, 16 + (long) count * narrow + (long) (count - fitting) * (10 + width));
        }
        final String name = "numbers of class " + GapCensus.className(valueClass) + ", bits: ";
        add(name + "now", now);
        add(name + "with a dictionary", Math.min(now, dictionary));
        add(name + "with outliers", Math.min(now, outliers));
        add(name + "with runs", Math.min(now, run));
        add(name + "with differences", Math.min(now, steps));
        add(name + "smallest of all that a random read can use", Math.min(now, Math.min(dictionary, outliers)));
        add(name + "smallest of all", Math.min(Math.min(now, Math.min(dictionary, outliers)), Math.min(run, steps)));
      }
    }
  }

  private void work(final int thread, final int[] next) throws IOException {
    final DataOutputStream[] files = new DataOutputStream[FORMS.length];
    for (int form = 0; form < files.length; form++) {
      files[form] = new DataOutputStream(
          new BufferedOutputStream(Files.newOutputStream(results.resolve(FORMS[form] + "." + thread)), 1 << 20));
    }
    try (PrintStream pages = new PrintStream(new BufferedOutputStream(Files.newOutputStream(results.resolve("pages." + thread + ".csv"))))) {
      final Work work = new Work();
      while (true) {
        final int frame;
        synchronized (next) {
          while (next[0] < frames.size() && frames.kind(next[0]) != ROWS) {
            next[0]++;
          }
          frame = next[0]++;
        }
        if (frame >= frames.size()) {
          break;
        }
        final byte[] image = frames.image(frame);
        final GapPage page = open(image, frames.length(frame), work.page, shapes);
        if (!PROPOSAL) {
          work.trainPageTable();
        }
        final byte[] plain = work.body(PLAIN);
        if (!Arrays.equals(plain, 0, plain.length, image, frames.length(frame) - page.bodyBytes, frames.length(frame))) {
          throw new IllegalStateException("page " + GapCensus.pageKeyOf(image) + " is encoded again with other bytes");
        }
        long texts = 0;
        for (int column = 0; column < page.columns.columns; column++) {
          texts += page.columns.classOfColumn[column] == ValueClass.TEXT ? page.textBits[column] >> 3 : 0;
        }
        pages.print(GapCensus.pageKeyOf(image) + "," + frames.commit(frame) + "," + frames.length(frame) + ","
            + page.records() + "," + page.directory.rows + "," + texts);
        for (int form = 0; form < FORMS.length; form++) {
          final byte[] body = form == PLAIN || PROPOSAL && form != SIMPLE && form != PACKED
              ? plain
              : work.body(form, plain);
          files[form].writeInt(body.length);
          files[form].write(body);
          pages.print("," + body.length);
        }
        pages.println();
        work.numbers();
        descriptors(page);
      }
    }
    for (final DataOutputStream file : files) {
      file.close();
    }
  }

  /** What descriptors take, and what if the most frequent one of a column stood in the shape table. */
  private void descriptors(final GapPage page) {
    long now = 0;
    long asBefore = 0;
    long narrow = 0;
    for (int column = 0; column < page.columns.columns; column++) {
      now += page.descriptorBits[column];
      asBefore += 1 + (isMostFrequent(page, column) ? 0 : page.descriptorBits[column]);
      narrow += page.descriptorBits[column] - (ValueClass.isBytes(page.columns.classOfColumn[column]) ? 0 : Byte.SIZE);
    }
    add("descriptors, bits now", now);
    add("descriptors, bits with one byte in front of the smallest number", narrow);
    add("descriptors, bits with the most frequent one of a column in the shape table", asBefore);
  }

  private boolean isMostFrequent(final GapPage page, final int column) {
    final long key = (long) page.columns.pathOfColumn[column] << 8 | page.columns.classOfColumn[column];
    final int count = descriptors.get(descriptorOf(page, column));
    synchronized (mostOfDescriptors) {
      return count >= mostOfDescriptors.get(key);
    }
  }

  private void report(final PathSummaryReader summary) throws IOException {
    try (PrintStream out = new PrintStream(Files.newOutputStream(results.resolve("columns.csv")))) {
      out.println("path\tvalues\tstored\tstored bytes\tall bytes now\tdifferent\tdifferent bytes\ttable bytes\t"
          + String.join("\t", FORMS) + "\tchosen");
      long tables = 0;
      for (final var entry : paths.int2ObjectEntrySet()) {
        final OfPath path = entry.getValue();
        final int table = path.table == null
            ? 0
            : path.table.storedBytes();
        tables += table;
        final StringBuilder forms = new StringBuilder();
        for (final long bytes : path.bytesOfForm) {
          forms.append('\t').append(bytes);
        }
        out.println((summary.getPathNodeForPathNodeKey(entry.getIntKey()) != null && summary.moveTo(entry.getIntKey())
            ? String.valueOf(summary.getPath())
            : "path " + entry.getIntKey()) + '\t' + path.values + '\t' + path.stored + '\t' + path.storedBytes + '\t'
            + (path.columnBits >> 3) + '\t' + path.texts.size() + '\t' + path.differentBytes + '\t' + table + forms + '\t' + path.chosen);
      }
      add("tables of the paths, bytes", tables);
      add("tables of the paths, how many", paths.values().stream().filter(path -> path.table != null).count());
      add("table of the resource, bytes", resourceTable.storedBytes());
    }
    totals.forEach((what, number) -> System.out.println(number + "\t" + what));
  }
}
