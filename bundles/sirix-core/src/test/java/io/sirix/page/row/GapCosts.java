/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import com.sun.management.ThreadMXBean;
import io.sirix.access.Databases;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.node.NodeKind;
import it.unimi.dsi.fastutil.longs.LongArrayList;

import java.io.IOException;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.management.ManagementFactory;
import java.math.BigDecimal;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.SplittableRandom;
import java.util.concurrent.TimeUnit;

/**
 * Counts what one value of a field of a store costs a read: today through the cursor, and in the forms of
 * docs/ENCODING_GAP.md with the reads of {@link GapReads}. A new form costs {@code move} and its own line, for the
 * way to the place of a value is the same.
 *
 * <pre>
 * GapCosts callgrind|allocation &lt;database&gt; &lt;resource&gt; &lt;name of the field&gt; digits|letters|decimal|text RANDOM|PAGE [warmup]
 * </pre>
 *
 * {@code callgrind} has to run under {@code valgrind --tool=callgrind --instr-atstart=no}.
 */
public final class GapCosts {

  private static final int OPERATIONS = 2_048;
  private static final int BATCHES = 64;
  private static final int MOST_VALUES = 30_000;

  @FunctionalInterface
  private interface Operation {
    /** @param value the number of the value among those of the field */
    Object run(int value);
  }

  private GapCosts() {}

  public static void main(final String[] args) throws Exception {
    if (args.length < 6) {
      throw new IllegalArgumentException("callgrind|allocation <database> <resource> <field> <form> RANDOM|PAGE [warmup]");
    }
    final int warmup = args.length > 6
        ? Integer.parseInt(args[6])
        : 200;
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(Path.of(args[1]).toAbsolutePath());
        JsonResourceSession session = database.beginResourceSession(args[2]);
        JsonNodeReadOnlyTrx cursor = session.beginNodeReadOnlyTrx();
        // Checked as little as the memory of the pages, which any thread may read.
        Arena arena = Arena.ofShared()) {
      final LongArrayList keys = new LongArrayList();
      final List<byte[]> texts = new ArrayList<>();
      final List<Number> numbers = new ArrayList<>();
      final boolean decimal = args[4].equals("decimal");
      for (long key = 1; key <= cursor.getMaxNodeKey() && keys.size() < MOST_VALUES; key++) {
        if (cursor.moveTo(key) && cursor.getKind() == (decimal ? NodeKind.OBJECT_NAMED_NUMBER : NodeKind.OBJECT_NAMED_STRING)
            && args[3].equals(cursor.getName().getLocalName())) {
          if (decimal) {
            if (cursor.getNumberValue() instanceof BigDecimal number) {
              numbers.add(number);
              keys.add(key);
            }
          } else if (isOfForm(cursor.getValueBytes(), args[4])) {
            texts.add(cursor.getValueBytes());
            keys.add(key);
          }
        }
      }
      final Map<String, Operation> operations = new LinkedHashMap<>();
      operations.put("nothing", value -> Boolean.FALSE);
      operations.put("move", value -> cursor.moveTo(keys.getLong(value)));
      operations.put("today", decimal
          ? value -> {
            cursor.moveTo(keys.getLong(value));
            return cursor.getNumberValue();
          }
          : value -> {
            cursor.moveTo(keys.getLong(value));
            return cursor.getValueBytes();
          });
      switch (args[4]) {
        case "digits" -> digits(operations, arena, texts, cursor, keys);
        case "letters" -> letters(operations, arena, texts, cursor, keys);
        case "decimal" -> decimals(operations, arena, numbers);
        case "text" -> symbols(operations, arena, texts, cursor, keys);
        default -> throw new IllegalArgumentException("unknown form " + args[4]);
      }
      long bytes = 0;
      for (final byte[] text : texts) {
        bytes += text.length;
      }
      System.out.println("values " + keys.size() + ", bytes of a text " + (texts.isEmpty() ? 0 : bytes / (double) texts.size()));
      count(operations, args[0].equals("callgrind"), order(keys, args[5]), warmup, args);
    }
    System.exit(0);
  }

  /** The histories of the stores change letters of texts. A page with such a text has another form, so they are left out. */
  private static boolean isOfForm(final byte[] text, final String form) {
    return form.equals("digits")
        ? GapColumn.wholeNumber(text) != null
        : text.length > 0;
  }

  private static int[] order(final LongArrayList keys, final String order) {
    final SplittableRandom random = new SplittableRandom(20_261_229);
    final int[] values = new int[OPERATIONS];
    if (order.equals("RANDOM")) {
      Arrays.setAll(values, _ -> random.nextInt(keys.size()));
      return values;
    }
    final int middle = keys.size() / 2;
    int from = middle;
    while (from > 0 && keys.getLong(from - 1) >> 10 == keys.getLong(middle) >> 10) {
      from--;
    }
    int to = middle;
    while (to < keys.size() && keys.getLong(to) >> 10 == keys.getLong(middle) >> 10) {
      to++;
    }
    final int first = from;
    final int span = to - from;
    Arrays.setAll(values, i -> first + i % span);
    return values;
  }

  private static void check(final Object value, final Object expected) {
    final boolean equal = value instanceof byte[] bytes
        ? Arrays.equals(bytes, (byte[]) expected)
        : expected.equals(value);
    if (!equal) {
      throw new IllegalStateException("a form gives another value");
    }
  }

  private static void digits(final Map<String, Operation> operations, final Arena arena, final List<byte[]> texts,
      final JsonNodeReadOnlyTrx cursor, final LongArrayList keys) {
    final long[] numbers = new long[texts.size()];
    long smallest = Long.MAX_VALUE;
    for (int i = 0; i < numbers.length; i++) {
      final Long number = GapColumn.wholeNumber(texts.get(i));
      numbers[i] = Objects.requireNonNull(number);
      smallest = Math.min(smallest, number);
    }
    final long base = smallest;
    final MemorySegment page = arena.allocate(8L * numbers.length + 8);
    for (int i = 0; i < numbers.length; i++) {
      page.set(GapReads.WORD, 8L * i, numbers[i] - base);
    }
    final Operation read = value -> GapReads.digits(base + page.get(GapReads.WORD, 8L * value));
    for (int i = 0; i < numbers.length; i++) {
      check(read.run(i), texts.get(i));
    }
    operations.put("text of digits", read);
    final byte[] sought = texts.get(texts.size() / 2);
    final long number = Objects.requireNonNull(GapColumn.wholeNumber(sought)) - base;
    operations.put("today: equal", value -> {
      cursor.moveTo(keys.getLong(value));
      return cursor.valueEquals(sought) ? Boolean.TRUE : Boolean.FALSE;
    });
    operations.put("equal", value -> page.get(GapReads.WORD, 8L * value) == number ? Boolean.TRUE : Boolean.FALSE);
  }

  private static void letters(final Map<String, Operation> operations, final Arena arena, final List<byte[]> texts,
      final JsonNodeReadOnlyTrx cursor, final LongArrayList keys) {
    final int length = texts.getFirst().length;
    int common = length;
    long low = 0;
    long high = 0;
    for (final byte[] text : texts) {
      if (text.length != length) {
        throw new IllegalArgumentException("texts of several lengths");
      }
      final int equal = Arrays.mismatch(text, texts.getFirst());
      common = equal < 0 ? common : Math.min(common, equal);
    }
    for (final byte[] text : texts) {
      for (int i = common; i < length; i++) {
        low |= text[i] < 64 ? 1L << text[i] : 0;
        high |= text[i] < 64 ? 0 : 1L << text[i];
      }
    }
    final byte[] alphabet = new byte[Long.bitCount(low) + Long.bitCount(high)];
    int at = 0;
    for (int letter = 0; letter < 128; letter++) {
      if (((letter < 64 ? low : high) >>> letter & 1) != 0) {
        alphabet[at++] = (byte) letter;
      }
    }
    final GapReads.Letters letters = new GapReads.Letters(alphabet);
    final int bits = letters.width * (length - common);
    final GapColumn.Bits out = new GapColumn.Bits(new byte[(int) ((long) bits * texts.size() + 7 >>> 3) + 8]);
    for (final byte[] text : texts) {
      for (int i = common; i < length; i++) {
        out.put(Arrays.binarySearch(alphabet, text[i]), letters.width);
      }
    }
    final MemorySegment page = arena.allocate(out.bytes.length + 8L);
    MemorySegment.copy(MemorySegment.ofArray(out.bytes), 0, page, 0, out.bytes.length);
    final byte[] start = Arrays.copyOf(texts.getFirst(), common);
    final Operation read = value -> GapReads.ofOneLength(page, 0, value, letters, start, length);
    for (int i = 0; i < texts.size(); i++) {
      check(read.run(i), texts.get(i));
    }
    System.out.println("letters " + alphabet.length + " of " + letters.width + " bits in " + (letters.runs + 1) + " runs behind "
        + common + " common ones");
    operations.put("text of letters", read);
    final byte[] sought = texts.get(texts.size() / 2);
    final long[] coded = new long[bits / 56 + 1];
    for (int i = 0; i * 56 < bits; i++) {
      coded[i] = GapReads.bits(page, (long) (texts.size() / 2) * bits + i * 56L, Math.min(56, bits - i * 56));
    }
    operations.put("today: equal", value -> {
      cursor.moveTo(keys.getLong(value));
      return cursor.valueEquals(sought) ? Boolean.TRUE : Boolean.FALSE;
    });
    operations.put("equal", value -> GapReads.isCoded(page, 0, value, coded, bits) ? Boolean.TRUE : Boolean.FALSE);
  }

  private static void decimals(final Map<String, Operation> operations, final Arena arena, final List<Number> numbers) {
    final int scale = ((BigDecimal) numbers.getFirst()).scale();
    long smallest = Long.MAX_VALUE;
    long largest = Long.MIN_VALUE;
    for (final Number number : numbers) {
      if (((BigDecimal) number).scale() != scale) {
        throw new IllegalArgumentException("decimals of several scales");
      }
      smallest = Math.min(smallest, ((BigDecimal) number).unscaledValue().longValueExact());
      largest = Math.max(largest, ((BigDecimal) number).unscaledValue().longValueExact());
    }
    final int width = GapColumn.width(largest - smallest);
    final GapColumn.Bits out = new GapColumn.Bits(new byte[(int) ((long) width * numbers.size() + 7 >>> 3) + 8]);
    for (final Number number : numbers) {
      out.put(((BigDecimal) number).unscaledValue().longValueExact() - smallest, width);
    }
    final MemorySegment page = arena.allocate(out.bytes.length + 8L);
    MemorySegment.copy(MemorySegment.ofArray(out.bytes), 0, page, 0, out.bytes.length);
    final long base = smallest;
    final Operation read = value -> GapReads.decimal(page, 0, value, width, base, scale);
    for (int i = 0; i < numbers.size(); i++) {
      check(read.run(i), numbers.get(i));
    }
    operations.put("decimal", read);
  }

  private static void symbols(final Map<String, Operation> operations, final Arena arena, final List<byte[]> texts,
      final JsonNodeReadOnlyTrx cursor, final LongArrayList keys) {
    int bytes = 0;
    for (final byte[] text : texts) {
      bytes += text.length;
    }
    final byte[] all = new byte[bytes + 8];
    final int[] starts = new int[texts.size() + 1];
    final byte[] sample = new byte[1 << 16];
    final int[] sampleStarts = new int[texts.size() + 1];
    int samples = 0;
    final int step = Math.max(1, bytes / (1 << 16));
    for (int i = 0; i < texts.size(); i++) {
      final byte[] text = texts.get(i);
      System.arraycopy(text, 0, all, starts[i], text.length);
      starts[i + 1] = starts[i] + text.length;
      if (i % step == 0 && sampleStarts[samples] + text.length + 8 < sample.length) {
        System.arraycopy(text, 0, sample, sampleStarts[samples], text.length);
        sampleStarts[samples + 1] = sampleStarts[samples] + text.length;
        samples++;
      }
    }
    final GapSymbolTable table = GapSymbolTable.train(sample, sampleStarts, samples);
    final byte[] coded = new byte[2 * bytes + 16];
    final int[] codedStarts = new int[texts.size() + 1];
    long symbols = 0;
    for (int i = 0; i < texts.size(); i++) {
      codedStarts[i + 1] = table.encode(all, starts[i], starts[i + 1] - starts[i], coded, codedStarts[i]);
      symbols += codedStarts[i + 1] - codedStarts[i];
    }
    System.out.println("coded bytes of a text " + symbols / (double) texts.size());
    final MemorySegment page = arena.allocate(coded.length);
    MemorySegment.copy(MemorySegment.ofArray(coded), 0, page, 0, coded.length);
    final MemorySegment lane = arena.allocate(8L * texts.size());
    for (int i = 0; i < texts.size(); i++) {
      lane.set(GapReads.WORD, 8L * i, codedStarts[i] | (long) (codedStarts[i + 1] - codedStarts[i]) << 32
          | (long) texts.get(i).length << 48);
    }
    final Operation read = value -> {
      final long where = lane.get(GapReads.WORD, 8L * value);
      return GapReads.ofSymbols(page, where & 0xFFFF_FFFFL, (int) (where >>> 32) & 0xFFFF, (int) (where >>> 48),
          table.symbols, table.lengths);
    };
    for (int i = 0; i < texts.size(); i++) {
      check(read.run(i), texts.get(i));
    }
    operations.put("text of symbols", read);
    operations.put("plain copy", value -> {
      final byte[] text = new byte[starts[value + 1] - starts[value]];
      System.arraycopy(all, starts[value], text, 0, text.length);
      return text;
    });
    final byte[] sought = texts.get(texts.size() / 2);
    operations.put("today: equal", value -> {
      cursor.moveTo(keys.getLong(value));
      return cursor.valueEquals(sought) ? Boolean.TRUE : Boolean.FALSE;
    });
  }

  private static Object sink = Boolean.FALSE;

  private static void run(final Operation operation, final int[] values) {
    for (final int value : values) {
      sink = operation.run(value);
    }
  }

  private static void count(final Map<String, Operation> operations, final boolean callgrind, final int[] values,
      final int warmup, final String[] args) throws IOException, InterruptedException {
    for (final Operation operation : operations.values()) {
      for (int round = 0; round < warmup; round++) {
        run(operation, values);
      }
    }
    if (callgrind) {
      control("--instr=on");
      run(Objects.requireNonNull(operations.get("nothing")), values);
      control("--dump=settle");
      control("--instr=off");
    }
    final ThreadMXBean thread = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    for (final Map.Entry<String, Operation> operation : operations.entrySet()) {
      run(operation.getValue(), values);
      if (callgrind) {
        System.gc();
        control("--instr=on");
        run(operation.getValue(), values);
        control("--zero");
        for (int batch = 0; batch < BATCHES; batch++) {
          run(operation.getValue(), values);
        }
        control("--dump=" + operation.getKey().replace(' ', '_'));
        control("--instr=off");
      } else {
        final long before = thread.getCurrentThreadAllocatedBytes();
        for (int batch = 0; batch < BATCHES; batch++) {
          run(operation.getValue(), values);
        }
        final long bytes = thread.getCurrentThreadAllocatedBytes() - before;
        System.out.println("allocation " + args[3] + ' ' + args[5] + ' ' + operation.getKey() + ": "
            + (double) bytes / (BATCHES * OPERATIONS));
      }
    }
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
