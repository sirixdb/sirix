/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import java.util.ArrayList;
import it.unimi.dsi.fastutil.longs.Long2LongOpenHashMap;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;
import java.util.Arrays;

/**
 * A symbol table for texts (FSST, Boncz, Neumann and Leis 2020): up to 255 symbols of 1 to 8 bytes, a
 * code is one byte, and byte 255 stands in front of a byte without a symbol. For the measurement of
 * docs/ENCODING_GAP.md: {@link #train} builds a table with the counts of the paper and the best cut of
 * the sample (the idea of OptFSST), {@link #encode} finds the shortest code of a text for the table.
 *
 * <p>
 * Stored form: the number of symbols, for each length 1 to 8 how many there are, the bytes of the
 * symbols. Symbols are ordered by length, so no length is stored for each.
 */
final class GapSymbolTable {

  static final int MAX_SYMBOLS = 255;
  static final int ESCAPE = 255;
  private static final int MAX_LENGTH = 8;
  private static final int ROUNDS = 5;
  private static final VarHandle LONG = MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);

  /** The bytes of each symbol, the first in the lowest bits. */
  final long[] symbols = new long[256];
  final byte[] lengths = new byte[256];
  int size;
  /** The symbols that start with a byte, longest first: from {@code first[b]} to {@code first[b + 1]} in {@code order}. */
  private final int[] first = new int[257];
  private final int[] order = new int[256];

  private int[] cost = new int[0];
  private short[] choice = new short[0];

  private static long mask(final int length) {
    return -1L >>> (Long.SIZE - (length << 3));
  }

  private static long load(final byte[] text, final int at, final int end) {
    if (at + Long.BYTES <= text.length) {
      return (long) LONG.get(text, at) & mask(Math.min(MAX_LENGTH, end - at));
    }
    long value = 0;
    for (int i = Math.min(end, at + MAX_LENGTH) - 1; i >= at; i--) {
      value = value << 8 | text[i] & 0xFF;
    }
    return value;
  }

  private void index() {
    final Integer[] sorted = new Integer[size];
    for (int i = 0; i < size; i++) {
      sorted[i] = i;
    }
    Arrays.sort(sorted, (a, b) -> {
      final int byFirst = Integer.compare((int) (symbols[a] & 0xFF), (int) (symbols[b] & 0xFF));
      return byFirst != 0
          ? byFirst
          : lengths[a] != lengths[b]
              ? lengths[b] - lengths[a]
              : Long.compareUnsigned(symbols[a], symbols[b]);
    });
    Arrays.fill(first, 0);
    for (int i = 0; i < size; i++) {
      order[i] = sorted[i];
      first[(int) (symbols[sorted[i]] & 0xFF) + 1]++;
    }
    for (int i = 0; i < 256; i++) {
      first[i + 1] += first[i];
    }
  }

  /** Cut a text into the fewest bytes; {@link #choice} then has the symbol at each place, or -1. */
  private int cut(final byte[] text, final int from, final int to) {
    final int length = to - from;
    if (cost.length <= length) {
      cost = new int[length + 1024];
      choice = new short[length + 1024];
    }
    cost[length] = 0;
    for (int i = length - 1; i >= 0; i--) {
      int least = cost[i + 1] + 2;
      int best = -1;
      final long here = load(text, from + i, to);
      final int b = (int) (here & 0xFF);
      for (int at = first[b]; at < first[b + 1]; at++) {
        final int symbol = order[at];
        final int n = lengths[symbol];
        if (n <= length - i && (here & mask(n)) == symbols[symbol] && cost[i + n] + 1 < least) {
          least = cost[i + n] + 1;
          best = symbol;
        }
      }
      cost[i] = least;
      choice[i] = (short) best;
    }
    return cost[0];
  }

  /**
   * Train a table.
   *
   * @param starts where each sample starts, and behind the last where it ends
   */
  static GapSymbolTable train(final byte[] text, final int[] starts, final int samples) {
    GapSymbolTable table = new GapSymbolTable();
    table.index();
    GapSymbolTable best = table;
    long bestBytes = Long.MAX_VALUE;
    for (int round = 0; round <= ROUNDS; round++) {
      final Long2LongOpenHashMap[] gains = new Long2LongOpenHashMap[MAX_LENGTH + 1];
      for (int i = 1; i <= MAX_LENGTH; i++) {
        gains[i] = new Long2LongOpenHashMap();
      }
      long bytes = 0;
      for (int sample = 0; sample < samples; sample++) {
        final int from = starts[sample];
        final int to = starts[sample + 1];
        bytes += table.cut(text, from, to);
        long previous = 0;
        int previousLength = 0;
        for (int i = 0; i < to - from;) {
          final int symbol = table.choice[i];
          final int n = symbol < 0 ? 1 : table.lengths[symbol];
          final long value = load(text, from + i, to) & mask(n);
          // A byte without a symbol costs two, so a symbol for it saves more than its length says.
          gains[n].addTo(value, n == 1 ? 8 : n);
          if (previousLength > 0 && previousLength < MAX_LENGTH) {
            final int joined = Math.min(MAX_LENGTH, previousLength + n);
            gains[joined].addTo((previous | value << (previousLength << 3)) & mask(joined), joined);
          }
          if (n > 1 && previousLength > 0 && previousLength < MAX_LENGTH) {
            gains[previousLength + 1].addTo(previous | (value & 0xFF) << (previousLength << 3), previousLength + 1);
          }
          previous = value;
          previousLength = n;
          i += n;
        }
      }
      bytes += table.storedBytes();
      if (bytes < bestBytes && round > 0) {
        bestBytes = bytes;
        best = table;
      }
      if (round < ROUNDS) {
        table = pick(gains);
      }
    }
    return best.pruned(text, starts, samples);
  }

  private static GapSymbolTable pick(final Long2LongOpenHashMap[] gains) {
    record Candidate(long value, int length, long gain) {
    }
    final var candidates = new ArrayList<Candidate>();
    for (int n = 1; n <= MAX_LENGTH; n++) {
      final int length = n;
      gains[n].long2LongEntrySet().fastForEach(e -> {
        if (e.getLongValue() > 2L * length) {
          candidates.add(new Candidate(e.getLongKey(), length, e.getLongValue()));
        }
      });
    }
    candidates.sort((a, b) -> a.gain != b.gain
        ? Long.compare(b.gain, a.gain)
        : a.length != b.length
            ? b.length - a.length
            : Long.compareUnsigned(a.value, b.value));
    final GapSymbolTable table = new GapSymbolTable();
    for (final Candidate candidate : candidates) {
      if (table.size == MAX_SYMBOLS) {
        break;
      }
      table.symbols[table.size] = candidate.value;
      table.lengths[table.size++] = (byte) candidate.length;
    }
    table.index();
    return table;
  }

  /** Without the symbols that save less than they take, and in the order of the stored form. */
  private GapSymbolTable pruned(final byte[] text, final int[] starts, final int samples) {
    final long[] uses = new long[256];
    for (int sample = 0; sample < samples; sample++) {
      cut(text, starts[sample], starts[sample + 1]);
      for (int i = 0; i < starts[sample + 1] - starts[sample];) {
        final int symbol = choice[i];
        if (symbol >= 0) {
          uses[symbol]++;
        }
        i += symbol < 0 ? 1 : lengths[symbol];
      }
    }
    final GapSymbolTable table = new GapSymbolTable();
    for (int length = 1; length <= MAX_LENGTH; length++) {
      for (int symbol = 0; symbol < size; symbol++) {
        if (lengths[symbol] == length && uses[symbol] * Math.max(1, length - 1) > length) {
          table.symbols[table.size] = symbols[symbol];
          table.lengths[table.size++] = (byte) length;
        }
      }
    }
    table.index();
    return table;
  }

  int storedBytes() {
    int bytes = 1 + MAX_LENGTH;
    for (int i = 0; i < size; i++) {
      bytes += lengths[i];
    }
    return bytes;
  }

  byte[] store() {
    final byte[] stored = new byte[storedBytes()];
    stored[0] = (byte) size;
    int at = 1 + MAX_LENGTH;
    for (int i = 0; i < size; i++) {
      if (i > 0 && lengths[i] < lengths[i - 1]) {
        throw new IllegalStateException("symbols are not in the order of their lengths");
      }
      stored[lengths[i]]++;
      for (int b = 0; b < lengths[i]; b++) {
        stored[at++] = (byte) (symbols[i] >>> (b << 3));
      }
    }
    return stored;
  }

  /** Read a stored table, and refuse one that is damaged. */
  static GapSymbolTable read(final byte[] stored) {
    if (stored.length < 1 + MAX_LENGTH) {
      throw new IllegalStateException("Damaged symbol table: it ends in its head");
    }
    final GapSymbolTable table = new GapSymbolTable();
    final int size = stored[0] & 0xFF;
    int at = 1 + MAX_LENGTH;
    for (int length = 1; length <= MAX_LENGTH; length++) {
      final int count = stored[length] & 0xFF;
      if (table.size + count > size || at + count * length > stored.length) {
        throw new IllegalStateException("Damaged symbol table: its lengths do not fit its symbols");
      }
      for (int i = 0; i < count; i++, at += length) {
        long value = 0;
        for (int b = length - 1; b >= 0; b--) {
          value = value << 8 | stored[at + b] & 0xFF;
        }
        table.symbols[table.size] = value;
        table.lengths[table.size++] = (byte) length;
      }
    }
    if (table.size != size || at != stored.length) {
      throw new IllegalStateException("Damaged symbol table: it does not end behind its last symbol");
    }
    table.index();
    return table;
  }

  /** The bytes that a text takes with the shortest code. */
  int encodedLength(final byte[] text, final int from, final int length) {
    return cut(text, from, from + length);
  }

  /** Write the shortest code of a text; {@code target} has room for twice its bytes. Returns the end. */
  int encode(final byte[] text, final int from, final int length, final byte[] target, final int targetAt) {
    cut(text, from, from + length);
    int at = targetAt;
    for (int i = 0; i < length;) {
      final int symbol = choice[i];
      if (symbol < 0) {
        target[at++] = (byte) ESCAPE;
        target[at++] = text[from + i++];
      } else {
        target[at++] = (byte) symbol;
        i += lengths[symbol];
      }
    }
    return at;
  }

  /** The bytes of the decoded text, without decoding it. */
  int decodedLength(final byte[] coded, final int from, final int length) {
    int bytes = 0;
    for (int at = from; at < from + length; at++) {
      final int code = coded[at] & 0xFF;
      if (code == ESCAPE) {
        at++;
        if (at >= from + length) {
          throw new IllegalStateException("Damaged coded text: it ends behind an escape");
        }
        bytes++;
      } else if (code >= size) {
        throw new IllegalStateException("Damaged coded text: symbol " + code + " of " + size);
      } else {
        bytes += lengths[code];
      }
    }
    return bytes;
  }

  /**
   * Decode a text in one pass straight into an array that has exactly its length.
   *
   * @param length the bytes of the coded text
   * @param decoded the result of {@link #decodedLength}
   */
  byte[] decode(final byte[] coded, final int from, final int length, final int decoded) {
    final byte[] text = new byte[decoded];
    final int end = from + length;
    int in = from;
    int out = 0;
    // Eight bytes are written for each symbol as long as they fit; the next symbol goes over what is too much.
    final int last = decoded - Long.BYTES;
    while (in < end && out <= last) {
      final int code = coded[in++] & 0xFF;
      if (code == ESCAPE) {
        text[out++] = coded[in++];
      } else {
        LONG.set(text, out, symbols[code]);
        out += lengths[code];
      }
    }
    while (in < end) {
      final int code = coded[in++] & 0xFF;
      if (code == ESCAPE) {
        text[out++] = coded[in++];
      } else {
        long symbol = symbols[code];
        for (int i = lengths[code]; i > 0; i--, symbol >>>= 8) {
          text[out++] = (byte) symbol;
        }
      }
    }
    return text;
  }
}
