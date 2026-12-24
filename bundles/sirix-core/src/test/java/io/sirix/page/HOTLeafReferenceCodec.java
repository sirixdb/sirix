package io.sirix.page;

import io.sirix.index.IndexType;
import java.io.ByteArrayOutputStream;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.List;

/**
 * Writes a HOT leaf image from the text of FMT-210, FMT-211 and FMT-227 to FMT-229 alone, bit by
 * bit and without any production code, so that the engine's writer has something to be compared
 * with. It favours the wording of the specification over speed.
 */
public final class HOTLeafReferenceCodec {
  /** Forms of a written frame, as the forms byte names them. */
  public enum KeyForm {
    SUFFIX_BYTES, BIT_COLUMNS,
    /** The rule of FMT-217: bit columns up to 64 suffix bytes unless suffix bytes are smaller. */
    CHOSEN
  }

  public record Entry(byte[] key, byte[] value) {
  }

  private HOTLeafReferenceCodec() {}

  public static byte[] encode(final IndexType type, final long pageKey, final int revision, final int prefixLength,
      final List<Entry> entries, final boolean complete, final long[] sidePairs, final KeyForm keyForm) {
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    out.write(0x0c);
    out.write(0);
    out.write(sidePairs.length == 0
        ? 0
        : 1);
    stopBit(out, pageKey);
    little(out, revision, 4);
    out.write(type.getID());
    little(out, prefixLength, 2);
    if (!entries.isEmpty()) {
      out.write(entries.getFirst().key(), 0, prefixLength);
    }
    little(out, entries.size() | (complete
        ? 1L << 31
        : 0), 4);
    if (!entries.isEmpty()) {
      final List<byte[]> suffixes = new ArrayList<>();
      final List<byte[]> values = new ArrayList<>();
      for (final Entry entry : entries) {
        suffixes.add(slice(entry.key(), prefixLength, entry.key().length));
        values.add(entry.value());
      }
      final byte[] plain = suffixBytes(suffixes);
      final boolean short64 = suffixes.stream().allMatch(suffix -> suffix.length <= 64);
      final byte[] bits = short64 && keyForm != KeyForm.SUFFIX_BYTES
          ? bitColumns(suffixes)
          : null;
      final boolean useBits = bits != null && (keyForm == KeyForm.BIT_COLUMNS || bits.length <= plain.length);
      final boolean postings = isPostingKind(type);
      out.write((useBits
          ? 1
          : 0)
          | (postings
              ? 0x10
              : 0));
      out.writeBytes(useBits
          ? bits
          : plain);
      out.writeBytes(postings
          ? postings(values)
          : suffixBytes(values)); // opaque values have the layout of suffix bytes
    }
    if (sidePairs.length != 0) {
      stopBit(out, sidePairs.length / 2);
      for (final long side : sidePairs) {
        little(out, side, 8);
      }
    }
    return out.toByteArray();
  }

  public static boolean isPostingKind(final IndexType type) {
    return type == IndexType.PATH || type == IndexType.CAS || type == IndexType.NAME || type == IndexType.VALIDTIME;
  }

  /** Form 0 of both sections: least length, total, span column, bytes. */
  private static byte[] suffixBytes(final List<byte[]> parts) {
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    int least = Integer.MAX_VALUE;
    int total = 0;
    for (final byte[] part : parts) {
      least = Math.min(least, part.length);
      total += part.length;
    }
    little(out, least, 2);
    little(out, total, 2);
    final int[] lengths = new int[parts.size()];
    for (int i = 0; i < lengths.length; i++) {
      lengths[i] = parts.get(i).length;
    }
    spans(out, lengths, least, total);
    parts.forEach(out::writeBytes);
    return out.toByteArray();
  }

  private static byte[] bitColumns(final List<byte[]> suffixes) {
    int least = Integer.MAX_VALUE;
    int longest = 0;
    for (final byte[] suffix : suffixes) {
      least = Math.min(least, suffix.length);
      longest = Math.max(longest, suffix.length);
    }
    final int bitCount = longest * 8;
    final boolean[] varying = new boolean[bitCount];
    for (int bit = 0; bit < bitCount; bit++) {
      for (final byte[] suffix : suffixes) {
        varying[bit] |= bit(suffix, bit) != bit(suffixes.getFirst(), bit);
      }
    }
    final boolean[] stored = twoRuns(varying);
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    out.write(least);
    out.write(longest);
    for (int kind = 0; kind < 2; kind++) {
      for (int at = 0; at < longest; at++) {
        int value = 0;
        for (int b = 0; b < 8; b++) {
          final int bit = at * 8 + b;
          final boolean set = kind == 0
              ? stored[bit]
              : !stored[bit] && bit(suffixes.getFirst(), bit);
          value = value << 1 | (set
              ? 1
              : 0);
        }
        out.write(value);
      }
    }
    final List<BigInteger> lengths = new ArrayList<>();
    for (final byte[] suffix : suffixes) {
      lengths.add(BigInteger.valueOf(suffix.length - least));
    }
    column(out, lengths, width(longest - least));

    // Join adjacent words while their stored bits fit 64.
    List<Integer> group = new ArrayList<>();
    for (int from = 0; from < bitCount; from += 64) {
      final List<Integer> word = new ArrayList<>();
      for (int bit = from; bit < Math.min(bitCount, from + 64); bit++) {
        if (stored[bit]) {
          word.add(bit);
        }
      }
      if (group.size() + word.size() > 64) {
        codeColumn(out, suffixes, group);
        group = new ArrayList<>();
      }
      group.addAll(word);
    }
    codeColumn(out, suffixes, group);
    return out.toByteArray();
  }

  /**
   * FMT-228: per word everything between its varying bits, without the first longest run between
   * them.
   */
  private static boolean[] twoRuns(final boolean[] varying) {
    final boolean[] stored = varying.clone();
    for (int from = 0; from < varying.length; from += 64) {
      final int to = Math.min(varying.length, from + 64);
      int previous = -1;
      int gapStart = 0;
      int gapEnd = 0;
      for (int bit = from; bit < to; bit++) {
        if (varying[bit]) {
          if (previous >= 0 && bit - previous - 1 > gapEnd - gapStart) {
            gapStart = previous + 1;
            gapEnd = bit;
          }
          for (int between = previous + 1; previous >= 0 && between < bit; between++) {
            stored[between] = true;
          }
          previous = bit;
        }
      }
      for (int bit = gapStart; bit < gapEnd; bit++) {
        stored[bit] = false;
      }
    }
    return stored;
  }

  private static void codeColumn(final ByteArrayOutputStream out, final List<byte[]> suffixes,
      final List<Integer> bits) {
    final List<BigInteger> codes = new ArrayList<>();
    for (final byte[] suffix : suffixes) {
      BigInteger code = BigInteger.ZERO;
      for (final int bit : bits) {
        code = code.shiftLeft(1);
        if (bit(suffix, bit)) {
          code = code.setBit(0);
        }
      }
      codes.add(code);
    }
    column(out, codes, bits.size());
  }

  /** The ordinals of a plain posting, or null when the value is not one. */
  public static int[] plainPosting(final byte[] value) {
    if (value.length < 2 || value[0] != 0) {
      return null;
    }
    final int count = value[1] & 0xff;
    if (count < 1 || count > 64 || value.length != 2 + 8 * count) {
      return null;
    }
    final int[] ordinals = new int[count];
    for (int i = 0; i < count; i++) {
      final BigInteger ordinal = new BigInteger(slice(value, 2 + 8 * i, 10 + 8 * i));
      if (ordinal.signum() < 0 || ordinal.bitLength() > 16 || (i > 0 && ordinal.intValue() <= ordinals[i - 1])) {
        return null;
      }
      ordinals[i] = ordinal.intValue();
    }
    return ordinals;
  }

  private static byte[] postings(final List<byte[]> values) {
    final int[] counts = new int[values.size()];
    final List<Integer> ordinals = new ArrayList<>();
    final List<Integer> carried = new ArrayList<>();
    int least = Integer.MAX_VALUE;
    int base = Integer.MAX_VALUE;
    int largest = 0;
    for (int i = 0; i < counts.length; i++) {
      final byte[] value = values.get(i);
      final int[] plain = plainPosting(value);
      if (plain != null) {
        counts[i] = plain.length;
        for (final int ordinal : plain) {
          ordinals.add(ordinal);
          base = Math.min(base, ordinal);
          largest = Math.max(largest, ordinal);
        }
      } else if (value.length != 1 || value[0] != (byte) 0xfe) {
        carried.add(i);
      }
      least = Math.min(least, counts[i]);
    }
    if (ordinals.isEmpty()) {
      base = 0;
    }
    final int ordinalWidth = width(largest - base);
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    out.write(least);
    little(out, ordinals.size(), 2);
    little(out, base, 2);
    out.write(ordinalWidth);
    little(out, carried.size(), 2);
    spans(out, counts, least, ordinals.size());
    final List<BigInteger> residuals = new ArrayList<>();
    for (final int ordinal : ordinals) {
      residuals.add(BigInteger.valueOf(ordinal - base));
    }
    column(out, residuals, ordinalWidth);
    for (final int index : carried) {
      little(out, index, 2);
    }
    int end = 0;
    for (final int index : carried) {
      end += values.get(index).length;
      little(out, end, 2);
    }
    for (final int index : carried) {
      out.writeBytes(values.get(index));
    }
    return out.toByteArray();
  }

  private static void spans(final ByteArrayOutputStream out, final int[] lengths, final int least, final int total) {
    final List<BigInteger> residuals = new ArrayList<>();
    int end = 0;
    for (int i = 0; i < lengths.length; i++) {
      end += lengths[i];
      residuals.add(BigInteger.valueOf(end - (long) (i + 1) * least));
    }
    column(out, residuals, width(total - lengths.length * least));
  }

  /** A packed column of FMT-227: value i in bits [i * width, (i + 1) * width), little-endian. */
  private static void column(final ByteArrayOutputStream out, final List<BigInteger> values, final int width) {
    BigInteger bits = BigInteger.ZERO;
    for (int i = 0; i < values.size(); i++) {
      bits = bits.or(values.get(i).shiftLeft(i * width));
    }
    for (int at = 0, bytes = (values.size() * width + 7) / 8; at < bytes; at++) {
      out.write(bits.shiftRight(8 * at).intValue() & 0xff);
    }
  }

  private static int width(final int largest) {
    return BigInteger.valueOf(largest).bitLength();
  }

  private static boolean bit(final byte[] bytes, final int bit) {
    return bit / 8 < bytes.length && (bytes[bit / 8] >>> 7 - bit % 8 & 1) != 0;
  }

  private static void stopBit(final ByteArrayOutputStream out, final long value) {
    long rest = value;
    while ((rest & ~0x7fL) != 0) {
      out.write((int) (rest & 0x7f | 0x80));
      rest >>>= 7;
    }
    out.write((int) rest);
  }

  private static void little(final ByteArrayOutputStream out, final long value, final int bytes) {
    for (int i = 0; i < bytes; i++) {
      out.write((int) (value >>> 8 * i));
    }
  }

  private static byte[] slice(final byte[] bytes, final int from, final int to) {
    final byte[] result = new byte[to - from];
    System.arraycopy(bytes, from, result, 0, result.length);
    return result;
  }
}
