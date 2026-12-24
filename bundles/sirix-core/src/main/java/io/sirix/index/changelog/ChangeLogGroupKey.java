package io.sirix.index.changelog;

import org.jspecify.annotations.Nullable;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;

/**
 * Canonical typed group bytes shared by log addressing and aggregate maintenance (FMT-603).
 *
 * <p>
 * A key is the slot prefix and one item for each grouping column. Every value has exactly one
 * encoding, so equal groups have equal keys, and the readers refuse any other form.
 */
public final class ChangeLogGroupKey {
  public static final int MISSING = 0;
  public static final int INTEGER = 1;
  public static final int STRING = 2;
  public static final int BOOLEAN = 3;

  /** A longer key fits into no index slot; its group is not servable. */
  public static final int MAX_BYTES = ChangeLogStorage.CHUNK_BYTES;

  private static final int PREFIX = 1;
  private static final int MISSING_CODE = 0;
  private static final int FALSE_CODE = 4;
  private static final int TRUE_CODE = 5;
  /** The code of 0. A positive integer adds its number of bytes, a negative one subtracts it. */
  private static final int INTEGER_CODE = 0x40;
  /** The code of the empty string. Any other string adds the number of bytes of its length. */
  private static final int STRING_CODE = 0x80;

  private ChangeLogGroupKey() {}

  public static byte @Nullable [] encode(final ChangeLogSlab.Row row, final byte[] kinds, final List<Integer> columns) {
    Objects.requireNonNull(row);
    Objects.requireNonNull(kinds);
    Objects.requireNonNull(columns);
    if (row.flags.length != kinds.length) {
      throw new IllegalArgumentException("Group row and schema must have the same columns");
    }
    if (!row.object) {
      return null;
    }
    byte[] bytes = new byte[sizeEstimate(row, kinds, columns)];
    int offset = start(bytes);
    for (final int column : columns) {
      if (column < 0 || column >= kinds.length) {
        throw new IllegalArgumentException("Invalid group column");
      }
      if (!row.supported(column)) {
        return null;
      }
      if (!row.present(column)) {
        bytes = capacity(bytes, offset + 1);
        offset = putMissing(bytes, offset);
      } else if (kinds[column] == ChangeLogSlab.LONG) {
        bytes = capacity(bytes, offset + 1 + integerBytes(row.numbers[column]));
        offset = putLong(bytes, offset, row.numbers[column]);
      } else if (kinds[column] == ChangeLogSlab.BOOLEAN) {
        bytes = capacity(bytes, offset + 1);
        offset = putBoolean(bytes, offset, row.numbers[column] != 0);
      } else if (kinds[column] == ChangeLogSlab.STRING) {
        final String text = (String) row.text[column];
        if (text.length() > MAX_BYTES) {
          return null;
        }
        final byte[] utf8 = text.getBytes(StandardCharsets.UTF_8);
        bytes = capacity(bytes, offset + 1 + significantBytes(utf8.length) + utf8.length);
        offset = putString(bytes, offset, utf8);
      } else {
        return null;
      }
      if (offset < 0) {
        return null;
      }
    }
    return offset == bytes.length
        ? bytes
        : Arrays.copyOf(bytes, offset);
  }

  /**
   * The size of the key if its strings are ASCII, so that most keys need one array and no copy.
   */
  private static int sizeEstimate(final ChangeLogSlab.Row row, final byte[] kinds, final List<Integer> columns) {
    long size = 1;
    for (final int column : columns) {
      size++;
      if (column < 0 || column >= kinds.length || !row.present(column)) {
        continue;
      }
      if (kinds[column] == ChangeLogSlab.LONG) {
        size += integerBytes(row.numbers[column]);
      } else if (kinds[column] == ChangeLogSlab.STRING && row.text[column] instanceof final String text) {
        size += significantBytes(text.length()) + text.length();
      }
    }
    return (int) Math.min(MAX_BYTES, size);
  }

  private static byte[] capacity(final byte[] bytes, final int required) {
    return required <= bytes.length || bytes.length == MAX_BYTES
        ? bytes
        : Arrays.copyOf(bytes, Math.min(MAX_BYTES, Math.max(required, bytes.length * 2)));
  }

  /** Starts a key and returns the offset of its first item. */
  public static int start(final byte[] key) {
    key[0] = PREFIX;
    return 1;
  }

  /** Writes one item and returns the offset after it, or -1 if the array cannot hold it. */
  public static int putMissing(final byte[] key, final int offset) {
    return put(key, offset, MISSING_CODE, 0, 0);
  }

  /** Writes one item and returns the offset after it, or -1 if the array cannot hold it. */
  public static int putLong(final byte[] key, final int offset, final long value) {
    return put(key, offset, integerCode(value), value, integerBytes(value));
  }

  /** Writes one item and returns the offset after it, or -1 if the array cannot hold it. */
  public static int putBoolean(final byte[] key, final int offset, final boolean value) {
    return put(key, offset, value
        ? TRUE_CODE
        : FALSE_CODE, 0, 0);
  }

  /** Writes one item and returns the offset after it, or -1 if the array cannot hold it. */
  public static int putString(final byte[] key, final int offset, final byte[] utf8) {
    final int lengthBytes = significantBytes(utf8.length);
    if (utf8.length > key.length - offset - 1 - lengthBytes) {
      return -1;
    }
    final int text = put(key, offset, STRING_CODE + lengthBytes, utf8.length, lengthBytes);
    System.arraycopy(utf8, 0, key, text, utf8.length);
    return text + utf8.length;
  }

  private static int put(final byte[] key, final int offset, final int code, final long number, final int length) {
    if (length > key.length - offset - 1) {
      return -1;
    }
    key[offset] = (byte) code;
    for (int at = length; at > 0; at--) {
      key[offset + at] = (byte) (number >>> ((length - at) << 3));
    }
    return offset + 1 + length;
  }

  private static int integerCode(final long value) {
    return value < 0
        ? INTEGER_CODE - integerBytes(value)
        : INTEGER_CODE + integerBytes(value);
  }

  /** A negative integer keeps at least one byte, so that its code differs from that of 0. */
  private static int integerBytes(final long value) {
    return value < 0
        ? Math.max(1, significantBytes(~value))
        : significantBytes(value);
  }

  private static int significantBytes(final long value) {
    return (Long.SIZE - Long.numberOfLeadingZeros(value) + 7) >>> 3;
  }

  /** Bytes of the number behind a code: an integer, or the length of a string. */
  private static int numberBytes(final int code) {
    if (code < INTEGER_CODE - Long.BYTES) {
      return 0;
    }
    return code < STRING_CODE
        ? Math.abs(code - INTEGER_CODE)
        : code - STRING_CODE;
  }

  /**
   * What the item at an offset is: {@link #MISSING}, {@link #INTEGER}, {@link #STRING} or
   * {@link #BOOLEAN}.
   */
  public static int kind(final byte[] key, final int offset) {
    if (offset >= key.length) {
      throw new IllegalStateException("Truncated temporal group key");
    }
    final int code = key[offset] & 0xFF;
    if (code == MISSING_CODE) {
      return MISSING;
    }
    if (code == FALSE_CODE || code == TRUE_CODE) {
      return BOOLEAN;
    }
    if (code >= INTEGER_CODE - Long.BYTES && code <= INTEGER_CODE + Long.BYTES) {
      return INTEGER;
    }
    // A key has at most 2,048 bytes, so the length of a string never needs more than two.
    if (code >= STRING_CODE && code <= STRING_CODE + Short.BYTES) {
      return STRING;
    }
    throw new IllegalStateException("Invalid temporal group value kind");
  }

  /** Offset after the item at an offset; checks the whole item. */
  public static int end(final byte[] key, final int offset) {
    final int kind = kind(key, offset);
    if (kind == INTEGER) {
      longAt(key, offset);
    }
    final int end = offset + 1 + numberBytes(key[offset] & 0xFF);
    return kind == STRING
        ? end + stringLength(key, offset)
        : end;
  }

  /** The first item must follow the prefix of a group key. */
  public static int first(final byte[] key) {
    if (key.length == 0 || key[0] != PREFIX) {
      throw new IllegalStateException("Invalid temporal group key");
    }
    return 1;
  }

  public static long longAt(final byte[] key, final int offset) {
    final int code = key[offset] & 0xFF;
    final int length = Math.abs(code - INTEGER_CODE);
    if (length > Long.BYTES || offset + length >= key.length) {
      throw new IllegalStateException("Invalid temporal group integer");
    }
    long value = code < INTEGER_CODE
        ? -1
        : 0;
    for (int at = 1; at <= length; at++) {
      value = value << Byte.SIZE | key[offset + at] & 0xFF;
    }
    if (integerCode(value) != code) {
      throw new IllegalStateException("Temporal group integer is not in its shortest form");
    }
    return value;
  }

  public static boolean booleanAt(final byte[] key, final int offset) {
    return key[offset] == TRUE_CODE;
  }

  public static String stringAt(final byte[] key, final int offset) {
    final int length = stringLength(key, offset);
    return new String(key, offset + 1 + numberBytes(key[offset] & 0xFF), length, StandardCharsets.UTF_8);
  }

  private static int stringLength(final byte[] key, final int offset) {
    final int lengthBytes = numberBytes(key[offset] & 0xFF);
    final int start = offset + 1 + lengthBytes;
    if (start > key.length) {
      throw new IllegalStateException("Truncated temporal group string");
    }
    int length = 0;
    for (int at = offset + 1; at < start; at++) {
      length = length << Byte.SIZE | key[at] & 0xFF;
    }
    if (significantBytes(length) != lengthBytes || length > key.length - start) {
      throw new IllegalStateException("Invalid temporal group string length");
    }
    return length;
  }
}
