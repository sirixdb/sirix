package io.sirix.index.changelog;

import org.jspecify.annotations.Nullable;

import java.util.List;
import java.util.Objects;

/** The record changes of one revision (FMT-237). A slab is self-contained. */
public final class ChangeLogSlab {
  public static final int MAGIC = 0x53434c47;
  public static final int FORMAT = 5;
  /** Magic, format, projection, revision, base, column count, one byte of kinds and no entries. */
  static final int MIN_BYTES = 11;
  public static final byte LONG = 1;
  public static final byte STRING = 2;
  public static final byte BOOLEAN = 3;
  public static final byte DOUBLE = 4;
  public static final byte STRING_SET = 5;
  public static final byte TIMESTAMP = 6;
  public static final byte DATE = 7;
  public static final byte PRESENT = 1;
  public static final byte UNREPRESENTABLE = 2;
  public static final byte NON_INTEGRAL = 4;
  public static final byte NON_DOUBLE = 8;

  /** Primitive lanes and row-local provenance. Owned by the capture, never borrowed from a leaf. */
  public static final class Row {
    public final boolean object;
    public final byte[] flags;
    public final long[] numbers;
    public final Object[] text;

    public Row(final boolean object, final int columns) {
      if (columns < 1 || columns > 65535) {
        throw new IllegalArgumentException("Invalid change-log column count");
      }
      this.object = object;
      flags = new byte[columns];
      numbers = new long[columns];
      text = new Object[columns];
    }

    /** A row without text values, which shares its empty texts with others. */
    Row(final boolean object, final int columns, final Object[] noText) {
      this.object = object;
      flags = new byte[columns];
      numbers = new long[columns];
      text = noText;
    }

    public Row copy() {
      final Row copy = new Row(object, flags.length);
      System.arraycopy(flags, 0, copy.flags, 0, flags.length);
      System.arraycopy(numbers, 0, copy.numbers, 0, flags.length);
      System.arraycopy(text, 0, copy.text, 0, flags.length);
      return copy;
    }

    public boolean present(final int column) {
      return (flags[column] & PRESENT) != 0;
    }

    public boolean supported(final int column) {
      return (flags[column] & (UNREPRESENTABLE | NON_INTEGRAL)) == 0;
    }

    public boolean exceptional() {
      if (!object) {
        return true;
      }
      for (final byte flag : flags) {
        if ((flag & ~PRESENT) != 0) {
          return true;
        }
      }
      return false;
    }
  }

  // Internal serialization carrier; masks are primitive lanes rather than value-equality keys. The
  // entries of a decoded slab share their masks, which must not be changed.
  @SuppressWarnings("ArrayRecordComponent")
  public record Entry(long record, long[] changed, @Nullable Row before, @Nullable Row after) {
    public Entry {
      if (record < 0) {
        throw new IllegalArgumentException("Negative change-log record");
      }
      Objects.requireNonNull(changed);
    }
  }

  private final int projection;
  private final int revision;
  private final int baseRevision;
  private final byte[] kinds;
  private final List<Entry> entries;

  public ChangeLogSlab(final int projection, final int revision, final int baseRevision, final byte[] kinds,
      final List<Entry> entries) {
    this(kinds.clone(), List.copyOf(entries), projection, revision, baseRevision);
  }

  /**
   * A slab that keeps {@code kinds} and {@code entries} instead of copies. Nobody else may change
   * them.
   */
  static ChangeLogSlab owning(final int projection, final int revision, final int baseRevision, final byte[] kinds,
      final List<Entry> entries) {
    return new ChangeLogSlab(kinds, entries, projection, revision, baseRevision);
  }

  private ChangeLogSlab(final byte[] kinds, final List<Entry> entries, final int projection, final int revision,
      final int baseRevision) {
    if (projection < 0 || revision < 1 || baseRevision < 0 || baseRevision >= revision || kinds.length < 1
        || kinds.length > 65535) {
      throw new IllegalArgumentException("Invalid change-log header");
    }
    for (final byte kind : kinds) {
      if (kind < LONG || kind > DATE) {
        throw new IllegalArgumentException("Unknown change-log cell kind");
      }
    }
    this.projection = projection;
    this.revision = revision;
    this.baseRevision = baseRevision;
    this.kinds = kinds;
    this.entries = entries;
    long previous = -1;
    for (final Entry entry : entries) {
      if (entry.record <= previous || entry.changed.length != (kinds.length + 63) / 64
          || (entry.before != null && entry.before.flags.length != kinds.length)
          || (entry.after != null && entry.after.flags.length != kinds.length)) {
        throw new IllegalArgumentException("Invalid change-log entry shape or ordering");
      }
      previous = entry.record;
    }
  }

  public int projection() {
    return projection;
  }

  public int revision() {
    return revision;
  }

  public int baseRevision() {
    return baseRevision;
  }

  public byte[] kinds() {
    return kinds.clone();
  }

  public List<Entry> entries() {
    return entries;
  }

  /** The bytes of FMT-237. Equal content gives equal bytes. */
  public byte[] encode() {
    return new ChangeLogSlabEncoder(this).encode();
  }

  /**
   * Read a slab back.
   *
   * @throws IllegalStateException if the bytes are not those of a slab
   */
  public static ChangeLogSlab decode(final byte[] bytes) {
    return new ChangeLogSlabDecoder(bytes).decode();
  }

  /** Whether a cell with these flags has a value in its column. */
  static boolean carries(final int flags, final byte kind) {
    return (flags & PRESENT) != 0 && ((flags & UNREPRESENTABLE) == 0 || kind == TIMESTAMP);
  }
}
