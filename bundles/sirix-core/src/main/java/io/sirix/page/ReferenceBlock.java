package io.sirix.page;

import io.sirix.node.BytesIn;
import io.sirix.node.BytesOut;
import io.sirix.page.interfaces.PageFragmentKey;
import io.sirix.page.pax.VarInt;
import io.sirix.settings.Constants;

import java.util.List;

/**
 * The stored form of the child references of one page: the reference block of FMT-228, and the
 * refusals of its reader of FMT-229.
 *
 * <p>
 * A block is the base (the largest head key that is a frame offset, divided by eight), the hash
 * form, and one entry per child in slot order. A head key is stored as its distance to the base,
 * the keys of older fragments as distances to the entry before them, in frames of eight bytes. A
 * child with a checksum has one for each of its older fragments as well (FMT-249). The wire table
 * is in the specification; this class is its only writer and its only reader.
 * </p>
 *
 * <p>
 * The class holds no state. A writer folds its children into a {@code long} summary with
 * {@link #summarize}, writes the header, then each child; a reader keeps the bits
 * {@link #readReference} returns and hands them to {@link #finish}. Neither side allocates, except
 * for the fragment entries a decoded reference holds, which are the same objects as before.
 * </p>
 */
final class ReferenceBlock {

  /** Bit 0 of a child's first integer: older fragments follow. */
  private static final long FLAG_FRAGMENTS = 1;

  /** Bit 1: an eight-byte hash follows. */
  private static final long FLAG_HASH = 2;

  /** Bit 2: the head key is not a distance to the base but one of the special keys. */
  private static final long FLAG_SPECIAL = 4;

  /** Special key 0: the reference has no key. */
  private static final long SPECIAL_NO_KEY = 0;

  /** Special key 1: eight bytes with the key follow. */
  private static final long SPECIAL_RAW = 1;

  /** The low three bits of a child's first integer. */
  private static final long FLAG_MASK = 7;

  /** A reference lists at most this many older fragments. */
  private static final int MAX_FRAGMENTS = SerializationType.MAX_OLDER_FRAGMENTS;

  /** The largest key that is a frame offset, in frames. */
  private static final long MAX_FRAMES = Long.MAX_VALUE >>> 3;

  /** Bit of a summary: some child carries a hash. */
  private static final long SUMMARY_HASH = 1;

  /** Bit {@link #readReference} returns for a child that stands at the base. */
  private static final int SEEN_BASE = 1;

  /** Bit {@link #readReference} returns for a child with a hash. */
  private static final int SEEN_HASH = 2;

  private ReferenceBlock() {}

  /** Whether {@code key} can be the offset of a page frame: not negative and a multiple of eight. */
  static boolean isRegular(final long key) {
    return (key & (Long.MIN_VALUE | FLAG_MASK)) == 0;
  }

  // ---------------------------------------------------------------------------------------------
  // Writer
  // ---------------------------------------------------------------------------------------------

  /**
   * Fold one child into the summary of its block. Start with 0.
   *
   * @return the summary: the base in the upper bits, bit 0 set when a child carries a hash
   */
  static long summarize(final long summary, final PageReference reference) {
    final long key = reference.getKey();
    final long base = summary & ~FLAG_MASK;
    final long hash = reference.hasHash()
        ? SUMMARY_HASH
        : summary & SUMMARY_HASH;
    return (isRegular(key)
        ? Math.max(base, key)
        : base) | hash;
  }

  /**
   * Write the base and the hash form of a block with at least one child.
   */
  static void writeHeader(final BytesOut<?> out, final long summary) {
    writeUnsigned(out, summary >>> 3);
    out.writeByte((byte) ((summary & SUMMARY_HASH) != 0
        ? SerializationType.HASH_FORM_XXH3_64
        : SerializationType.HASH_FORM_NONE));
  }

  /** Write a child that its page holds as absent: a reference without a key. */
  static void writeAbsent(final BytesOut<?> out) {
    out.writeByte((byte) (SPECIAL_NO_KEY << 3 | FLAG_SPECIAL));
  }

  /**
   * Write one child.
   *
   * @param summary the summary of all children of the block
   * @throws IllegalStateException if the reference lists more than 255 older fragments, or if only
   *         some of its fragments have a checksum
   */
  static void writeReference(final BytesOut<?> out, final long summary, final PageReference reference) {
    final List<PageFragmentKey> fragments = reference.getPageFragments();
    final int count = fragments.size();
    if (count > MAX_FRAGMENTS) {
      throw new IllegalStateException("Too many page fragments to serialize: " + count + " (max 255)");
    }
    final boolean hash = reference.hasHash();
    final long flags = (count == 0
        ? 0
        : FLAG_FRAGMENTS)
        | (hash
            ? FLAG_HASH
            : 0);
    final long key = reference.getKey();
    final boolean regular = isRegular(key);
    if (regular) {
      writeUnsigned(out, ((summary & ~FLAG_MASK) - key) | flags);
    } else if (key == Constants.NULL_ID_LONG) {
      out.writeByte((byte) (SPECIAL_NO_KEY << 3 | FLAG_SPECIAL | flags));
    } else {
      out.writeByte((byte) (SPECIAL_RAW << 3 | FLAG_SPECIAL | flags));
      out.writeLong(key);
    }
    if (hash) {
      // BytesOut primitives are little-endian; the checksum is stored most significant byte first,
      // as HashAlgorithm.longToBytes() produces it.
      out.writeLong(Long.reverseBytes(reference.getHashAsLong()));
    }
    if (count != 0) {
      writeFragments(out, key, regular, hash, fragments, count);
    }
  }

  private static void writeFragments(final BytesOut<?> out, final long headKey, final boolean headRegular,
      final boolean hash, final List<PageFragmentKey> fragments, final int count) {
    boolean raw = !headRegular;
    for (int index = 0; index < count && !raw; index++) {
      raw = !isRegular(fragments.get(index).key());
    }
    writeUnsigned(out, (long) count << 1 | (raw
        ? 1
        : 0));
    long previousKey = headKey;
    int previousRevision = 0;
    for (int index = 0; index < count; index++) {
      final PageFragmentKey fragment = fragments.get(index);
      final int revision = fragment.revision();
      final long key = fragment.key();
      if (index == 0) {
        writeUnsigned(out, revision & 0xFFFF_FFFFL);
      } else {
        writeSigned(out, (long) previousRevision - revision);
      }
      if (raw) {
        out.writeLong(key);
      } else {
        writeSigned(out, (previousKey - key) >> 3);
      }
      // A fragment was the head of this reference once, so it has a checksum exactly if the head has.
      if (fragment.hasHash() != hash) {
        throw new IllegalStateException(
            "The page at " + headKey + " and its older fragment at " + key + " must both have a checksum or none");
      }
      if (hash) {
        out.writeLong(Long.reverseBytes(fragment.hash()));
      }
      previousKey = key;
      previousRevision = revision;
    }
  }

  private static void writeUnsigned(final BytesOut<?> out, final long value) {
    long rest = value;
    while ((rest & ~0x7FL) != 0) {
      out.writeByte((byte) (rest | 0x80));
      rest >>>= 7;
    }
    out.writeByte((byte) rest);
  }

  private static void writeSigned(final BytesOut<?> out, final long value) {
    writeUnsigned(out, VarInt.zigZagEncode(value));
  }

  // ---------------------------------------------------------------------------------------------
  // Reader
  // ---------------------------------------------------------------------------------------------

  /**
   * Read the base of a block with at least one child.
   *
   * @return the base, a frame offset
   */
  static long readBase(final BytesIn<?> in) {
    final long frames = readUnsigned(in);
    if (frames < 0 || frames > MAX_FRAMES) {
      throw refusal("the base of " + Long.toUnsignedString(frames) + " frames is beyond the key range");
    }
    return frames << 3;
  }

  /**
   * Read the hash form.
   *
   * @return {@link SerializationType#HASH_FORM_NONE} or {@link SerializationType#HASH_FORM_XXH3_64}
   */
  static int readHashForm(final BytesIn<?> in) {
    final int form = in.readByte() & 0xFF;
    if (form != SerializationType.HASH_FORM_NONE && form != SerializationType.HASH_FORM_XXH3_64) {
      throw new IllegalStateException(FormatReservations.refusedHashFormMessage(form,
          "Unknown page reference hash form " + form + " — supported forms are 0 (none) and 1 (XXH3-64)"));
    }
    return form;
  }

  /**
   * Read one child into {@code reference}, which must be new.
   *
   * @param base the result of {@link #readBase}
   * @param form the result of {@link #readHashForm}
   * @return bits for {@link #finish}; combine those of all children with {@code |}
   */
  // Sonar S3776: on the path of every read or commit of this structure and kept as one compiled unit.
  // Splitting it changes what the compiler inlines there.
  @SuppressWarnings("java:S3776")
  static int readReference(final BytesIn<?> in, final long base, final int form, final PageReference reference) {
    final long first = readUnsigned(in);
    int seen = 0;
    final long key;
    if ((first & FLAG_SPECIAL) == 0) {
      final long distance = first & ~FLAG_MASK;
      if (distance < 0 || distance > base) {
        throw refusal("a head key distance of " + Long.toUnsignedString(distance) + " is larger than the base " + base);
      }
      key = base - distance;
      if (distance == 0) {
        seen = SEEN_BASE;
      }
    } else {
      final long special = first >>> 3;
      if (special == SPECIAL_NO_KEY) {
        key = Constants.NULL_ID_LONG;
      } else if (special == SPECIAL_RAW) {
        key = in.readLong();
        if (isRegular(key) || key == Constants.NULL_ID_LONG) {
          throw refusal("the raw head key " + key + " has a shorter form");
        }
      } else {
        throw refusal("unknown special key " + Long.toUnsignedString(special));
      }
    }
    reference.setKey(key);
    if ((first & FLAG_HASH) != 0) {
      if (form != SerializationType.HASH_FORM_XXH3_64) {
        throw refusal("a hash in a block of hash form 0");
      }
      reference.setHash(Long.reverseBytes(in.readLong()));
      seen |= SEEN_HASH;
    }
    if ((first & FLAG_FRAGMENTS) != 0) {
      readFragments(in, key, (first & FLAG_HASH) != 0, reference);
    }
    return seen;
  }

  /**
   * Check what only the whole block shows: that the base is the largest regular head key and that the
   * hash form is the one its children need.
   *
   * @param seen the combined results of {@link #readReference}
   */
  static void finish(final long base, final int form, final int seen) {
    if (base != 0 && (seen & SEEN_BASE) == 0) {
      throw refusal("the base " + base + " is not the largest regular head key");
    }
    if (form == SerializationType.HASH_FORM_XXH3_64 && (seen & SEEN_HASH) == 0) {
      throw refusal("hash form 1 without a hash");
    }
  }

  // Sonar S3776: on the path of every read or commit of this structure and kept as one compiled unit.
  // Splitting it changes what the compiler inlines there.
  @SuppressWarnings("java:S3776")
  private static void readFragments(final BytesIn<?> in, final long headKey, final boolean hash,
      final PageReference reference) {
    final long header = readUnsigned(in);
    final long count = header >>> 1;
    if (count == 0 || count > MAX_FRAGMENTS) {
      throw refusal("fragment count " + count + " (1 to 255)");
    }
    final boolean raw = (header & 1) != 0;
    boolean allRegular = isRegular(headKey);
    if (!raw && !allRegular) {
      throw refusal("fragment distances for the head key " + headKey + ", which is not regular");
    }
    long previousKey = headKey;
    long revision = 0;
    for (int index = 0; index < count; index++) {
      if (index == 0) {
        final long stored = readUnsigned(in);
        if (stored < 0 || stored > 0xFFFF_FFFFL) {
          throw refusal("a fragment revision beyond 32 bits");
        }
        revision = (int) stored;
      } else {
        final long step = readSigned(in);
        final long next = revision - step;
        // revision is an int, so a subtraction that wraps lands within 2^31 of the ends of the long
        // range, which this test refuses as well.
        if (next < Integer.MIN_VALUE || next > Integer.MAX_VALUE) {
          throw refusal("a fragment revision beyond 32 bits");
        }
        revision = next;
      }
      final long key;
      if (raw) {
        key = in.readLong();
        allRegular &= isRegular(key);
      } else {
        final long frames = previousKey >> 3;
        final long distance = readSigned(in);
        if (distance > frames || distance < frames - MAX_FRAMES) {
          throw refusal("a fragment key outside the key range");
        }
        key = previousKey - (distance << 3);
      }
      // Database and resource IDs are set by PageUtils.fixupPageReferenceIds once the page is read.
      reference.addPageFragment(new PageFragmentKeyImpl((int) revision, key, 0, 0, hash, hash
          ? Long.reverseBytes(in.readLong())
          : 0L));
      previousKey = key;
    }
    if (raw && allRegular) {
      throw refusal("raw fragment keys although the head key and every fragment key are regular");
    }
  }

  private static long readUnsigned(final BytesIn<?> in) {
    long value = 0;
    for (int shift = 0; shift < 63; shift += 7) {
      final byte next = in.readByte();
      value |= (long) (next & 0x7F) << shift;
      if (next >= 0) {
        if (next == 0 && shift != 0) {
          throw refusal("a variable-length integer is not in its smallest form");
        }
        return value;
      }
    }
    // The tenth byte holds bit 63 and nothing else.
    final byte last = in.readByte();
    if (last == 0) {
      throw refusal("a variable-length integer is not in its smallest form");
    }
    if (last != 1) {
      throw refusal("a variable-length integer is longer than ten bytes or beyond 64 bits");
    }
    return value | Long.MIN_VALUE;
  }

  private static long readSigned(final BytesIn<?> in) {
    return VarInt.zigZagDecode(readUnsigned(in));
  }

  /** Only refusals call this, so a reader of valid pages pays nothing for the message. */
  private static IllegalStateException refusal(final String reason) {
    return new IllegalStateException("Corrupt reference block: " + reason);
  }
}
