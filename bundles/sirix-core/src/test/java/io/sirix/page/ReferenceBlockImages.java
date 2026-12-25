package io.sirix.page;

import io.sirix.page.interfaces.PageFragmentKey;
import io.sirix.settings.Constants;
import org.jspecify.annotations.Nullable;

import java.io.ByteArrayOutputStream;
import java.util.List;

/**
 * A second encoder of the reference block, written from the wire table of FMT-228 and from nothing
 * else. Tests compare the writer's bytes with it, so it shares no code with the writer.
 */
public final class ReferenceBlockImages {

  private ReferenceBlockImages() {}

  /** A reference with a head key and no hash. */
  public static PageReference reference(final long key) {
    return new PageReference().setKey(key);
  }

  /** A reference with a head key and a hash. */
  public static PageReference reference(final long key, final long hash) {
    final PageReference reference = new PageReference().setKey(key);
    reference.setHash(hash);
    return reference;
  }

  /** Append one older fragment to {@code reference}. */
  public static PageReference fragment(final PageReference reference, final int revision, final long key) {
    return reference.addPageFragment(new PageFragmentKeyImpl(revision, key, 0, 0));
  }

  public static boolean isRegular(final long key) {
    return key >= 0 && (key & 7) == 0;
  }

  /**
   * The block of {@code children} in slot order.
   *
   * @param children the present children; a {@code null} element is a child a HOT indirect page holds
   *        as absent, stored as a reference without a key
   * @param hashes {@code false} for a HOT indirect page, which stores no hash
   */
  public static byte[] block(final List<@Nullable PageReference> children, final boolean hashes) {
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    if (children.isEmpty()) {
      return out.toByteArray();
    }
    long base = 0;
    boolean anyHash = false;
    for (final PageReference child : children) {
      final long key = keyOf(child);
      if (isRegular(key) && key > base) {
        base = key;
      }
      anyHash |= hashes && child != null && child.hasHash();
    }
    uvarint(out, base >>> 3);
    out.write(anyHash
        ? 1
        : 0);
    for (final PageReference child : children) {
      final long key = keyOf(child);
      final List<PageFragmentKey> fragments = child == null
          ? List.of()
          : child.getPageFragments();
      final boolean hash = hashes && child != null && child.hasHash();
      final long flags = (fragments.isEmpty()
          ? 0
          : 1)
          | (hash
              ? 2
              : 0);
      if (key == Constants.NULL_ID_LONG) {
        uvarint(out, 4 | flags);
      } else if (isRegular(key)) {
        uvarint(out, (base - key) | flags);
      } else {
        uvarint(out, (1 << 3) | 4 | flags);
        littleEndian(out, key);
      }
      if (hash) {
        bigEndian(out, child.getHashAsLong());
      }
      if (fragments.isEmpty()) {
        continue;
      }
      boolean raw = !isRegular(key);
      for (final PageFragmentKey fragment : fragments) {
        raw |= !isRegular(fragment.key());
      }
      uvarint(out, ((long) fragments.size() << 1) | (raw
          ? 1
          : 0));
      long previousKey = key;
      for (int index = 0; index < fragments.size(); index++) {
        final PageFragmentKey fragment = fragments.get(index);
        if (index == 0) {
          uvarint(out, fragment.revision() & 0xFFFF_FFFFL);
        } else {
          svarint(out, (long) fragments.get(index - 1).revision() - fragment.revision());
        }
        if (raw) {
          littleEndian(out, fragment.key());
        } else {
          svarint(out, (previousKey - fragment.key()) / 8);
        }
        previousKey = fragment.key();
      }
    }
    return out.toByteArray();
  }

  /** What the fixed-width form took for the same children, in bytes. */
  public static long fixedWidthBytes(final List<@Nullable PageReference> children, final boolean hashes) {
    long bytes = 0;
    for (final PageReference child : children) {
      final int fragments = child == null
          ? 0
          : child.getPageFragments().size();
      if (hashes) {
        bytes += (child != null && child.hasHash()
            ? 18
            : 10) + 12L * fragments;
      } else {
        bytes += 9 + 12L * fragments;
      }
    }
    return bytes;
  }

  /** The bound of FMT-230 for children whose keys are regular and below 2^35. */
  public static long boundBytes(final List<@Nullable PageReference> children) {
    long bytes = children.isEmpty()
        ? 0
        : 6;
    for (final PageReference child : children) {
      final int fragments = child == null
          ? 0
          : child.getPageFragments().size();
      bytes += (child != null && child.hasHash()
          ? 13
          : 5)
          + (fragments == 0
              ? 0
              : 1 + 10L * fragments);
    }
    return bytes;
  }

  public static byte[] uvarint(final long value) {
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    uvarint(out, value);
    return out.toByteArray();
  }

  public static byte[] svarint(final long value) {
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    svarint(out, value);
    return out.toByteArray();
  }

  private static long keyOf(final @Nullable PageReference child) {
    return child == null
        ? Constants.NULL_ID_LONG
        : child.getKey();
  }

  private static void uvarint(final ByteArrayOutputStream out, final long value) {
    long rest = value;
    while (Long.compareUnsigned(rest, 0x7F) > 0) {
      out.write((int) (rest & 0x7F) | 0x80);
      rest >>>= 7;
    }
    out.write((int) rest);
  }

  private static void svarint(final ByteArrayOutputStream out, final long value) {
    uvarint(out, (value << 1) ^ (value >> 63));
  }

  private static void littleEndian(final ByteArrayOutputStream out, final long value) {
    for (int shift = 0; shift < Long.SIZE; shift += Byte.SIZE) {
      out.write((int) (value >>> shift) & 0xFF);
    }
  }

  private static void bigEndian(final ByteArrayOutputStream out, final long value) {
    for (int shift = Long.SIZE - Byte.SIZE; shift >= 0; shift -= Byte.SIZE) {
      out.write((int) (value >>> shift) & 0xFF);
    }
  }
}
