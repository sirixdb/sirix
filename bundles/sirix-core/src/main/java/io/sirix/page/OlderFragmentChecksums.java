package io.sirix.page;

import io.sirix.exception.SirixCorruptionException;
import io.sirix.node.BytesIn;
import io.sirix.node.BytesOut;
import io.sirix.page.interfaces.Page;
import io.sirix.page.interfaces.PageFragmentKey;
import io.sirix.settings.Constants;
import org.jspecify.annotations.Nullable;

import java.util.List;

/**
 * The checksum list of a page that is stored as a fragment with older ones (FMT-249).
 *
 * <p>
 * A reference has the checksum of the newest fragment of its page and the keys of all of them. The
 * newest fragment, the head, has the checksums of the others in the order of the reference. This
 * class is the only writer and the only reader of the list, and holds the rules between it and the
 * reference. In memory the list is a {@code long[]} that nobody changes once a page has it, so
 * copies of a page share it; {@code null} says that there is none.
 * </p>
 */
public final class OlderFragmentChecksums {

  /** Envelope flag of the page kinds with fragments: the list follows the envelope. */
  public static final byte FLAG = 0x40;

  /** The most checksums a list can hold: as many as a reference can name older fragments. */
  private static final int MAX_CHECKSUMS = SerializationType.MAX_OLDER_FRAGMENTS;

  private OlderFragmentChecksums() {}

  /**
   * Read the list that {@code flags} announces.
   *
   * @param source the page image, positioned behind the envelope
   * @param flags the envelope flags
   * @return the checksums, newest fragment first, or {@code null} without the flag
   * @throws IllegalStateException if the list is empty or ends behind the image
   */
  static long @Nullable [] read(final BytesIn<?> source, final byte flags) {
    if ((flags & FLAG) == 0) {
      return null;
    }
    final long[] checksums = new long[readCount(source)];
    for (int i = 0; i < checksums.length; i++) {
      checksums[i] = Long.reverseBytes(source.readLong());
    }
    return checksums;
  }

  /**
   * Step over the list of a page that is read without verification.
   *
   * @return the number of checksums in the list, 0 without the flag
   */
  static int skip(final BytesIn<?> source, final byte flags) {
    if ((flags & FLAG) == 0) {
      return 0;
    }
    final int count = readCount(source);
    source.skip((long) count * Long.BYTES);
    return count;
  }

  /**
   * Refuse a list in a page that is read as a whole of its own, through a reference without older
   * fragments.
   */
  public static void requireNone(final BytesIn<?> source, final byte flags) {
    if ((flags & FLAG) != 0) {
      throw new SirixCorruptionException(Constants.NULL_ID_LONG, mismatch(0, readCount(source)));
    }
  }

  private static int readCount(final BytesIn<?> source) {
    final int count = source.readByte() & 0xFF;
    if (count == 0) {
      throw new IllegalStateException("Corrupt page: a list with the checksums of 0 older fragments");
    }
    if (source.remaining() < (long) count * Long.BYTES) {
      throw new IllegalStateException(
          "Corrupt page: the checksums of " + count + " older fragments end behind the page image");
    }
    return count;
  }

  /** The envelope flag for a page with {@code checksums}. */
  static byte flag(final long @Nullable [] checksums) {
    return checksums == null
        ? 0
        : FLAG;
  }

  /** The bytes of the list in a page image. */
  static int bytes(final long @Nullable [] checksums) {
    return checksums == null
        ? 0
        : 1 + checksums.length * Long.BYTES;
  }

  /** Write the list behind an envelope that has {@link #flag} of the same checksums. */
  static void write(final BytesOut<?> sink, final long @Nullable [] checksums) {
    if (checksums == null) {
      return;
    }
    if (checksums.length == 0 || checksums.length > MAX_CHECKSUMS) {
      throw new IllegalStateException(
          "A page lists the checksums of 1 to " + MAX_CHECKSUMS + " older fragments, not of " + checksums.length);
    }
    sink.writeByte((byte) checksums.length);
    for (final long checksum : checksums) {
      // BytesOut primitives are little-endian; a checksum is stored most significant byte first.
      sink.writeLong(Long.reverseBytes(checksum));
    }
  }

  /**
   * The list of the page that will replace the head {@code reference} still names, once the older
   * fragments of the new page are set on the reference.
   *
   * <p>
   * When the first of them is the head, its checksum comes from the reference and the others from the
   * list of the head. Otherwise the reference still names the older fragments the head named, and the
   * list stays that of the head. A checksum that neither has is not computed: the list is then
   * {@code null}, and {@link #requireStorable} refuses the page.
   * </p>
   *
   * @param reference the reference with the key and the checksum of the head, and with the older
   *        fragments of the new page
   * @param ofHead the list of the head
   * @return the list of the new page, {@code null} if it has no older fragments
   */
  public static long @Nullable [] ofSuccessor(final PageReference reference, final long @Nullable [] ofHead) {
    final List<PageFragmentKey> older = reference.getPageFragments();
    final int count = older.size();
    if (count == 0) {
      return null;
    }
    if (older.getFirst().key() != reference.getKey()) {
      return ofHead;
    }
    final int known = ofHead == null
        ? 0
        : ofHead.length;
    if (!reference.hasHash() || known < count - 1) {
      return null;
    }
    final long[] checksums = new long[count];
    checksums[0] = reference.getHashAsLong();
    for (int i = 1; i < count; i++) {
      checksums[i] = ofHead[i - 1];
    }
    return checksums;
  }

  /**
   * Refuse a head whose list is not the one its reference needs. A reader calls this for every page
   * it reached through a reference, before it uses a checksum of the list.
   *
   * @param reference the reference that names the page as its newest fragment
   * @param checksums the list of the page
   * @throws SirixCorruptionException if the list is missing, shorter or longer than the reference
   *         says
   */
  public static void requireOfHead(final PageReference reference, final long @Nullable [] checksums) {
    requireOfHead(reference, checksums == null
        ? 0
        : checksums.length);
  }

  /** {@link #requireOfHead(PageReference, long[])} for a page of which only the length is known. */
  public static void requireOfHead(final PageReference reference, final int actual) {
    final int expected = reference.getPageFragments().size();
    if (actual != expected) {
      throw new SirixCorruptionException(reference.getKey(), mismatch(expected, actual));
    }
  }

  /**
   * Refuse to store a page whose list is not the one its reference needs: nobody could read it again.
   *
   * @param reference the reference that will name the page
   * @param page the page, of any kind
   * @throws IllegalStateException if the page does not have one checksum for each older fragment
   */
  public static void requireStorable(final PageReference reference, final Page page) {
    final long[] checksums = page.getOlderFragmentChecksums();
    final int expected = reference.getPageFragments().size();
    final int actual = checksums == null
        ? 0
        : checksums.length;
    if (actual != expected) {
      throw new IllegalStateException(
          "A " + page.getClass().getSimpleName() + " cannot be stored: " + mismatch(expected, actual));
    }
  }

  private static String mismatch(final int expected, final int actual) {
    final String fault = actual == 0
        ? "missing"
        : actual < expected
            ? "too short"
            : "too long";
    return "the list with the checksums of its older fragments is " + fault + ": " + actual + " checksums for "
        + expected + " older fragments";
  }
}
