package io.sirix.damage;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;

/**
 * Finds and damages page frames in the data file of a closed resource, for tests of FMT-248. It
 * knows only the frame of FMT-202, {@code [u32 length][image]} on an 8-byte boundary with the page
 * kind in the first byte of the image, so it asks no code under test where a page is.
 */
public final class StoredPageDamage {

  /** The {@code PageKind} IDs the tests damage, as FMT-201 lists them. */
  public static final int RECORD_PAGE = 1;
  public static final int INDIRECT_PAGE = 4;
  public static final int OVERFLOW_PAGE = 9;
  public static final int HOT_LEAF_PAGE = 12;
  /** A document page whose records are stored as rows (FMT-260). */
  public static final int ROW_PAGE = 22;

  /** Bit of the length word that puts the end of the frame behind the end of any test file. */
  public static final int LENGTH_BIT_BEYOND_FILE = 30;

  private static final int FIRST_PAGE = 3 * 4096;

  /** A stored page: its offset, the key other pages reference it by, and the length of its image. */
  public record Frame(long offset, int kind, int length) {
  }

  private StoredPageDamage() {}

  public static Path dataFile(final Path database, final String resource) {
    return database.resolve("resources").resolve(resource).resolve("data").resolve("sirix.data");
  }

  public static List<Frame> frames(final Path dataFile, final int kind) throws IOException {
    final List<Frame> frames = new ArrayList<>();
    try (FileChannel channel = FileChannel.open(dataFile, StandardOpenOption.READ)) {
      final long size = channel.size();
      final ByteBuffer head = ByteBuffer.allocate(Integer.BYTES + 1).order(ByteOrder.LITTLE_ENDIAN);
      for (long at = FIRST_PAGE; at + head.capacity() <= size;) {
        channel.read(head.clear(), at);
        final int length = head.getInt(0);
        if (length <= 0) {
          at += Long.BYTES;
          continue;
        }
        if (head.get(Integer.BYTES) == kind) {
          frames.add(new Frame(at, kind, length));
        }
        at = (at + Integer.BYTES + length + Long.BYTES - 1) & -Long.BYTES;
      }
    }
    return frames;
  }

  /** Flips one bit; bits 0 to 31 are those of the length word, the next ones those of the image. */
  public static void flipBit(final Path dataFile, final Frame frame, final int bit) throws IOException {
    try (FileChannel channel = FileChannel.open(dataFile, StandardOpenOption.READ, StandardOpenOption.WRITE)) {
      final long at = frame.offset() + bit / Byte.SIZE;
      final ByteBuffer one = ByteBuffer.allocate(1);
      channel.read(one, at);
      one.put(0, (byte) (one.get(0) ^ (1 << bit % Byte.SIZE)));
      channel.write(one.rewind(), at);
    }
  }

  /** Writes the frame of {@code source} over the start of {@code target}, a page of another kind. */
  public static void overwrite(final Path dataFile, final Frame target, final Frame source) throws IOException {
    if (source.length() > target.length()) {
      throw new IllegalArgumentException("The page to copy is longer than the one to replace");
    }
    try (FileChannel channel = FileChannel.open(dataFile, StandardOpenOption.READ, StandardOpenOption.WRITE)) {
      final ByteBuffer bytes = ByteBuffer.allocate(Integer.BYTES + source.length());
      channel.read(bytes, source.offset());
      channel.write(bytes.rewind(), target.offset());
    }
  }
}
