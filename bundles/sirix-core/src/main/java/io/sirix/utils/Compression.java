package io.sirix.utils;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.zip.DataFormatException;
import java.util.zip.Deflater;
import java.util.zip.Inflater;

import static io.sirix.utils.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

/**
 * Compression/Decompression for text values or any other data.
 *
 * @author Johannes Lichtenberger, University of Konstanz
 *
 */
public final class Compression {

  /** Buffer size. */
  public static final int BUFFER_SIZE = 1024;

  /**
   * One per thread: readers decompress at the same time, and the state of one value must not reach
   * another.
   */
  // Sonar S5164: the state of a thread is kept for its next value, and ends with the thread. Removing
  // it
  // would build a native stream for every value.
  @SuppressWarnings("java:S5164")
  private static final ThreadLocal<Deflater> COMPRESSOR = ThreadLocal.withInitial(Deflater::new);

  // Sonar S5164: the state of a thread is kept for its next value, and ends with the thread. Removing
  // it
  // would build a native stream for every value.
  @SuppressWarnings("java:S5164")
  private static final ThreadLocal<Inflater> DECOMPRESSOR = ThreadLocal.withInitial(Inflater::new);

  /** Private constructor to prevent from instantiation. */
  private Compression() {
    throw new AssertionError();
  }

  /**
   * Compress data based on the {@link Deflater}.
   *
   * @param toCompress input byte-array
   * @param level compression level (between -1 and 9 whereas 0 is the weakest and -1 is default)
   * @return compressed byte-array
   * @throws NullPointerException if {@code toCompress} is {@code null}
   */
  public static byte[] compress(final byte[] toCompress, final int level) {
    requireNonNull(toCompress);
    checkArgument(level >= -1 && level <= 9, "level must be between 0 and 9!");

    // Compressed result.
    byte[] compressed;

    final Deflater compressor = COMPRESSOR.get();
    // Set compression level.
    compressor.setLevel(level);

    // Give the compressor the data to compress.
    compressor.reset();
    compressor.setInput(toCompress);
    compressor.finish();

    /*
     * Create an expandable byte array to hold the compressed data. You cannot use an array that's the
     * same size as the orginal because there is no guarantee that the compressed data will be smaller
     * than the uncompressed data.
     */
    try (final ByteArrayOutputStream bos = new ByteArrayOutputStream(toCompress.length)) {
      // Compress the data.
      final byte[] buf = new byte[BUFFER_SIZE];
      while (!compressor.finished()) {
        final int count = compressor.deflate(buf);
        bos.write(buf, 0, count);
      }

      // Get the compressed data.
      compressed = bos.toByteArray();
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }

    return compressed;
  }

  /**
   * Decompress data based on the {@link Inflater}.
   *
   * @param compressed input string
   * @return compressed byte-array
   * @throws NullPointerException if {@code pCompressed} is {@code null}
   */
  public static byte[] decompress(final byte[] compressed) {
    requireNonNull(compressed);

    final Inflater decompressor = DECOMPRESSOR.get();
    // Reset the decompressor and give it the data to compress.
    decompressor.reset();
    decompressor.setInput(compressed);

    // Create an expandable byte array to hold the decompressed data.
    try (final ByteArrayOutputStream bos = new ByteArrayOutputStream(compressed.length)) {
      // Decompress the data.
      final byte[] buf = new byte[BUFFER_SIZE];
      while (!decompressor.finished()) {
        try {
          final int count = decompressor.inflate(buf);
          if (count == 0 && !decompressor.finished()) {
            // Neither input nor progress is left: without this the loop would never end.
            throw new IllegalStateException("The compressed value ends early");
          }
          bos.write(buf, 0, count);
        } catch (final DataFormatException e) {
          throw new IllegalStateException(e);
        }
      }
      // Get the decompressed data.
      return bos.toByteArray();
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }
}
