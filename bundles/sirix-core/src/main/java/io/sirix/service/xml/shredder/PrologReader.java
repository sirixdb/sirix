package io.sirix.service.xml.shredder;

import it.unimi.dsi.fastutil.chars.CharArrays;

import java.io.IOException;
import java.io.Reader;
import java.util.Objects;

/**
 * Keeps the first characters of a document, so that they can be read again (JAPI-320).
 *
 * <p>
 * A {@code BufferedReader} does not serve for that: it allocates the whole limit of a mark at once,
 * and how far the characters before a root element go is not known. This reader grows with what it
 * has read. Behind the characters it keeps it hands every read to its source.
 * </p>
 */
final class PrologReader extends Reader {

  private static final int INITIAL_SIZE = 512;

  private final Reader source;

  private char[] kept = new char[INITIAL_SIZE];

  private int length;

  private int position;

  private int marked;

  private boolean keeping;

  PrologReader(final Reader source) {
    this.source = source;
  }

  @Override
  public boolean markSupported() {
    return true;
  }

  /**
   * Keeps what is read from here on, or no longer keeps anything.
   *
   * @param limit zero to keep nothing more; every other limit is as good as the largest
   */
  @Override
  public void mark(final int limit) {
    marked = position;
    keeping = limit > 0;
  }

  @Override
  public void reset() {
    position = marked;
  }

  @Override
  public int read() throws IOException {
    if (position == length && !fill()) {
      return -1;
    }
    return kept[position++];
  }

  @Override
  public int read(final char[] target, final int offset, final int count) throws IOException {
    Objects.checkFromIndexSize(offset, count, target.length);
    if (position == length) {
      if (!keeping) {
        return source.read(target, offset, count);
      }
      if (!fill()) {
        return -1;
      }
    }
    final int copied = Math.min(count, length - position);
    System.arraycopy(kept, position, target, offset, copied);
    position += copied;
    return copied;
  }

  private boolean fill() throws IOException {
    if (!keeping) {
      position = 0;
      length = 0;
    }
    kept = CharArrays.grow(kept, length + 1, length);
    final int count = source.read(kept, length, kept.length - length);
    if (count == -1) {
      return false;
    }
    length += count;
    return true;
  }

  @Override
  public void close() throws IOException {
    source.close();
  }
}
