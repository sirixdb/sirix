/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.node.json;

import java.io.IOException;
import java.io.InputStream;

/**
 * Presents an NDJSON stream (one JSON value per line) as a single top-level JSON ARRAY — the shape
 * the parallel bulk importer parallelizes. JSON forbids raw control characters inside strings, so a
 * literal {@code '\n'} can only separate records. It becomes {@code ','} if another record follows;
 * a newline behind the last record and an empty line are blanks, since the importer refuses a comma
 * without a value (TXN-922). The only insertions are the opening {@code '['} and the closing
 * {@code ']'}.
 *
 * <p>
 * An optional record limit truncates the stream after N records — for bounded imports of a prefix
 * of a large corpus (the array closes cleanly at the cut).
 */
public final class NdjsonAsArrayInputStream extends InputStream {

  private static final int STATE_PREFIX = 0;
  private static final int STATE_BODY = 1;
  private static final int STATE_DONE = 2;
  private static final int NONE = -1;

  private final InputStream in;
  private final long recordLimit;
  /** Records whose first byte was seen. */
  private long records;
  /** Whether the line that is read has a record. */
  private boolean isInRecord;
  /**
   * A newline behind a record whose block had nothing but blanks after it: not yet given to the
   * reader.
   */
  private boolean isNewlineHeld;
  /** The first byte of a record that did not fit behind its comma, or {@link #NONE}. */
  private int heldByte = NONE;
  private int state = STATE_PREFIX;

  public NdjsonAsArrayInputStream(final InputStream in) {
    this(in, Long.MAX_VALUE);
  }

  public NdjsonAsArrayInputStream(final InputStream in, final long recordLimit) {
    if (recordLimit < 1) {
      throw new IllegalArgumentException("recordLimit must be positive: " + recordLimit);
    }
    this.in = in;
    this.recordLimit = recordLimit;
  }

  @Override
  public int read() throws IOException {
    final byte[] one = new byte[1];
    final int n = read(one, 0, 1);
    return n < 0
        ? -1
        : one[0] & 0xFF;
  }

  @Override
  public int read(final byte[] target, final int off, final int len) throws IOException {
    if (len == 0) {
      return 0;
    }
    return switch (state) {
      case STATE_PREFIX -> {
        target[off] = '[';
        state = STATE_BODY;
        yield 1;
      }
      case STATE_BODY -> readBody(target, off, len);
      default -> -1;
    };
  }

  private int readBody(final byte[] target, final int off, final int len) throws IOException {
    if (heldByte != NONE) {
      target[off] = (byte) heldByte;
      heldByte = NONE;
      return 1;
    }
    if (isNewlineHeld) {
      return readNextRecord(target, off, len);
    }
    final int n = in.read(target, off, len);
    if (n < 0) {
      return end(target, off);
    }
    int newline = NONE;
    for (int i = off; i < off + n; i++) {
      final byte b = target[i];
      if (b == '\n') {
        if (isInRecord) {
          if (records >= recordLimit) {
            // Close the array at this record boundary and drop the rest of the block.
            return end(target, i) + i - off;
          }
          newline = i;
          isInRecord = false;
        }
      } else if (!isInRecord && b != ' ' && b != '\t' && b != '\r') {
        isInRecord = true;
        records++;
        if (newline != NONE) {
          target[newline] = ',';
          newline = NONE;
        }
      }
    }
    if (newline == NONE) {
      return n;
    }
    isNewlineHeld = true;
    return newline > off
        ? newline - off
        : readNextRecord(target, off, len);
  }

  /** Skips to the next record, byte by byte as there are few of them, and gives it its comma. */
  private int readNextRecord(final byte[] target, final int off, final int len) throws IOException {
    int next;
    do {
      next = in.read();
      if (next < 0) {
        return end(target, off);
      }
    } while (next == '\n' || next == ' ' || next == '\t' || next == '\r');
    isNewlineHeld = false;
    isInRecord = true;
    records++;
    target[off] = ',';
    if (len == 1) {
      heldByte = next;
      return 1;
    }
    target[off + 1] = (byte) next;
    return 2;
  }

  private int end(final byte[] target, final int at) {
    target[at] = ']';
    state = STATE_DONE;
    return 1;
  }

  @Override
  public void close() throws IOException {
    in.close();
  }
}
