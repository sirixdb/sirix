package io.sirix.index.changelog;

import org.jspecify.annotations.Nullable;

import java.lang.foreign.MemorySegment;

/** The flags of the exceptional records of one range of record keys (FMT-228). */
final class ChangeLogFlagBlock {
  static final int SHIFT = 10;
  static final int RECORDS = 1 << SHIFT;
  static final long ABSENT = -1;

  /** Slots of a stored block by part number; null or empty where there is none. */
  @FunctionalInterface
  interface Parts {
    byte @Nullable [] part(int number);
  }

  ChangeLogFlagBlock(final int columns) {
    throw new UnsupportedOperationException("FMT-228");
  }

  static int rowBytes(final int columns) {
    throw new UnsupportedOperationException("FMT-228");
  }

  static int rowParts(final int columns) {
    throw new UnsupportedOperationException("FMT-228");
  }

  static long locate(final MemorySegment index, final int columns, final int offset) {
    throw new UnsupportedOperationException("FMT-228");
  }

  static int firstPart(final long location, final int columns) {
    throw new UnsupportedOperationException("FMT-228");
  }

  static byte[] decodeRow(final byte[] packed, final int from, final int columns) {
    throw new UnsupportedOperationException("FMT-228");
  }

  void clear() {
    throw new UnsupportedOperationException("FMT-228");
  }

  void loadIndex(final MemorySegment index) {
    throw new UnsupportedOperationException("FMT-228");
  }

  void loadRows(final Parts parts) {
    throw new UnsupportedOperationException("FMT-228");
  }

  int records() {
    throw new UnsupportedOperationException("FMT-228");
  }

  byte @Nullable [] row(final int offset) {
    throw new UnsupportedOperationException("FMT-228");
  }

  void set(final int offset, final byte @Nullable [] row) {
    throw new UnsupportedOperationException("FMT-228");
  }

  int parts() {
    throw new UnsupportedOperationException("FMT-228");
  }

  byte[] part(final int number) {
    throw new UnsupportedOperationException("FMT-228");
  }
}
