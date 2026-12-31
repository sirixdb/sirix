/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.exception.SirixIOException;
import io.sirix.io.Writer;
import io.sirix.node.BytesIn;
import io.sirix.node.BytesOut;
import io.sirix.settings.Constants;

/**
 * The frame numbers and checksums of the overflow pages a record page or a node-history page names
 * (FMT-249): one key width and one hash form shared by all references.
 */
final class OverflowReferences {

  private static final int ALIGNMENT_SHIFT = Integer.numberOfTrailingZeros(Writer.PAGE_FRAGMENT_BYTE_ALIGN);

  private static final long MAX_FRAME_NUMBER = Long.MAX_VALUE >>> ALIGNMENT_SHIFT;

  private OverflowReferences() {}

  /** The frame number of an aligned offset. An unresolved scratch reference is encoded as zero. */
  static long frameNumber(final long key) {
    if (key == Constants.NULL_ID_LONG) {
      return 0;
    }
    if (key <= 0 || (key & (Writer.PAGE_FRAGMENT_BYTE_ALIGN - 1)) != 0) {
      throw new IllegalStateException("Unaligned or invalid overflow page key " + key);
    }
    return key >>> ALIGNMENT_SHIFT;
  }

  /** Smallest whole-byte width holding the largest frame number of a leaf. */
  static int keyWidth(final long largestFrameNumber) {
    return Math.max(1, (Long.SIZE - Long.numberOfLeadingZeros(largestFrameNumber) + 7) >>> 3);
  }

  /** Read the shared width and refuse undefined encodings before interpreting the keys. */
  static int readKeyWidth(final BytesIn<?> in, final String pageKind, final long pageKey) {
    if (in.remaining() < 1) {
      throw new SirixIOException(pageKind + " " + pageKey + " lacks an overflow page key width");
    }
    final int width = in.readByte() & 0xFF;
    if (width < 1 || width > Long.BYTES) {
      throw new SirixIOException(pageKind + " " + pageKey + " has overflow page key width " + width);
    }
    return width;
  }

  /** Check the reference section as a whole before decoding its fields. */
  static void requireKeyBytes(final BytesIn<?> in, final int count, final int bytesPerReference, final String pageKind,
      final long pageKey) {
    if (in.remaining() < (long) count * bytesPerReference) {
      throw new SirixIOException(pageKind + " " + pageKey + " has truncated overflow page references");
    }
  }

  /** Write one already validated frame number, least significant byte first. */
  static void writeKey(final BytesOut<?> out, final int width, final long key) {
    final long frame = key == Constants.NULL_ID_LONG
        ? 0
        : key >>> ALIGNMENT_SHIFT;
    switch (width) {
      case 1 -> out.writeByte((byte) frame);
      case 2 -> out.writeShort((short) frame);
      case 3 -> {
        out.writeShort((short) frame);
        out.writeByte((byte) (frame >>> 16));
      }
      case 4 -> out.writeInt((int) frame);
      case 5 -> {
        out.writeInt((int) frame);
        out.writeByte((byte) (frame >>> 32));
      }
      case 6 -> {
        out.writeInt((int) frame);
        out.writeShort((short) (frame >>> 32));
      }
      case 7 -> {
        out.writeInt((int) frame);
        out.writeShort((short) (frame >>> 32));
        out.writeByte((byte) (frame >>> 48));
      }
      case 8 -> out.writeLong(frame);
      default -> throw new IllegalArgumentException("Invalid overflow key width " + width);
    }
  }

  /** Decode the frame number without overflowing the signed offset. */
  static long readKey(final BytesIn<?> in, final int width, final String pageKind, final long pageKey) {
    final long frame = in.readUnsignedLong(width);
    if (frame <= 0 || frame > MAX_FRAME_NUMBER) {
      throw new SirixIOException(pageKind + " " + pageKey + " has invalid overflow page frame number " + frame);
    }
    return frame << ALIGNMENT_SHIFT;
  }

  /** The width must describe exactly the keys present in this image. */
  static void checkKeyWidth(final int width, final long keyBits, final String pageKind, final long pageKey) {
    if (width != keyWidth(keyBits >>> ALIGNMENT_SHIFT)) {
      throw new SirixIOException(pageKind + " " + pageKey + " has nonminimal overflow page key width " + width);
    }
  }

  /**
   * Write the checksum of one reference of a page with {@code form}, most significant byte first.
   *
   * @throws IllegalStateException if only this stored page has no checksum
   */
  static void writeHash(final BytesOut<?> out, final int form, final PageReference reference) {
    if (form == SerializationType.HASH_FORM_NONE) {
      return;
    }
    // A page serialized ahead of its commit may name an overflow page that is not written yet. That
    // image is never stored: the commit serializes the page again.
    if (!reference.hasHash() && reference.getKey() != Constants.NULL_ID_LONG) {
      throw new IllegalStateException("The overflow page at " + reference.getKey() + " has no checksum, others have");
    }
    if (reference.hasHash() && !reference.usesOverflowChecksum()) {
      throw new IllegalStateException("The record overflow reference carries a non-CRC32C checksum");
    }
    out.writeInt(Integer.reverseBytes((int) reference.getHashAsLong()));
  }

  /** Read the hash form; an unknown one is refused, the form of a reference block (3) included. */
  static int readForm(final BytesIn<?> in) {
    final int form = in.readByte() & 0xFF;
    if (form != SerializationType.HASH_FORM_NONE && form != SerializationType.HASH_FORM_CRC32C) {
      throw new IllegalStateException(FormatReservations.refusedHashFormMessage(form,
          "Unknown overflow reference hash form " + form + " — supported forms are 0 (none) and 4 (CRC32C)"));
    }
    return form;
  }

  /** Bytes one reference takes behind its key. */
  static int hashBytes(final int form) {
    return form == SerializationType.HASH_FORM_NONE
        ? 0
        : Integer.BYTES;
  }

  /** Read the checksum of one reference into {@code reference}. */
  static void readHash(final BytesIn<?> in, final int form, final PageReference reference) {
    if (form != SerializationType.HASH_FORM_NONE) {
      reference.setOverflowHash(Integer.toUnsignedLong(Integer.reverseBytes(in.readInt())));
    }
  }
}
