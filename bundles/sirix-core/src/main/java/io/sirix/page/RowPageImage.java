/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.BinaryEncodingVersion;
import io.sirix.access.ResourceConfiguration;
import io.sirix.exception.SirixIOException;
import io.sirix.node.Bytes;
import io.sirix.node.BytesIn;
import io.sirix.node.BytesOut;
import io.sirix.node.Utils;
import io.sirix.page.pax.VarInt;
import io.sirix.page.row.LabelsBesideRows;
import io.sirix.page.row.RowFrames;
import io.sirix.page.row.RowPageDecoder;
import io.sirix.page.row.RowPageEncoder;
import io.sirix.page.row.RowPageOpener;
import io.sirix.page.row.ShapeAppender;
import io.sirix.page.row.ShapeTable;
import io.sirix.page.row.SpilledShapes;
import io.sirix.settings.Constants;
import org.jspecify.annotations.Nullable;

import java.lang.foreign.MemorySegment;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * The image of a row page (FMT-260): what every page has in front, its overflow references and the
 * body as it is stored. The body needs the shape table of the revision to be understood.
 */
final class RowPageImage {

  static final byte FLAG_SALT = 0x01;
  static final byte FLAG_OVERFLOW = 0x02;
  static final byte ALLOWED_FLAGS = FLAG_SALT | FLAG_OVERFLOW | OlderFragmentChecksums.FLAG;

  static final long MAX_PAGE_KEY = (1L << 53) - 1;
  /** So many bytes behind the body may be read and are ignored (FMT-272). */
  static final int SLACK_BYTES = Long.BYTES;

  private static final int ENVELOPE_BYTES = 3;
  private static final byte[] NO_BODY = new byte[SLACK_BYTES];

  private final long pageKey;
  private final int revision;
  private final long salt;
  /** The overflow references by node key. */
  private final Map<Long, PageReference> references;
  /** The checksums of the older fragments, newest first (FMT-249). */
  private final long @Nullable [] olderFragmentChecksums;
  private final byte[] body;

  private RowPageImage(final long pageKey, final int revision, final long salt,
      final Map<Long, PageReference> references, final long @Nullable [] olderFragmentChecksums, final byte[] body) {
    this.pageKey = pageKey;
    this.revision = revision;
    this.salt = salt;
    this.references = references;
    this.olderFragmentChecksums = olderFragmentChecksums;
    this.body = body;
  }

  long pageKey() {
    return pageKey;
  }

  int revision() {
    return revision;
  }

  /** The salt of the page, 0 for a page without one. */
  long salt() {
    return salt;
  }

  Map<Long, PageReference> references() {
    return references;
  }

  long @Nullable [] olderFragmentChecksums() {
    return olderFragmentChecksums;
  }

  /** The body, with {@link #SLACK_BYTES} behind it. */
  byte[] body() {
    return body;
  }

  int bodyBytes() {
    return body.length - SLACK_BYTES;
  }

  /** The bytes of an image. */
  static long bytes(final long pageKey, final int revision, final long salt,
      final Map<Long, PageReference> references, final long @Nullable [] olderFragmentChecksums, final int bodyBytes) {
    return bytes(pageKey, revision, salt, references.size(), OverflowReferences.bytesPerReference(references.values()),
        olderFragmentChecksums, bodyBytes);
  }

  /** The bytes of an image that names so many overflow pages, with so many bytes for the frame number and the checksum of each. */
  static long bytes(final long pageKey, final int revision, final long salt, final int count, final int bytesPerReference,
      final long @Nullable [] olderFragmentChecksums, final int bodyBytes) {
    return ENVELOPE_BYTES + OlderFragmentChecksums.bytes(olderFragmentChecksums) + VarInt.sizeOfUnsigned(pageKey) + VarInt.sizeOfUnsigned(revision) + (salt == 0
        ? 0
        : Long.BYTES)
        + (count == 0
            ? 0
            : VarInt.sizeOfUnsigned(count) + 2L
                + count * (long) (Short.BYTES + bytesPerReference))
        + bodyBytes;
  }

  /**
   * Write an image.
   *
   * @param salt the salt of the page, 0 for none
   * @param references the overflow references by node key, each of a slot of this page
   * @param olderFragmentChecksums the checksums of the older fragments, {@code null} if there are none
   * @param encoder has the body, with the numbers of its shapes
   */
  static void write(final BytesOut<?> sink, final long pageKey, final int revision, final long salt,
      final Map<Long, PageReference> references, final long @Nullable [] olderFragmentChecksums,
      final RowPageEncoder encoder) {
    int flags = OlderFragmentChecksums.flag(olderFragmentChecksums);
    if (salt != 0) {
      flags |= FLAG_SALT;
    }
    if (!references.isEmpty()) {
      flags |= FLAG_OVERFLOW;
    }
    sink.writeByte(PageKind.ROW_PAGE.getID());
    PageKind.writeVersionAndFlags(sink, (byte) flags);
    OlderFragmentChecksums.write(sink, olderFragmentChecksums);
    Utils.putVarLong(sink, pageKey);
    Utils.putVarLong(sink, revision);
    if (salt != 0) {
      sink.writeLong(salt);
    }
    if (!references.isEmpty()) {
      writeReferences(sink, pageKey, references);
    }
    sink.write(encoder.body(), 0, encoder.bodyBytes());
  }

  private static void writeReferences(final BytesOut<?> sink, final long pageKey,
      final Map<Long, PageReference> references) {
    Utils.putVarLong(sink, references.size());
    final long firstKey = pageKey << Constants.NDP_NODE_COUNT_EXPONENT;
    final long[] slots = OverflowReferences.slots(pageKey, references);
    final PageReference[] inOrder = new PageReference[references.size()];
    int next = 0;
    long frameBits = 0;
    boolean hasHash = false;
    for (int word = 0; word < slots.length; word++) {
      for (long rest = slots[word]; rest != 0; rest &= rest - 1) {
        final PageReference reference = references.get(firstKey + (word << 6 | Long.numberOfTrailingZeros(rest)));
        inOrder[next++] = reference;
        frameBits |= OverflowReferences.frameNumber(reference.getKey());
        hasHash |= reference.hasHash();
      }
    }
    final int form = OverflowReferences.form(hasHash);
    final int width = OverflowReferences.keyWidth(frameBits);
    sink.writeByte((byte) form);
    sink.writeByte((byte) width);
    for (int word = 0; word < slots.length; word++) {
      for (long rest = slots[word]; rest != 0; rest &= rest - 1) {
        sink.writeShort((short) (word << 6 | Long.numberOfTrailingZeros(rest)));
      }
    }
    for (final PageReference reference : inOrder) {
      OverflowReferences.writeKey(sink, width, reference.getKey());
    }
    for (final PageReference reference : inOrder) {
      OverflowReferences.writeHash(sink, form, reference);
    }
  }

  /**
   * Read an image from behind its page kind.
   *
   * @param source ends where the image ends
   * @throws SirixIOException if a field in front of the body is damaged. The body is checked by
   *         {@link #decode}
   */
  static RowPageImage read(final BytesIn<?> source) {
    final RowPageImage front = readFront(source);
    final int bodyBytes = bodyBytes(source, front.pageKey);
    final byte[] body = new byte[bodyBytes + SLACK_BYTES];
    source.read(body, 0, bodyBytes);
    return new RowPageImage(front.pageKey, front.revision, front.salt, front.references, front.olderFragmentChecksums, body);
  }

  /**
   * Read a page from behind its page kind, with its body in page memory. Nobody can use it before
   * {@link KeyValueLeafPage#openRows}.
   *
   * @throws SirixIOException if a field in front of the body is damaged
   */
  // Sonar S1181: an Error must not leak what is released here, which no collector frees. The failure
  // is rethrown.
  @SuppressWarnings("java:S1181")
  static KeyValueLeafPage readPage(final ResourceConfiguration config, final BytesIn<?> source) {
    final RowPageImage front = readFront(source);
    final int bodyBytes = bodyBytes(source, front.pageKey);
    final MemorySegment frame = RowFrames.allocate(RowPageOpener.frameBytes(bodyBytes));
    try {
      source.read(frame, 0, bodyBytes);
      final KeyValueLeafPage page = KeyValueLeafPage.ofRows(front.pageKey, front.revision, config,
          front.references.isEmpty()
              ? new ConcurrentHashMap<>()
              : front.references,
          new RowLeaf(frame, bodyBytes));
      page.setOlderFragmentChecksums(front.olderFragmentChecksums);
      return page;
    } catch (final RuntimeException | Error failure) {
      RowFrames.release(frame);
      throw failure;
    }
  }

  private static int bodyBytes(final BytesIn<?> source, final long pageKey) {
    final long bytes = source.remaining();
    if (bytes > RowPageOpener.MAX_BODY_BYTES) {
      throw damage(pageKey, "its body has " + bytes + " bytes, the limit is " + RowPageOpener.MAX_BODY_BYTES);
    }
    return (int) bytes;
  }

  /**
   * Put the numbers of the shape table into the image of a page that a transaction spilled.
   *
   * @param image the whole image, from its page kind on
   * @return {@code false} if the table does not have all shapes; the image is unchanged then
   */
  static boolean renumber(final MemorySegment image, final SpilledShapes shapes, final ShapeAppender table) {
    final BytesIn<?> source = Bytes.wrapForRead(image);
    if (source.readByte() != PageKind.ROW_PAGE.getID()) {
      throw new IllegalArgumentException("Not the image of a row page");
    }
    readFront(source);
    return shapes.renumber(image, source.position(), table);
  }

  private static RowPageImage readFront(final BytesIn<?> source) {
    requireRemaining(source, -1, ENVELOPE_BYTES - 1);
    BinaryEncodingVersion.fromByte(source.readByte());
    byte flags = source.readByte();
    if ((flags & ~ALLOWED_FLAGS) != 0) {
      flags = readExtensionsOrRefuse(source, flags);
    }
    requireRemaining(source, -1, 1); // the number of checksums, or the first byte of the page key
    final long[] olderFragmentChecksums = OlderFragmentChecksums.read(source, flags);
    final long pageKey = readVarint(source, -1, "page key", MAX_PAGE_KEY);
    final int revision = (int) readVarint(source, pageKey, "revision", Integer.MAX_VALUE);
    long salt = 0;
    if ((flags & FLAG_SALT) != 0) {
      requireRemaining(source, pageKey, Long.BYTES);
      salt = source.readLong();
      if (salt == 0) {
        throw damage(pageKey, "its flags announce a salt, it has none");
      }
    }
    final Map<Long, PageReference> references = (flags & FLAG_OVERFLOW) == 0
        ? Map.of()
        : readReferences(source, pageKey);
    return new RowPageImage(pageKey, revision, salt, references, olderFragmentChecksums, NO_BODY);
  }

  /** The flags without the one of an extension block. A compressed body is refused in front of that block. */
  private static byte readExtensionsOrRefuse(final BytesIn<?> source, final byte flags) {
    if ((flags & FormatReservations.RESERVED_ROW_PAGE_FLAG_COMPRESSED_BODY) != 0) {
      throw new IllegalStateException(FormatReservations.refusedCompressedRowPageMessage());
    }
    return PageExtensions.readOrRefuse(source, flags, ALLOWED_FLAGS);
  }

  private static Map<Long, PageReference> readReferences(final BytesIn<?> source, final long pageKey) {
    final int count = (int) readVarint(source, pageKey, "number of overflow pages", PageLayout.SLOT_COUNT);
    if (count == 0) {
      throw damage(pageKey, "its flags announce overflow pages, it has none");
    }
    requireRemaining(source, pageKey, 2);
    final int form = source.readByte() & 0xFF;
    if (form != SerializationType.HASH_FORM_NONE && form != SerializationType.HASH_FORM_CRC32C) {
      throw damage(pageKey, "the hash form of its overflow pages is "
          + FormatReservations.refusedHashFormMessage(form, form + ", supported forms are 0 and 4 (CRC32C)"));
    }
    final int width = source.readByte() & 0xFF;
    if (width < 1 || width > Long.BYTES) {
      throw damage(pageKey, "the frame numbers of its overflow pages have a width of " + width);
    }
    requireRemaining(source, pageKey, count * (Short.BYTES + width + OverflowReferences.hashBytes(form)));
    final int[] slots = new int[count];
    int previous = -1;
    for (int i = 0; i < count; i++) {
      final int slot = source.readShort() & 0xFFFF;
      if (slot <= previous || slot >= PageLayout.SLOT_COUNT) {
        throw damage(pageKey, "its overflow pages are not in the order of their slots");
      }
      slots[i] = slot;
      previous = slot;
    }
    final PageReference[] inOrder = new PageReference[count];
    long frameBits = 0;
    for (int i = 0; i < count; i++) {
      final long frame = source.readUnsignedLong(width);
      if (!OverflowReferences.isFrameNumber(frame)) {
        throw damage(pageKey, "an overflow page has the frame number " + Long.toUnsignedString(frame));
      }
      frameBits |= frame;
      inOrder[i] = new PageReference().setKey(OverflowReferences.offset(frame));
    }
    if (width != OverflowReferences.keyWidth(frameBits)) {
      throw damage(pageKey, "the frame numbers of its overflow pages have a width of " + width + " and need less");
    }
    final Map<Long, PageReference> references = new ConcurrentHashMap<>(count);
    for (int i = 0; i < count; i++) {
      OverflowReferences.readHash(source, form, inOrder[i]);
      references.put((pageKey << Constants.NDP_NODE_COUNT_EXPONENT) + slots[i], inOrder[i]);
    }
    return references;
  }

  /**
   * Decode every record and check the page (FMT-268).
   *
   * @param table a shape table that has the shapes of the page
   * @return the decoder of this thread with the records
   * @throws SirixIOException if the page is damaged
   */
  RowPageDecoder decode(final ShapeTable table) {
    final RowPageDecoder decoder = RowPageDecoder.current();
    decoder.decode(body, bodyBytes(), pageKey, table);
    final long[] slots = OverflowReferences.slots(pageKey, references);
    final LabelsBesideRows labels = decoder.labelsBeside();
    for (int recordIndex = 0; recordIndex < decoder.records(); recordIndex++) {
      final int slot = decoder.slot(recordIndex);
      if (OverflowReferences.has(slots, slot) != decoder.hasOverflowValue(recordIndex)) {
        throw disagree(pageKey, slot);
      }
      if (labels != null && labels.find(slot) >= 0) {
        throw disagree(pageKey, slot);
      }
    }
    for (int index = 0; labels != null && index < labels.count(); index++) {
      if (!OverflowReferences.has(slots, labels.slot(index))) {
        throw disagree(pageKey, labels.slot(index));
      }
    }
    return decoder;
  }

  private static long readVarint(final BytesIn<?> source, final long pageKey, final String field, final long limit) {
    long value = 0;
    int shift = 0;
    long next;
    do {
      requireRemaining(source, pageKey, 1);
      next = source.readByte();
      value |= (next & 0x7F) << shift;
      shift += 7;
    } while (next < 0 && shift < Long.SIZE - 1);
    if (next < 0 || next == 0 && shift > 7) {
      throw damage(pageKey, "its " + field + " is not a varint of minimal length");
    }
    if (value > limit) {
      throw damage(pageKey, "its " + field + " is " + value + ", the limit is " + limit);
    }
    return value;
  }

  private static void requireRemaining(final BytesIn<?> source, final long pageKey, final int bytes) {
    if (source.remaining() < bytes) {
      throw damage(pageKey, "it needs " + bytes + " more bytes, " + source.remaining() + " remain");
    }
  }

  static SirixIOException disagree(final long pageKey, final int slot) {
    return damage(pageKey, "slot " + slot + " and its overflow pages do not agree");
  }

  static SirixIOException damage(final long pageKey, final String what) {
    return new SirixIOException("Damaged row page " + (pageKey < 0
        ? "without a page key"
        : pageKey) + ": " + what);
  }
}
