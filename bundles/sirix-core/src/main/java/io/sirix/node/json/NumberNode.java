/*
 * Copyright (c) 2023, Sirix Contributors
 *
 * All rights reserved.
 *
 * Redistribution and use in source and binary forms, with or without
 * modification, are permitted provided that the following conditions are met:
 *     * Redistributions of source code must retain the above copyright
 *       notice, this list of conditions and the following disclaimer.
 *     * Redistributions in binary form must reproduce the above copyright
 *       notice, this list of conditions and the following disclaimer in the
 *       documentation and/or other materials provided with the distribution.
 *     * Neither the name of the <organization> nor the
 *       names of its contributors may be used to endorse or promote products
 *       derived from this software without specific prior written permission.
 *
 * THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS" AND
 * ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED
 * WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE ARE
 * DISCLAIMED. IN NO EVENT SHALL <COPYRIGHT HOLDER> BE LIABLE FOR ANY
 * DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES
 * (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES;
 * LOSS OF USE, DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND
 * ON ANY THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY, OR TORT
 * (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE OF THIS
 * SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
 */

package io.sirix.node.json;

import io.sirix.node.AbstractFlyweightNode;
import io.sirix.node.LE;
import io.sirix.page.row.RowPage;
import io.sirix.page.row.RowRecord;
import io.sirix.utils.ToStringHelper;
import java.util.Objects;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.objectvalue.PrimitiveNumberValue;
import io.sirix.api.visitor.JsonNodeVisitor;
import io.sirix.api.visitor.VisitResult;
import io.sirix.node.Bytes;
import io.sirix.node.ByteArrayBytesIn;
import io.sirix.node.BytesIn;
import io.sirix.node.BytesOut;
import io.sirix.node.DeltaVarIntCodec;
import io.sirix.node.MemorySegmentBytesIn;
import io.sirix.node.NodeKind;
import io.sirix.node.NumberTypeTag;
import io.sirix.node.SirixDeweyID;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import io.sirix.node.immutable.json.ImmutableNumberNode;
import io.sirix.node.interfaces.FlyweightNode;
import io.sirix.node.interfaces.Node;
import io.sirix.node.interfaces.NumericValueNode;
import io.sirix.node.interfaces.StructNode;
import io.sirix.node.interfaces.immutable.ImmutableJsonNode;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.NodeFieldLayout;
import io.sirix.settings.Fixed;
import net.openhft.hashing.LongHashFunction;
import org.jspecify.annotations.Nullable;

import java.math.BigDecimal;
import java.math.BigInteger;

/**
 * JSON Number node.
 *
 * <p>
 * Uses primitive fields for efficient storage with delta+varint encoding.
 * </p>
 * 
 * @author Johannes Lichtenberger
 */
public final class NumberNode extends AbstractFlyweightNode
    implements StructNode, ImmutableJsonNode, NumericValueNode, FlyweightNode {

  // Node identity (mutable for singleton reuse)
  private long nodeKey;

  // Mutable structural fields
  private long parentKey;
  private long rightSiblingKey;
  private long leftSiblingKey;

  // Mutable revision tracking
  private int previousRevision;
  private int lastModifiedRevision;


  // Number value
  private Number value;

  // Hash function for computing node hashes (mutable for singleton reuse)
  private LongHashFunction hashFunction;

  // DeweyID support (lazily parsed)
  private SirixDeweyID sirixDeweyID;
  private byte[] deweyIDBytes;

  // Lazy parsing state (for singleton reuse optimization)
  // Two-stage lazy parsing: metadata (cheap) vs value (expensive Number allocation)
  private Object lazySource; // Source for lazy parsing (MemorySegment or byte[])
  private long lazyOffset; // Offset where lazy metadata fields start
  private boolean metadataParsed; // Whether prevRev and lastModRev are parsed
  private boolean valueParsed; // Whether Number value is parsed
  private long valueOffset; // Offset where value starts (after metadata)

  // ==================== FLYWEIGHT BINDING (LeanStore page-direct access) ====================
  private MemorySegment page;
  private long recordBase;
  private long dataRegionStart;
  private int slotIndex;

  /** True if this node is a factory-managed write singleton (must not be stored in records[]). */
  private boolean writeSingleton;

  /** Owning page for resize-in-place on varint width changes. */
  private KeyValueLeafPage ownerPage;

  private static final int FIELD_COUNT = NodeFieldLayout.NUMBER_VALUE_FIELD_COUNT;

  private static final byte BOXED_PAYLOAD = 0;
  private static final byte INT_PAYLOAD = 1;
  private static final byte LONG_PAYLOAD = 2;

  /** Kind, offset table, and worst-case structural metadata, excluding the numeric payload. */
  private static final int SERIALIZED_METADATA_UPPER_BOUND = 47;

  /**
   * Constructor for flyweight binding. All fields except nodeKey and hashFunction will be read from
   * page memory after bind().
   *
   * @param nodeKey the node key
   * @param hashFunction the hash function from resource config
   */
  public NumberNode(long nodeKey, LongHashFunction hashFunction) {
    this.nodeKey = nodeKey;
    this.hashFunction = hashFunction;
  }

  /**
   * Primary constructor with all primitive fields. All fields are already parsed - no lazy loading
   * needed.
   */
  public NumberNode(long nodeKey, long parentKey, int previousRevision, int lastModifiedRevision, long rightSiblingKey,
      long leftSiblingKey, long hash, Number value, LongHashFunction hashFunction, byte[] deweyID) {
    this.nodeKey = nodeKey;
    this.parentKey = parentKey;
    this.previousRevision = previousRevision;
    this.lastModifiedRevision = lastModifiedRevision;
    this.rightSiblingKey = rightSiblingKey;
    this.leftSiblingKey = leftSiblingKey;
    // The hash argument is ignored; leaf hashes are derived from the current fields.
    this.value = value;
    this.hashFunction = hashFunction;
    this.deweyIDBytes = deweyID;
    // Constructed with all values - mark as fully parsed
    this.metadataParsed = true;
    this.valueParsed = true;
  }

  /**
   * Constructor with SirixDeweyID instead of byte array. All fields are already parsed - no lazy
   * loading needed.
   */
  public NumberNode(long nodeKey, long parentKey, int previousRevision, int lastModifiedRevision, long rightSiblingKey,
      long leftSiblingKey, long hash, Number value, LongHashFunction hashFunction, SirixDeweyID deweyID) {
    this.nodeKey = nodeKey;
    this.parentKey = parentKey;
    this.previousRevision = previousRevision;
    this.lastModifiedRevision = lastModifiedRevision;
    this.rightSiblingKey = rightSiblingKey;
    this.leftSiblingKey = leftSiblingKey;
    // The hash argument is ignored; leaf hashes are derived from the current fields.
    this.value = value;
    this.hashFunction = hashFunction;
    this.sirixDeweyID = deweyID;
    // Constructed with all values - mark as fully parsed
    this.metadataParsed = true;
    this.valueParsed = true;
  }

  // ==================== FLYWEIGHT BIND/UNBIND ====================

  public void bind(final MemorySegment page, final long recordBase, final long nodeKey, final int slotIndex) {
    this.page = page;
    this.recordBase = recordBase;
    this.nodeKey = nodeKey;
    this.slotIndex = slotIndex;
    this.dataRegionStart = recordBase + 1 + FIELD_COUNT;
    this.metadataParsed = true;
    this.valueParsed = false;
    this.lazySource = null;
  }

  public void unbind() {
    if (page == null) {
      leaveRow();
      return;
    }
    final long nk = this.nodeKey;
    this.parentKey = readDeltaField(NodeFieldLayout.NUMVAL_PARENT_KEY, nk);
    this.rightSiblingKey = readDeltaField(NodeFieldLayout.NUMVAL_RIGHT_SIB_KEY, nk);
    this.leftSiblingKey = readDeltaField(NodeFieldLayout.NUMVAL_LEFT_SIB_KEY, nk);
    this.previousRevision = readSignedField(NodeFieldLayout.NUMVAL_PREV_REVISION);
    this.lastModifiedRevision = readSignedField(NodeFieldLayout.NUMVAL_LAST_MOD_REVISION);
    if (!valueParsed) {
      readPayloadFromPage();
    }
    this.page = null;
    this.ownerPage = null;
  }

  @Override
  public void clearBinding() {
    this.page = null;
    this.ownerPage = null;
    if (lazySource instanceof RowPage) {
      lazySource = null;
    }
  }

  @Override
  public void bindRow(final RowRecord rowRecord) {
    readRowLinks(rowRecord);
    metadataParsed = false;
    valueParsed = false;
    lazySource = rowRecord;
  }

  @Override
  public void copyRow(final RowRecord rowRecord) {
    readRowLinks(rowRecord);
    readRowFields(rowRecord);
    readRowValue(rowRecord);
    lazySource = null;
  }

  @Override
  public void referToRow(final RowRecord rowRecord) {
    page = null;
    ownerPage = null;
    nodeKey = rowRecord.nodeKey();
    metadataParsed = true;
    valueParsed = false;
    lazySource = rowRecord.page();
    lazyOffset = rowRecord.run();
  }

  /** Read all that a copy of a record of a row page has left there. It does not refer to the page after that. */
  private void leaveRow() {
    if (lazySource instanceof RowPage rows) {
      readRestOfRow(rows);
    }
  }

  private void readRestOfRow(final RowPage rows) {
    if (deweyIDBytes == RowPage.LABEL_OF_COPY) {
      deweyIDBytes = rows.labelOfCopy(lazyOffset, nodeKey);
    }
    final long run = lazyOffset;
    final long key = nodeKey;
    try {
      final int entry = rows.entryAt(run, key);
      final long names = rows.namesAt(entry);
      parentKey = rows.parentKey(names, run, key);
      rightSiblingKey = rows.rightSiblingKey(names, run, key);
      final long links = rows.linksAt(entry);
      leftSiblingKey = rows.leftSiblingKey(links, run, key);
      final long head = rows.headAt(entry);
      final long lanes = rows.lanesAt(run);
      final long revisions = rows.revisions(run, lanes);
      previousRevision = (int) revisions;
      lastModifiedRevision = (int) (revisions >>> Integer.SIZE);
      final Number own = valueParsed
          ? value
          : rows.numberValue(rows.referenceAt(head, lanes, run));
      rows.requireOpenAfterCopy();
      value = own;
      valueParsed = true;
    } catch (final RuntimeException thrown) {
      throw rows.failureOfCopy(thrown);
    }
    lazySource = null;
  }

  /** What a view of a row page and a copy both have at once. */
  private void readRowLinks(final RowRecord rowRecord) {
    page = null;
    ownerPage = null;
    nodeKey = rowRecord.nodeKey();
    parentKey = rowRecord.parentKey();
    rightSiblingKey = rowRecord.rightSiblingKey();
    leftSiblingKey = rowRecord.leftSiblingKey();
  }

  /** Everything but the value of a record of a row page that is read later. */
  private void readRowFields(final RowRecord row) {
    final long revisions = row.revisions();
    previousRevision = (int) revisions;
    lastModifiedRevision = (int) (revisions >>> Integer.SIZE);
    metadataParsed = true;
  }

  /** The value of a record of a row page. */
  private void readRowValue(final RowRecord row) {
    value = row.numberValue();
    valueParsed = true;
  }

  public boolean isBound() {
    return page != null || lazySource instanceof RowPage;
  }

  @Override
  public boolean isBoundTo(final MemorySegment page) {
    return this.page == page;
  }

  @Override
  public void moveToFrame(final MemorySegment frame) {
    assert page != null : "not bound";
    this.page = frame;
  }

  @Override
  public int getSlotIndex() {
    return slotIndex;
  }

  @Override
  public int estimateSerializedSize() {
    if (!valueParsed) {
      parseValueField();
    }
    return estimateSerializedSize(value);
  }

  /** Conservative allocation-free bound for a newly written boxed numeric record. */
  public static int estimateSerializedSize(final Number value) {
    final long estimatedSize = (long) SERIALIZED_METADATA_UPPER_BOUND + estimateNumberPayloadBytes(value);
    return estimatedSize >= Integer.MAX_VALUE
        ? Integer.MAX_VALUE
        : (int) estimatedSize;
  }

  /** Allocation-free bound for a newly written primitive {@code int} record. */
  public static int estimateSerializedIntSize(final int value) {
    return SERIALIZED_METADATA_UPPER_BOUND + 1 + DeltaVarIntCodec.computeSignedEncodedWidth(value);
  }

  /** Allocation-free bound for a newly written primitive {@code long} record. */
  public static int estimateSerializedLongSize(final long value) {
    return SERIALIZED_METADATA_UPPER_BOUND + 1 + DeltaVarIntCodec.computeSignedLongEncodedWidth(value);
  }

  private static int estimateNumberPayloadBytes(final Number number) {
    if (number instanceof Integer integer) {
      return 1 + DeltaVarIntCodec.computeSignedEncodedWidth(integer);
    }
    if (number instanceof Long longValue) {
      return 1 + DeltaVarIntCodec.computeSignedLongEncodedWidth(longValue);
    }
    if (number instanceof Float) {
      return 1 + Float.BYTES;
    }
    if (number instanceof Double) {
      return 1 + Double.BYTES;
    }
    // Big* bodies carry an unsigned varint length; its zigzag width below is never smaller, so the
    // estimate stays an upper bound.
    if (number instanceof BigDecimal bigDecimal) {
      final int bytes = bigDecimal.unscaledValue().bitLength() / Byte.SIZE + 1;
      final long payloadBytes = 1L + DeltaVarIntCodec.computeSignedEncodedWidth(bigDecimal.scale())
          + DeltaVarIntCodec.computeSignedEncodedWidth(bytes) + bytes;
      return payloadBytes >= Integer.MAX_VALUE
          ? Integer.MAX_VALUE
          : (int) payloadBytes;
    }
    if (number instanceof BigInteger bigInteger) {
      final int bytes = bigInteger.bitLength() / Byte.SIZE + 1;
      final long payloadBytes = 1L + DeltaVarIntCodec.computeSignedEncodedWidth(bytes) + bytes;
      return payloadBytes >= Integer.MAX_VALUE
          ? Integer.MAX_VALUE
          : (int) payloadBytes;
    }
    throw new IllegalStateException("Unsupported number type: " + (number == null
        ? "null"
        : number.getClass().getName()));
  }

  // ==================== FLYWEIGHT FIELD READ HELPERS ====================

  private long readDeltaField(final int fieldIndex, final long baseKey) {
    final int fieldOff = page.get(ValueLayout.JAVA_BYTE, recordBase + 1 + fieldIndex) & 0xFF;
    return DeltaVarIntCodec.decodeDeltaFromSegment(page, dataRegionStart + fieldOff, baseKey);
  }

  private int readSignedField(final int fieldIndex) {
    final int fieldOff = page.get(ValueLayout.JAVA_BYTE, recordBase + 1 + fieldIndex) & 0xFF;
    return DeltaVarIntCodec.decodeSignedFromSegment(page, dataRegionStart + fieldOff);
  }

  private long readLongField(final int fieldIndex) {
    final int fieldOff = page.get(ValueLayout.JAVA_BYTE, recordBase + 1 + fieldIndex) & 0xFF;
    return DeltaVarIntCodec.readLongFromSegment(page, (int) (dataRegionStart + fieldOff));
  }

  @Override
  public KeyValueLeafPage getOwnerPage() {
    return ownerPage;
  }

  @Override
  public void setOwnerPage(final KeyValueLeafPage ownerPage) {
    this.ownerPage = ownerPage;
  }

  /**
   * Read the Number payload from page memory when bound. Uses the flyweight format written by
   * {@link #serializeNumberToSegment}.
   */
  private void readPayloadFromPage() {
    final int payloadFieldOff = page.get(ValueLayout.JAVA_BYTE, recordBase + 1 + NodeFieldLayout.NUMVAL_PAYLOAD) & 0xFF;
    final long payloadStart = dataRegionStart + payloadFieldOff;
    this.value = deserializeNumberFromSegment(page, payloadStart);
    this.valueParsed = true;
  }

  /**
   * Deserialize a Number value directly from a MemorySegment. Format must match
   * {@link #serializeNumberToSegment} exactly. The tag byte comes from the one table of
   * {@link NumberTypeTag} (FMT-219), shared with the record codec:
   *
   * <pre>
   *   Tag 0 = Double (8 bytes, little-endian raw bits)
   *   Tag 1 = Float (4 bytes, little-endian raw bits)
   *   Tag 2 = Integer (zigzag varint)
   *   Tag 3 = Long (zigzag varint)
   *   Tag 4 = BigInteger (unsigned varint byte-length + big-endian two's complement bytes)
   *   Tag 5 = BigDecimal (a BigInteger body of the unscaled value + zigzag varint scale)
   * </pre>
   *
   * @param segment the MemorySegment containing the serialized number
   * @param offset the byte offset of the number type byte
   * @return the deserialized Number
   * @throws io.sirix.exception.SirixIOException if the tag is not in the FMT-219 table
   */
  static Number deserializeNumberFromSegment(final MemorySegment segment, final long offset) {
    final byte valueType = segment.get(ValueLayout.JAVA_BYTE, offset);
    long pos = offset + 1;

    return switch (valueType) {
      case NumberTypeTag.DOUBLE -> // Double (8 bytes raw bits, little-endian)
        Double.longBitsToDouble(segment.get(LE.LONG, pos));
      case NumberTypeTag.FLOAT -> // Float (4 bytes raw bits, little-endian)
        Float.intBitsToFloat(segment.get(LE.INT, pos));
      case NumberTypeTag.INTEGER -> // Integer (zigzag varint)
        DeltaVarIntCodec.decodeSignedFromSegment(segment, pos);
      case NumberTypeTag.LONG -> // Long (zigzag varlong)
        DeltaVarIntCodec.decodeSignedLongFromSegment(segment, pos);
      case NumberTypeTag.BIG_INTEGER -> { // BigInteger (unsigned varint byte-length + bytes)
        final int bytesLen = (int) DeltaVarIntCodec.readVarLongFromSegment(segment, pos);
        pos += DeltaVarIntCodec.readVarintWidth(segment, pos);
        final byte[] bytes = new byte[bytesLen];
        MemorySegment.copy(segment, ValueLayout.JAVA_BYTE, pos, bytes, 0, bytesLen);
        yield new BigInteger(bytes);
      }
      case NumberTypeTag.BIG_DECIMAL -> { // BigDecimal (BigInteger body of the unscaled value + zigzag scale)
        final int bytesLen = (int) DeltaVarIntCodec.readVarLongFromSegment(segment, pos);
        pos += DeltaVarIntCodec.readVarintWidth(segment, pos);
        final byte[] bytes = new byte[bytesLen];
        MemorySegment.copy(segment, ValueLayout.JAVA_BYTE, pos, bytes, 0, bytesLen);
        pos += bytesLen;
        yield new BigDecimal(new BigInteger(bytes), DeltaVarIntCodec.decodeSignedFromSegment(segment, pos));
      }
      default -> throw NumberTypeTag.unknownTag(valueType);
    };
  }

  // ==================== SERIALIZE TO HEAP ====================

  /**
   * Encode a NumberNode record directly to a MemorySegment from parameter values. Static -- reads
   * nothing from any instance. Zero field intermediation.
   *
   * @param target the target MemorySegment (reinterpreted slotted page)
   * @param offset absolute byte offset to write at
   * @param heapOffsets pre-allocated offset array (reused, FIELD_COUNT elements)
   * @param nodeKey the node key (delta base for structural keys)
   * @param parentKey the parent node key
   * @param rightSibKey the right sibling key
   * @param leftSibKey the left sibling key
   * @param prevRev the previous revision number
   * @param lastModRev the last modified revision number
   * @param value the Number value
   * @return the total number of bytes written
   */
  public static int writeNewRecord(final MemorySegment target, final long offset, final int[] heapOffsets,
      final long nodeKey, final long parentKey, final long rightSibKey, final long leftSibKey, final int prevRev,
      final int lastModRev, final Number value) {
    return writeNewRecord(target, offset, heapOffsets, nodeKey, parentKey, rightSibKey, leftSibKey, prevRev, lastModRev,
        value, BOXED_PAYLOAD, 0L);
  }

  /** Writes the same record format as {@link #writeNewRecord}, keeping an {@code int} unboxed. */
  public static int writeNewIntRecord(final MemorySegment target, final long offset, final int[] heapOffsets,
      final long nodeKey, final long parentKey, final long rightSibKey, final long leftSibKey, final int prevRev,
      final int lastModRev, final int value) {
    return writeNewRecord(target, offset, heapOffsets, nodeKey, parentKey, rightSibKey, leftSibKey, prevRev, lastModRev,
        null, INT_PAYLOAD, value);
  }

  /** Writes the same record format as {@link #writeNewRecord}, keeping a {@code long} unboxed. */
  public static int writeNewLongRecord(final MemorySegment target, final long offset, final int[] heapOffsets,
      final long nodeKey, final long parentKey, final long rightSibKey, final long leftSibKey, final int prevRev,
      final int lastModRev, final long value) {
    return writeNewRecord(target, offset, heapOffsets, nodeKey, parentKey, rightSibKey, leftSibKey, prevRev, lastModRev,
        null, LONG_PAYLOAD, value);
  }

  private static int writeNewRecord(final MemorySegment target, final long offset, final int[] heapOffsets,
      final long nodeKey, final long parentKey, final long rightSibKey, final long leftSibKey, final int prevRev,
      final int lastModRev, final Number fallbackValue, final byte primitiveType, final long primitiveValue) {
    long pos = offset;

    // Write nodeKind byte
    target.set(ValueLayout.JAVA_BYTE, pos, NodeKind.NUMBER_VALUE.getId());
    pos++;

    // Reserve space for offset table
    final long offsetTableStart = pos;
    pos += FIELD_COUNT;

    // Data region start
    final long dataStart = pos;

    // Field 0: parentKey (delta-varint)
    heapOffsets[NodeFieldLayout.NUMVAL_PARENT_KEY] = (int) (pos - dataStart);
    pos += DeltaVarIntCodec.writeDeltaToSegment(target, pos, parentKey, nodeKey);

    // Field 1: rightSiblingKey (delta-varint)
    heapOffsets[NodeFieldLayout.NUMVAL_RIGHT_SIB_KEY] = (int) (pos - dataStart);
    pos += DeltaVarIntCodec.writeDeltaToSegment(target, pos, rightSibKey, nodeKey);

    // Field 2: leftSiblingKey (delta-varint)
    heapOffsets[NodeFieldLayout.NUMVAL_LEFT_SIB_KEY] = (int) (pos - dataStart);
    pos += DeltaVarIntCodec.writeDeltaToSegment(target, pos, leftSibKey, nodeKey);

    // Field 3: previousRevision (signed varint)
    heapOffsets[NodeFieldLayout.NUMVAL_PREV_REVISION] = (int) (pos - dataStart);
    pos += DeltaVarIntCodec.writeSignedToSegment(target, pos, prevRev);

    // Field 4: lastModifiedRevision (signed varint)
    heapOffsets[NodeFieldLayout.NUMVAL_LAST_MOD_REVISION] = (int) (pos - dataStart);
    pos += DeltaVarIntCodec.writeSignedToSegment(target, pos, lastModRev);

    // Field 5: payload (Number type dispatch)
    heapOffsets[NodeFieldLayout.NUMVAL_PAYLOAD] = (int) (pos - dataStart);
    switch (primitiveType) {
      case BOXED_PAYLOAD -> pos += serializeNumberToSegment(target, pos, fallbackValue);
      case INT_PAYLOAD -> {
        target.set(ValueLayout.JAVA_BYTE, pos++, NumberTypeTag.INTEGER);
        pos += DeltaVarIntCodec.writeSignedToSegment(target, pos, (int) primitiveValue);
      }
      case LONG_PAYLOAD -> {
        target.set(ValueLayout.JAVA_BYTE, pos++, NumberTypeTag.LONG);
        pos += DeltaVarIntCodec.writeSignedLongToSegment(target, pos, primitiveValue);
      }
      default -> throw new IllegalArgumentException("Unknown primitive number type: " + primitiveType);
    }

    // Write offset table
    for (int i = 0; i < FIELD_COUNT; i++) {
      target.set(ValueLayout.JAVA_BYTE, offsetTableStart + i, (byte) heapOffsets[i]);
    }

    return (int) (pos - offset);
  }

  /**
   * Serialize this node from Java fields. Delegates to static writeNewRecord.
   */
  public int serializeToHeap(final MemorySegment target, final long offset) {
    leaveRow();
    if (!metadataParsed)
      parseMetadataFields();
    if (!valueParsed)
      parseValueField();
    return writeNewRecord(target, offset, getHeapOffsets(), nodeKey, parentKey, rightSiblingKey, leftSiblingKey,
        previousRevision, lastModifiedRevision, value);
  }

  @Override
  protected int heapOffsetFieldCount() {
    return FIELD_COUNT;
  }

  /**
   * Set DeweyID fields directly after creation, bypassing write-through. The DeweyID is already in
   * the page trailer -- this just sets the Java cache fields.
   */
  public void setDeweyIDAfterCreation(final SirixDeweyID id, final byte[] bytes) {
    this.sirixDeweyID = id;
    this.deweyIDBytes = bytes;
  }

  /**
   * Serialize a Number value directly to a MemorySegment. Format:
   * [numberType:1][numberData:variable], with the tag from {@link NumberTypeTag} (FMT-219).
   */
  private static int serializeNumberToSegment(final MemorySegment target, final long offset, final Number number) {
    long pos = offset;
    switch (number) {
      case Integer intVal -> {
        target.set(ValueLayout.JAVA_BYTE, pos, NumberTypeTag.INTEGER);
        pos++;
        pos += DeltaVarIntCodec.writeSignedToSegment(target, pos, intVal);
      }
      case Long longVal -> {
        target.set(ValueLayout.JAVA_BYTE, pos, NumberTypeTag.LONG);
        pos++;
        pos += DeltaVarIntCodec.writeSignedLongToSegment(target, pos, longVal);
      }
      case Float floatVal -> {
        target.set(ValueLayout.JAVA_BYTE, pos, NumberTypeTag.FLOAT);
        pos++;
        target.set(LE.INT, pos, Float.floatToRawIntBits(floatVal));
        pos += Float.BYTES;
      }
      case Double doubleVal -> {
        target.set(ValueLayout.JAVA_BYTE, pos, NumberTypeTag.DOUBLE);
        pos++;
        target.set(LE.LONG, pos, Double.doubleToRawLongBits(doubleVal));
        pos += Double.BYTES;
      }
      case BigDecimal bigDecimalVal -> {
        // FMT-219 body, as the record codec writes it: unscaled value, then zigzag scale.
        target.set(ValueLayout.JAVA_BYTE, pos, NumberTypeTag.BIG_DECIMAL);
        pos++;
        pos += writeBigIntegerBody(target, pos, bigDecimalVal.unscaledValue());
        pos += DeltaVarIntCodec.writeSignedToSegment(target, pos, bigDecimalVal.scale());
      }
      case BigInteger bigIntegerVal -> {
        target.set(ValueLayout.JAVA_BYTE, pos, NumberTypeTag.BIG_INTEGER);
        pos++;
        pos += writeBigIntegerBody(target, pos, bigIntegerVal);
      }
      default -> throw new IllegalStateException("Unexpected number type: " + number.getClass());
    }
    return (int) (pos - offset);
  }

  /**
   * Write a {@code BigInteger} body exactly as the record codec does (FMT-219): the length of
   * {@link BigInteger#toByteArray()} as an unsigned varint, then those bytes.
   */
  private static int writeBigIntegerBody(final MemorySegment target, final long offset, final BigInteger value) {
    final byte[] bytes = value.toByteArray();
    final int lengthWidth = DeltaVarIntCodec.writeVarLongToSegment(target, offset, bytes.length);
    MemorySegment.copy(bytes, 0, target, ValueLayout.JAVA_BYTE, offset + lengthWidth, bytes.length);
    return lengthWidth + bytes.length;
  }

  @Override
  public NodeKind getKind() {
    return NodeKind.NUMBER_VALUE;
  }

  @Override
  public long getNodeKey() {
    return nodeKey;
  }

  @Override
  public long getParentKey() {
    if (page != null) {
      return readDeltaField(NodeFieldLayout.NUMVAL_PARENT_KEY, nodeKey);
    }
    if (lazySource instanceof RowPage rows) {
      return rows.parentKeyOfCopy(lazyOffset, nodeKey);
    }
    return parentKey;
  }

  public void setParentKey(final long parentKey) {
    if (page != null) {
      final int fieldOff = page.get(ValueLayout.JAVA_BYTE, recordBase + 1 + NodeFieldLayout.NUMVAL_PARENT_KEY) & 0xFF;
      final long absOff = dataRegionStart + fieldOff;
      final int currentWidth = DeltaVarIntCodec.readDeltaEncodedWidth(page, absOff);
      final int newWidth = DeltaVarIntCodec.computeDeltaEncodedWidth(parentKey, nodeKey);
      if (newWidth == currentWidth) {
        DeltaVarIntCodec.writeDeltaToSegment(page, absOff, parentKey, nodeKey);
        return;
      }
      resizeParentKey(parentKey);
      return;
    }
    leaveRow();
    this.parentKey = parentKey;
  }

  private void resizeParentKey(final long parentKey) {
    ownerPage.resizeRecordField(this, nodeKey, slotIndex, NodeFieldLayout.NUMVAL_PARENT_KEY, FIELD_COUNT,
        (target, off) -> DeltaVarIntCodec.writeDeltaToSegment(target, off, parentKey, nodeKey));
  }

  @Override
  public boolean hasParent() {
    return getParentKey() != Fixed.NULL_NODE_KEY.getStandardProperty();
  }

  @Override
  public boolean isSameItem(@Nullable Node other) {
    return other != null && other.getNodeKey() == nodeKey;
  }

  @Override
  public void setTypeKey(final int typeKey) {
    // Not supported for JSON nodes
  }

  @Override
  public void setDeweyID(final SirixDeweyID id) {
    final var owner = this.ownerPage;
    if (owner != null) {
      final long nk = this.nodeKey;
      final int slot = this.slotIndex;
      unbind();
      this.sirixDeweyID = id;
      this.deweyIDBytes = null;
      owner.resizeRecord(this, nk, slot);
      return;
    }
    this.sirixDeweyID = id;
    this.deweyIDBytes = null;
  }

  @Override
  public void setDeweyIDBytes(final byte[] bytes) {
    this.deweyIDBytes = bytes;
    this.sirixDeweyID = null;
  }

  @Override
  public void setPreviousRevision(final int revision) {
    if (page != null) {
      final int fieldOff =
          page.get(ValueLayout.JAVA_BYTE, recordBase + 1 + NodeFieldLayout.NUMVAL_PREV_REVISION) & 0xFF;
      final long absOff = dataRegionStart + fieldOff;
      final int currentWidth = DeltaVarIntCodec.readSignedVarintWidth(page, absOff);
      final int newWidth = DeltaVarIntCodec.computeSignedEncodedWidth(revision);
      if (newWidth == currentWidth) {
        DeltaVarIntCodec.writeSignedToSegment(page, absOff, revision);
        return;
      }
      resizePreviousRevision(revision);
      return;
    }
    leaveRow();
    this.previousRevision = revision;
  }

  private void resizePreviousRevision(final int revision) {
    resizeRevisionField(NodeFieldLayout.NUMVAL_PREV_REVISION, revision);
  }

  @Override
  public void setLastModifiedRevision(final int revision) {
    if (page != null) {
      final int fieldOff =
          page.get(ValueLayout.JAVA_BYTE, recordBase + 1 + NodeFieldLayout.NUMVAL_LAST_MOD_REVISION) & 0xFF;
      final long absOff = dataRegionStart + fieldOff;
      final int currentWidth = DeltaVarIntCodec.readSignedVarintWidth(page, absOff);
      final int newWidth = DeltaVarIntCodec.computeSignedEncodedWidth(revision);
      if (newWidth == currentWidth) {
        DeltaVarIntCodec.writeSignedToSegment(page, absOff, revision);
        return;
      }
      resizeLastModifiedRevision(revision);
      return;
    }
    leaveRow();
    this.lastModifiedRevision = revision;
  }

  private void resizeLastModifiedRevision(final int revision) {
    resizeRevisionField(NodeFieldLayout.NUMVAL_LAST_MOD_REVISION, revision);
  }

  @Override
  public long getHash() {
    return hashFunction == null
        ? 0L
        : computeHash(Bytes.threadLocalHashBuffer());
  }

  @Override
  public void setHash(final long hash) {
    // Leaf hashes are derived from the current fields; only containers persist subtree hashes.
  }

  @Override
  public long computeHash(final BytesOut<?> bytes) {
    bytes.clear();
    bytes.writeLong(getNodeKey()).writeLong(getParentKey()).writeByte(getKind().getId()).writeLong(getLeftSiblingKey());

    final Number number = getValue();
    switch (number) {
      case Float floatVal -> bytes.writeFloat(floatVal);
      case Double doubleVal -> bytes.writeDouble(doubleVal);
      case BigDecimal bigDecimalVal -> bytes.writeBigDecimal(bigDecimalVal);
      case Integer intVal -> bytes.writeInt(intVal);
      case Long longVal -> bytes.writeLong(longVal);
      case BigInteger bigIntegerVal -> bytes.writeBigInteger(bigIntegerVal);
      default -> throw new IllegalStateException("Unexpected value: " + number);
    }

    return bytes.hashDirect(hashFunction);
  }

  @Override
  public long getRightSiblingKey() {
    if (page != null) {
      return readDeltaField(NodeFieldLayout.NUMVAL_RIGHT_SIB_KEY, nodeKey);
    }
    if (lazySource instanceof RowPage rows) {
      return rows.rightSiblingKeyOfCopy(lazyOffset, nodeKey);
    }
    return rightSiblingKey;
  }

  public void setRightSiblingKey(final long rightSibling) {
    if (page != null) {
      final int fieldOff =
          page.get(ValueLayout.JAVA_BYTE, recordBase + 1 + NodeFieldLayout.NUMVAL_RIGHT_SIB_KEY) & 0xFF;
      final long absOff = dataRegionStart + fieldOff;
      final int currentWidth = DeltaVarIntCodec.readDeltaEncodedWidth(page, absOff);
      final int newWidth = DeltaVarIntCodec.computeDeltaEncodedWidth(rightSibling, nodeKey);
      if (newWidth == currentWidth) {
        DeltaVarIntCodec.writeDeltaToSegment(page, absOff, rightSibling, nodeKey);
        return;
      }
      resizeRightSiblingKey(rightSibling);
      return;
    }
    leaveRow();
    this.rightSiblingKey = rightSibling;
  }

  private void resizeRightSiblingKey(final long rightSibling) {
    ownerPage.resizeRecordField(this, nodeKey, slotIndex, NodeFieldLayout.NUMVAL_RIGHT_SIB_KEY, FIELD_COUNT,
        (target, off) -> DeltaVarIntCodec.writeDeltaToSegment(target, off, rightSibling, nodeKey));
  }

  @Override
  public long getLeftSiblingKey() {
    if (page != null) {
      return readDeltaField(NodeFieldLayout.NUMVAL_LEFT_SIB_KEY, nodeKey);
    }
    if (lazySource instanceof RowPage rows) {
      return rows.leftSiblingKeyOfCopy(lazyOffset, nodeKey);
    }
    return leftSiblingKey;
  }

  public void setLeftSiblingKey(final long leftSibling) {
    if (page != null) {
      final int fieldOff = page.get(ValueLayout.JAVA_BYTE, recordBase + 1 + NodeFieldLayout.NUMVAL_LEFT_SIB_KEY) & 0xFF;
      final long absOff = dataRegionStart + fieldOff;
      final int currentWidth = DeltaVarIntCodec.readDeltaEncodedWidth(page, absOff);
      final int newWidth = DeltaVarIntCodec.computeDeltaEncodedWidth(leftSibling, nodeKey);
      if (newWidth == currentWidth) {
        DeltaVarIntCodec.writeDeltaToSegment(page, absOff, leftSibling, nodeKey);
        return;
      }
      resizeLeftSiblingKey(leftSibling);
      return;
    }
    leaveRow();
    this.leftSiblingKey = leftSibling;
  }

  private void resizeLeftSiblingKey(final long leftSibling) {
    ownerPage.resizeRecordField(this, nodeKey, slotIndex, NodeFieldLayout.NUMVAL_LEFT_SIB_KEY, FIELD_COUNT,
        (target, off) -> DeltaVarIntCodec.writeDeltaToSegment(target, off, leftSibling, nodeKey));
  }

  @Override
  public long getFirstChildKey() {
    return Fixed.NULL_NODE_KEY.getStandardProperty();
  }

  public void setFirstChildKey(final long firstChild) {
    // Value nodes are leaf nodes - no-op
  }

  @Override
  public long getLastChildKey() {
    return Fixed.NULL_NODE_KEY.getStandardProperty();
  }

  public void setLastChildKey(final long lastChild) {
    // Value nodes are leaf nodes - no-op
  }

  @Override
  public long getChildCount() {
    return 0;
  }

  public void setChildCount(final long childCount) {
    // Value nodes are leaf nodes - no-op
  }

  @Override
  public long getDescendantCount() {
    return 0;
  }

  public void setDescendantCount(final long descendantCount) {
    // Value nodes are leaf nodes - no-op
  }

  /** Copy a stored integral payload to caller-owned scratch without boxing. */
  public byte readPrimitiveNumber(final long[] valueOut, final int index) {
    Objects.checkIndex(index, valueOut.length);
    if (page != null) {
      final int payloadFieldOff =
          page.get(ValueLayout.JAVA_BYTE, recordBase + 1 + NodeFieldLayout.NUMVAL_PAYLOAD) & 0xFF;
      final long payloadStart = dataRegionStart + payloadFieldOff;
      final byte tag = page.get(ValueLayout.JAVA_BYTE, payloadStart);
      if (tag == NumberTypeTag.INTEGER) {
        valueOut[index] = DeltaVarIntCodec.decodeSignedFromSegment(page, payloadStart + 1);
        return PrimitiveNumberValue.INT;
      }
      if (tag == NumberTypeTag.LONG) {
        valueOut[index] = DeltaVarIntCodec.decodeSignedLongFromSegment(page, payloadStart + 1);
        return PrimitiveNumberValue.LONG;
      }
      return PrimitiveNumberValue.NONE;
    }
    if (!valueParsed) {
      if (lazySource instanceof RowRecord rowRecord) {
        final RowRecord row = rowRecord.at(nodeKey);
        return row.page().readPrimitive(row.valueReference(), valueOut, index);
      }
    if (lazySource instanceof RowPage rows) {
      return rows.readPrimitiveOfCopy(lazyOffset, nodeKey, valueOut, index);
    }
      if (!metadataParsed) {
        parseMetadataFields();
      }
      if (lazySource == null) {
        return PrimitiveNumberValue.NONE;
      }
      final BytesIn<?> bytes = Objects.requireNonNull(createBytesIn(valueOffset));
      final byte tag = bytes.readByte();
      if (tag == NumberTypeTag.INTEGER) {
        valueOut[index] = DeltaVarIntCodec.decodeSigned(bytes);
        return PrimitiveNumberValue.INT;
      }
      if (tag == NumberTypeTag.LONG) {
        valueOut[index] = DeltaVarIntCodec.decodeSignedLong(bytes);
        return PrimitiveNumberValue.LONG;
      }
      return PrimitiveNumberValue.NONE;
    }
    if (value instanceof Integer integerValue) {
      valueOut[index] = integerValue.intValue();
      return PrimitiveNumberValue.INT;
    }
    if (value instanceof Long longValue) {
      valueOut[index] = longValue.longValue();
      return PrimitiveNumberValue.LONG;
    }
    return PrimitiveNumberValue.NONE;
  }

  public Number getValue() {
    if (page != null && !valueParsed) {
      readPayloadFromPage();
    } else if (!valueParsed) {
      parseValueField();
    }
    return value;
  }

  public void setValue(final Number value) {
    final var owner = this.ownerPage;
    if (owner != null) {
      final long nk = this.nodeKey;
      final int slot = this.slotIndex;
      unbind();
      this.value = value;
      owner.resizeRecord(this, nk, slot);
      return;
    }
    if (isBound())
      unbind();
    this.value = value;
  }

  @Override
  public boolean hasFirstChild() {
    return false;
  }

  @Override
  public boolean hasLastChild() {
    return false;
  }

  @Override
  public void incrementChildCount() {
    // No-op
  }

  @Override
  public void decrementChildCount() {
    // No-op
  }

  @Override
  public void incrementDescendantCount() {
    // No-op
  }

  @Override
  public void decrementDescendantCount() {
    // No-op
  }

  @Override
  public boolean hasLeftSibling() {
    return getLeftSiblingKey() != Fixed.NULL_NODE_KEY.getStandardProperty();
  }

  @Override
  public boolean hasRightSibling() {
    return getRightSiblingKey() != Fixed.NULL_NODE_KEY.getStandardProperty();
  }

  @Override
  public int getPreviousRevisionNumber() {
    if (page != null) {
      return readSignedField(NodeFieldLayout.NUMVAL_PREV_REVISION);
    }
    if (lazySource instanceof RowPage rows) {
      return rows.previousRevisionOfCopy(lazyOffset);
    }
    if (!metadataParsed) {
      parseMetadataFields();
    }
    return previousRevision;
  }

  @Override
  public int getLastModifiedRevisionNumber() {
    if (page != null) {
      return readSignedField(NodeFieldLayout.NUMVAL_LAST_MOD_REVISION);
    }
    if (lazySource instanceof RowPage rows) {
      return rows.lastModifiedRevisionOfCopy(lazyOffset);
    }
    if (!metadataParsed) {
      parseMetadataFields();
    }
    return lastModifiedRevision;
  }

  public LongHashFunction getHashFunction() {
    return hashFunction;
  }

  @Override
  public void setNodeKey(final long nodeKey) {
    leaveRow();
    this.nodeKey = nodeKey;
  }

  /**
   * Populate this node from a BytesIn source for singleton reuse. LAZY OPTIMIZATION: Only parses
   * structural fields immediately. Two-stage lazy parsing: metadata (cheap) vs value (expensive
   * Number allocation).
   */
  public void readFrom(final BytesIn<?> source, final long nodeKey, final byte[] deweyId,
      final LongHashFunction hashFunction, final ResourceConfiguration config) {
    // Unbind flyweight — ensures getters use Java fields, not stale page reference
    this.page = null;
    this.nodeKey = nodeKey;
    this.hashFunction = hashFunction;
    this.deweyIDBytes = deweyId;
    this.sirixDeweyID = null;

    // STRUCTURAL FIELDS - parse immediately (NEW ORDER)
    this.parentKey = DeltaVarIntCodec.decodeDelta(source, nodeKey);
    this.rightSiblingKey = DeltaVarIntCodec.decodeDelta(source, nodeKey);
    this.leftSiblingKey = DeltaVarIntCodec.decodeDelta(source, nodeKey);

    // Store state for lazy parsing - DON'T parse remaining fields yet
    this.lazySource = source.getSource();
    this.lazyOffset = source.position();
    this.metadataParsed = false;
    this.valueParsed = false;
    this.valueOffset = 0;

    // Initialize lazy fields to defaults (will be populated on demand)
    this.previousRevision = 0;
    this.lastModifiedRevision = 0;
    this.value = null;
  }

  /**
   * Parse metadata fields on demand (cheap - just varints). Called by getters that access prevRev or
   * lastModRev.
   */
  private void parseMetadataFields() {
    if (metadataParsed) {
      return;
    }

    if (lazySource == null) {
      metadataParsed = true;
      return;
    }

    BytesIn<?> bytesIn = createBytesIn(lazyOffset);
    if (bytesIn == null) {
      readRowFields(((RowRecord) lazySource).at(nodeKey));
      return;
    }

    this.previousRevision = DeltaVarIntCodec.decodeSigned(bytesIn);
    this.lastModifiedRevision = DeltaVarIntCodec.decodeSigned(bytesIn);
    this.valueOffset = bytesIn.position();
    this.metadataParsed = true;
  }

  /**
   * Parse value field on demand (expensive - may allocate BigDecimal/BigInteger).
   */
  private void parseValueField() {
    if (valueParsed) {
      return;
    }
    if (lazySource instanceof RowPage rows) {
      value = rows.numberOfCopy(lazyOffset, nodeKey);
      valueParsed = true;
      return;
    }

    if (!metadataParsed) {
      if (lazySource instanceof RowRecord) {
        readRowValue(((RowRecord) lazySource).at(nodeKey)); // a row says where its values are
        return;
      }
      parseMetadataFields();
    }

    if (lazySource == null) {
      valueParsed = true;
      return;
    }

    BytesIn<?> bytesIn = createBytesIn(valueOffset);
    if (bytesIn == null) {
      readRowValue(((RowRecord) lazySource).at(nodeKey));
      return;
    }
    this.value = NodeKind.deserializeNumber(bytesIn);
    this.valueParsed = true;
  }

  /** A cursor on the stored bytes, or {@code null} when the value is in a row page. */
  private @Nullable BytesIn<?> createBytesIn(long offset) {
    if (lazySource instanceof MemorySegment segment) {
      var bytesIn = new MemorySegmentBytesIn(segment);
      bytesIn.position(offset);
      return bytesIn;
    } else if (lazySource instanceof byte[] bytes) {
      var bytesIn = new ByteArrayBytesIn(bytes);
      bytesIn.position(offset);
      return bytesIn;
    } else if (lazySource instanceof RowRecord) {
      return null;
    } else {
      throw new IllegalStateException("Unknown lazy source type: " + lazySource.getClass());
    }
  }

  /**
   * Create a deep copy snapshot of this node. Forces parsing of all lazy fields since snapshot must
   * be independent.
   */
  public NumberNode toSnapshot() {
    if (page != null) {
      // Bound mode: read all fields from page
      if (!valueParsed) {
        readPayloadFromPage();
      }
      return new NumberNode(nodeKey, readDeltaField(NodeFieldLayout.NUMVAL_PARENT_KEY, nodeKey),
          readSignedField(NodeFieldLayout.NUMVAL_PREV_REVISION),
          readSignedField(NodeFieldLayout.NUMVAL_LAST_MOD_REVISION),
          readDeltaField(NodeFieldLayout.NUMVAL_RIGHT_SIB_KEY, nodeKey),
          readDeltaField(NodeFieldLayout.NUMVAL_LEFT_SIB_KEY, nodeKey), 0L, value, hashFunction,
          getDeweyIDAsBytes() != null
              ? getDeweyIDAsBytes().clone()
              : null);
    }
    leaveRow();
    // Force parse all lazy fields for snapshot (must be complete and independent)
    if (!metadataParsed) {
      parseMetadataFields();
    }
    if (!valueParsed) {
      parseValueField();
    }
    return new NumberNode(nodeKey, parentKey, previousRevision, lastModifiedRevision, rightSiblingKey, leftSiblingKey,
        0L, value, hashFunction, getDeweyIDAsBytes() != null
            ? getDeweyIDAsBytes().clone()
            : null);
  }

  @Override
  public boolean isWriteSingleton() {
    return writeSingleton;
  }

  @Override
  public void setWriteSingleton(final boolean writeSingleton) {
    this.writeSingleton = writeSingleton;
  }

  @Override
  public SirixDeweyID getDeweyID() {
    if (deweyIDBytes != null && sirixDeweyID == null) {
      sirixDeweyID = new SirixDeweyID(getDeweyIDAsBytes());
    }
    return sirixDeweyID;
  }

  @Override
  public byte[] getDeweyIDAsBytes() {
    if (deweyIDBytes == RowPage.LABEL_OF_COPY) {
      deweyIDBytes = lazySource instanceof RowPage rows
          ? rows.labelOfCopy(lazyOffset, nodeKey)
          : null;
    }
    if (deweyIDBytes == null && sirixDeweyID != null) {
      deweyIDBytes = sirixDeweyID.toBytes();
    }
    return deweyIDBytes;
  }

  @Override
  public VisitResult acceptVisitor(final JsonNodeVisitor visitor) {
    return visitor.visit(ImmutableNumberNode.of(this));
  }

  @Override
  public String toString() {
    leaveRow();
    return ToStringHelper.of(this)
                         .add("nodeKey", nodeKey)
                         .add("number", value)
                         .add("parentKey", parentKey)
                         .add("previousRevision", previousRevision)
                         .add("lastModifiedRevision", lastModifiedRevision)
                         .add("rightSibling", rightSiblingKey)
                         .add("leftSibling", leftSiblingKey)
                         .toString();
  }

  @Override
  public int hashCode() {
    leaveRow();
    return Objects.hash(nodeKey, parentKey, value);
  }

  @Override
  public boolean equals(final Object obj) {
    if (!(obj instanceof final NumberNode other))
      return false;

    leaveRow();
    other.leaveRow();
    return nodeKey == other.nodeKey && parentKey == other.parentKey && Objects.equals(value, other.value);
  }
}
