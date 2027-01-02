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
import io.sirix.page.row.RowPage;
import io.sirix.page.row.RowRecord;
import io.sirix.utils.ToStringHelper;
import java.util.Arrays;
import java.util.Objects;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.visitor.JsonNodeVisitor;
import io.sirix.api.visitor.VisitResult;
import io.sirix.node.Bytes;
import io.sirix.node.ByteArrayBytesIn;
import io.sirix.node.BytesIn;
import io.sirix.node.BytesOut;
import io.sirix.node.DeltaVarIntCodec;
import io.sirix.node.MemorySegmentBytesIn;
import io.sirix.node.NodeKind;
import io.sirix.node.SirixDeweyID;
import io.sirix.node.immutable.json.ImmutableStringNode;
import io.sirix.node.interfaces.FlyweightNode;
import io.sirix.node.interfaces.Node;
import io.sirix.node.interfaces.StructNode;
import io.sirix.node.interfaces.ValueNode;
import io.sirix.node.interfaces.immutable.ImmutableJsonNode;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.NodeFieldLayout;
import io.sirix.settings.Constants;
import io.sirix.settings.Fixed;
import io.sirix.utils.FSSTCompressor;
import net.openhft.hashing.LongHashFunction;
import org.jspecify.annotations.Nullable;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;

/**
 * JSON String node.
 *
 * <p>
 * Uses primitive fields for efficient storage with delta+varint encoding.
 * </p>
 * 
 * @author Johannes Lichtenberger
 */
public final class StringNode extends AbstractFlyweightNode
    implements StructNode, ValueNode, ImmutableJsonNode, FlyweightNode {

  // Node identity (mutable for singleton reuse)
  private long nodeKey;

  // Mutable structural fields
  private long parentKey;
  private long rightSiblingKey;
  private long leftSiblingKey;

  // Mutable revision tracking
  private int previousRevision;
  private int lastModifiedRevision;


  // String value (stored as bytes)
  private byte[] value;

  // Hash function for computing node hashes (mutable for singleton reuse)
  private LongHashFunction hashFunction;

  // DeweyID support (lazily parsed)
  private SirixDeweyID sirixDeweyID;
  private byte[] deweyIDBytes;

  // FSST Compression support (for columnar string storage)
  /** Whether the stored value is FSST compressed */
  private boolean isCompressed;
  /** FSST symbol table for decompression (shared from KeyValueLeafPage) */
  private byte @Nullable [] fsstSymbolTable;
  /** Decompressed value (lazy allocated on first access if compressed) */
  private byte[] decodedValue;

  // Lazy parsing state (for singleton reuse optimization)
  // Two-stage lazy parsing: metadata (cheap) vs value (expensive byte[] allocation)
  private Object lazySource; // Source for lazy parsing (MemorySegment or byte[])
  private long lazyOffset; // Offset where lazy metadata fields start
  private boolean metadataParsed; // Whether prevRev and lastModRev are parsed
  private boolean valueParsed; // Whether value byte[] is parsed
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

  private static final int FIELD_COUNT = NodeFieldLayout.STRING_VALUE_FIELD_COUNT;

  /**
   * Upper bound on the serialized size of everything except the value payload (kind byte + offset
   * table + delta varints + flags + payload-length varint). Used by
   * {@link #estimateSerializedSize()}.
   */
  private static final int SERIALIZED_METADATA_UPPER_BOUND = 55;

  /**
   * Constructor for flyweight binding. All fields except nodeKey and hashFunction will be read from
   * page memory after bind().
   *
   * @param nodeKey the node key
   * @param hashFunction the hash function from resource config
   */
  public StringNode(long nodeKey, LongHashFunction hashFunction) {
    this.nodeKey = nodeKey;
    this.hashFunction = hashFunction;
  }

  /**
   * Primary constructor with all primitive fields. All fields are already parsed - no lazy loading
   * needed.
   */
  public StringNode(long nodeKey, long parentKey, int previousRevision, int lastModifiedRevision, long rightSiblingKey,
      long leftSiblingKey, long hash, byte[] value, LongHashFunction hashFunction, byte[] deweyID) {
    this(nodeKey, parentKey, previousRevision, lastModifiedRevision, rightSiblingKey, leftSiblingKey, hash, value,
        hashFunction, deweyID, false, null);
  }

  /**
   * Primary constructor with all primitive fields and compression support. All fields are already
   * parsed - no lazy loading needed.
   */
  public StringNode(long nodeKey, long parentKey, int previousRevision, int lastModifiedRevision, long rightSiblingKey,
      long leftSiblingKey, long hash, byte[] value, LongHashFunction hashFunction, byte[] deweyID, boolean isCompressed,
      byte @Nullable [] fsstSymbolTable) {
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
    this.isCompressed = isCompressed;
    this.fsstSymbolTable = fsstSymbolTable;
    // Constructed with all values - mark as fully parsed
    this.metadataParsed = true;
    this.valueParsed = true;
  }

  /**
   * Constructor with SirixDeweyID instead of byte array. All fields are already parsed - no lazy
   * loading needed.
   */
  public StringNode(long nodeKey, long parentKey, int previousRevision, int lastModifiedRevision, long rightSiblingKey,
      long leftSiblingKey, long hash, byte[] value, LongHashFunction hashFunction, SirixDeweyID deweyID) {
    this(nodeKey, parentKey, previousRevision, lastModifiedRevision, rightSiblingKey, leftSiblingKey, hash, value,
        hashFunction, deweyID, false, null);
  }

  /**
   * Constructor with SirixDeweyID and compression support. All fields are already parsed - no lazy
   * loading needed.
   */
  public StringNode(long nodeKey, long parentKey, int previousRevision, int lastModifiedRevision, long rightSiblingKey,
      long leftSiblingKey, long hash, byte[] value, LongHashFunction hashFunction, SirixDeweyID deweyID,
      boolean isCompressed, byte @Nullable [] fsstSymbolTable) {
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
    this.isCompressed = isCompressed;
    this.fsstSymbolTable = fsstSymbolTable;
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
    this.valueParsed = false; // Payload still needs lazy parsing from page
    this.lazySource = null;
  }

  public void unbind() {
    if (page == null) {
      leaveRow();
      return;
    }
    final long nk = this.nodeKey;
    this.parentKey = readDeltaField(NodeFieldLayout.STRVAL_PARENT_KEY, nk);
    this.rightSiblingKey = readDeltaField(NodeFieldLayout.STRVAL_RIGHT_SIB_KEY, nk);
    this.leftSiblingKey = readDeltaField(NodeFieldLayout.STRVAL_LEFT_SIB_KEY, nk);
    this.previousRevision = readSignedField(NodeFieldLayout.STRVAL_PREV_REVISION);
    this.lastModifiedRevision = readSignedField(NodeFieldLayout.STRVAL_LAST_MOD_REVISION);
    // Payload needs to be read from page before unbinding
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
    isCompressed = false;
    fsstSymbolTable = null;
    decodedValue = null;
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
      final byte[] own = valueParsed
          ? value
          : rows.textAt(rows.referenceAt(head, lanes, run));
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
    isCompressed = false;
    fsstSymbolTable = null;
    decodedValue = null;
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
    value = row.text();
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
    final int payloadLen = value != null
        ? value.length
        : 0;
    return estimateSerializedSize(payloadLen);
  }

  static int estimateSerializedSize(final int payloadLength) {
    return FlyweightNode.saturatingSerializedSize((long) SERIALIZED_METADATA_UPPER_BOUND + payloadLength);
  }

  /**
   * Everything except the payload, at its MINIMUM: kind byte + {@link #FIELD_COUNT}-byte offset table
   * + five varints of one byte each + compressed flag + one-byte payload-length varint. The floor of
   * the wire {@code writeNewRecord} emits; see
   * {@link io.sirix.node.interfaces.FlyweightNode#estimateSerializedSizeLowerBound()} for why the
   * refusal in {@code KeyValueLeafPage#serializeToHeap} must key on a floor, not the padded ceiling.
   */
  private static final int SERIALIZED_METADATA_LOWER_BOUND = 1 + FIELD_COUNT + 5 + 1 + 1;

  @Override
  public int estimateSerializedSizeLowerBound() {
    final int payloadLen = value != null
        ? value.length
        : 0;
    return FlyweightNode.saturatingSerializedSize((long) SERIALIZED_METADATA_LOWER_BOUND + payloadLen);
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


  @Override
  public KeyValueLeafPage getOwnerPage() {
    return ownerPage;
  }

  @Override
  public void setOwnerPage(final KeyValueLeafPage ownerPage) {
    this.ownerPage = ownerPage;
  }

  /**
   * Whether this node's value equals {@code expected}, WITHOUT materializing it.
   *
   * <p>
   * {@link #getRawValue()} allocates a {@code byte[]} and copies the payload out of the page on first
   * touch. For a comparison that is pure waste: measured on an array-membership scan of a
   * 3.48M-record corpus, that copy was ~50 % of everything the query allocated, and the value it
   * built was discarded one {@code equals} later.
   *
   * <p>
   * The length is read first and settles most candidates without touching a single value byte — a
   * literal of a different length cannot match. A COMPRESSED payload falls back to the materializing
   * path: its stored bytes are not the value, so comparing them against a plain literal would answer
   * no to a match that exists.
   *
   * @param expected the raw UTF-8 bytes to compare against
   * @return {@code true} if this node's value equals {@code expected}
   */
  public boolean rawValueEquals(final byte[] expected) {
    if (expected == null) {
      return false;
    }
    if (page == null) {
      if (!valueParsed && lazySource instanceof RowRecord rowRecord) {
        final RowRecord row = rowRecord.at(nodeKey);
        return row.isText(expected);
      }
      if (!valueParsed && lazySource instanceof RowPage rows) {
        return rows.isTextOfCopy(lazyOffset, nodeKey, expected);
      }
    } else if (!valueParsed) {
      final int payloadFieldOff =
          page.get(ValueLayout.JAVA_BYTE, recordBase + 1 + NodeFieldLayout.STRVAL_PAYLOAD) & 0xFF;
      final long payloadStart = dataRegionStart + payloadFieldOff;
      if (page.get(ValueLayout.JAVA_BYTE, payloadStart) != 1) {
        final long lenOffset = payloadStart + 1;
        final int length = DeltaVarIntCodec.decodeSignedFromSegment(page, lenOffset);
        if (length != expected.length) {
          return false;
        }
        final long dataOffset = lenOffset + DeltaVarIntCodec.readSignedVarintWidth(page, lenOffset);
        for (int i = 0; i < length; i++) {
          if (page.get(ValueLayout.JAVA_BYTE, dataOffset + i) != expected[i]) {
            return false;
          }
        }
        return true;
      }
    }
    return Arrays.equals(getRawValue(), expected);
  }

  /**
   * Read the payload (value bytes) directly from page memory when bound.
   */
  private void readPayloadFromPage() {
    final int payloadFieldOff = page.get(ValueLayout.JAVA_BYTE, recordBase + 1 + NodeFieldLayout.STRVAL_PAYLOAD) & 0xFF;
    final long payloadStart = dataRegionStart + payloadFieldOff;

    // Read isCompressed flag (1 byte)
    this.isCompressed = page.get(ValueLayout.JAVA_BYTE, payloadStart) == 1;

    // Read value length (varint)
    final long lenOffset = payloadStart + 1;
    final int length = DeltaVarIntCodec.decodeSignedFromSegment(page, lenOffset);
    final int lenBytes = DeltaVarIntCodec.readSignedVarintWidth(page, lenOffset);

    // Read value bytes
    final long dataOffset = lenOffset + lenBytes;
    this.value = new byte[length];
    MemorySegment.copy(page, ValueLayout.JAVA_BYTE, dataOffset, this.value, 0, length);
    this.valueParsed = true;
  }

  // ==================== SERIALIZE TO HEAP ====================

  /**
   * Encode a StringNode record directly to a MemorySegment from parameter values. Static -- reads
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
   * @param rawValue the raw value bytes (possibly compressed)
   * @param isCompressed whether the value is FSST compressed
   * @return the total number of bytes written
   */
  public static int writeNewRecord(final MemorySegment target, final long offset, final int[] heapOffsets,
      final long nodeKey, final long parentKey, final long rightSibKey, final long leftSibKey, final int prevRev,
      final int lastModRev, final byte[] rawValue, final boolean isCompressed) {
    final byte[] val = rawValue != null
        ? rawValue
        : new byte[0];
    return writeNewRecord(target, offset, heapOffsets, nodeKey, parentKey, rightSibKey, leftSibKey, prevRev, lastModRev,
        val, 0, val.length, isCompressed);
  }

  public static int writeNewRecord(final MemorySegment target, final long offset, final int[] heapOffsets,
      final long nodeKey, final long parentKey, final long rightSibKey, final long leftSibKey, final int prevRev,
      final int lastModRev, final byte[] rawValue, final int rawOff, final int rawLen, final boolean isCompressed) {
    long pos = offset;

    // Write nodeKind byte
    target.set(ValueLayout.JAVA_BYTE, pos, NodeKind.STRING_VALUE.getId());
    pos++;

    // Reserve space for offset table
    final long offsetTableStart = pos;
    pos += FIELD_COUNT;

    // Data region start
    final long dataStart = pos;

    // Field 0: parentKey (delta-varint)
    heapOffsets[NodeFieldLayout.STRVAL_PARENT_KEY] = (int) (pos - dataStart);
    pos += DeltaVarIntCodec.writeDeltaToSegment(target, pos, parentKey, nodeKey);

    // Field 1: rightSiblingKey (delta-varint)
    heapOffsets[NodeFieldLayout.STRVAL_RIGHT_SIB_KEY] = (int) (pos - dataStart);
    pos += DeltaVarIntCodec.writeDeltaToSegment(target, pos, rightSibKey, nodeKey);

    // Field 2: leftSiblingKey (delta-varint)
    heapOffsets[NodeFieldLayout.STRVAL_LEFT_SIB_KEY] = (int) (pos - dataStart);
    pos += DeltaVarIntCodec.writeDeltaToSegment(target, pos, leftSibKey, nodeKey);

    // Field 3: previousRevision (signed varint)
    heapOffsets[NodeFieldLayout.STRVAL_PREV_REVISION] = (int) (pos - dataStart);
    pos += DeltaVarIntCodec.writeSignedToSegment(target, pos, prevRev);

    // Field 4: lastModifiedRevision (signed varint)
    heapOffsets[NodeFieldLayout.STRVAL_LAST_MOD_REVISION] = (int) (pos - dataStart);
    pos += DeltaVarIntCodec.writeSignedToSegment(target, pos, lastModRev);

    // Field 5: payload [isCompressed:1][valueLength:varint][value:bytes]
    heapOffsets[NodeFieldLayout.STRVAL_PAYLOAD] = (int) (pos - dataStart);
    target.set(ValueLayout.JAVA_BYTE, pos, isCompressed
        ? (byte) 1
        : (byte) 0);
    pos++;
    pos += DeltaVarIntCodec.writeSignedToSegment(target, pos, rawLen);
    if (rawLen > 0) {
      MemorySegment.copy(rawValue, rawOff, target, ValueLayout.JAVA_BYTE, pos, rawLen);
      pos += rawLen;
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
        previousRevision, lastModifiedRevision, value, isCompressed);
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

  @Override
  public NodeKind getKind() {
    return NodeKind.STRING_VALUE;
  }

  @Override
  public long getNodeKey() {
    return nodeKey;
  }

  @Override
  public long getParentKey() {
    if (page != null) {
      return readDeltaField(NodeFieldLayout.STRVAL_PARENT_KEY, nodeKey);
    }
    if (lazySource instanceof RowPage rows) {
      return rows.parentKeyOfCopy(lazyOffset, nodeKey);
    }
    return parentKey;
  }

  public void setParentKey(final long parentKey) {
    if (page != null) {
      final int fieldOff = page.get(ValueLayout.JAVA_BYTE, recordBase + 1 + NodeFieldLayout.STRVAL_PARENT_KEY) & 0xFF;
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
    ownerPage.resizeRecordField(this, nodeKey, slotIndex, NodeFieldLayout.STRVAL_PARENT_KEY,
        NodeFieldLayout.STRING_VALUE_FIELD_COUNT,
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
          page.get(ValueLayout.JAVA_BYTE, recordBase + 1 + NodeFieldLayout.STRVAL_PREV_REVISION) & 0xFF;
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
    resizeRevisionField(NodeFieldLayout.STRVAL_PREV_REVISION, revision);
  }

  @Override
  public void setLastModifiedRevision(final int revision) {
    if (page != null) {
      final int fieldOff =
          page.get(ValueLayout.JAVA_BYTE, recordBase + 1 + NodeFieldLayout.STRVAL_LAST_MOD_REVISION) & 0xFF;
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
    resizeRevisionField(NodeFieldLayout.STRVAL_LAST_MOD_REVISION, revision);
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

    final byte[] rawValue = getRawValue();
    if (rawValue != null) {
      bytes.write(rawValue);
    }

    return bytes.hashDirect(hashFunction);
  }

  @Override
  public long getRightSiblingKey() {
    if (page != null) {
      return readDeltaField(NodeFieldLayout.STRVAL_RIGHT_SIB_KEY, nodeKey);
    }
    if (lazySource instanceof RowPage rows) {
      return rows.rightSiblingKeyOfCopy(lazyOffset, nodeKey);
    }
    return rightSiblingKey;
  }

  public void setRightSiblingKey(final long rightSibling) {
    if (page != null) {
      final int fieldOff =
          page.get(ValueLayout.JAVA_BYTE, recordBase + 1 + NodeFieldLayout.STRVAL_RIGHT_SIB_KEY) & 0xFF;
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
    ownerPage.resizeRecordField(this, nodeKey, slotIndex, NodeFieldLayout.STRVAL_RIGHT_SIB_KEY,
        NodeFieldLayout.STRING_VALUE_FIELD_COUNT,
        (target, off) -> DeltaVarIntCodec.writeDeltaToSegment(target, off, rightSibling, nodeKey));
  }

  @Override
  public long getLeftSiblingKey() {
    if (page != null) {
      return readDeltaField(NodeFieldLayout.STRVAL_LEFT_SIB_KEY, nodeKey);
    }
    if (lazySource instanceof RowPage rows) {
      return rows.leftSiblingKeyOfCopy(lazyOffset, nodeKey);
    }
    return leftSiblingKey;
  }

  public void setLeftSiblingKey(final long leftSibling) {
    if (page != null) {
      final int fieldOff = page.get(ValueLayout.JAVA_BYTE, recordBase + 1 + NodeFieldLayout.STRVAL_LEFT_SIB_KEY) & 0xFF;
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
    ownerPage.resizeRecordField(this, nodeKey, slotIndex, NodeFieldLayout.STRVAL_LEFT_SIB_KEY,
        NodeFieldLayout.STRING_VALUE_FIELD_COUNT,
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

  @Override
  public byte[] getRawValue() {
    if (page != null && !valueParsed) {
      readPayloadFromPage();
    } else if (!valueParsed) {
      parseValueField();
    }
    // If compressed, decode on first access
    if (isCompressed && decodedValue == null && value != null) {
      decodedValue = FSSTCompressor.decode(value, fsstSymbolTable);
    }
    return isCompressed
        ? decodedValue
        : value;
  }

  /**
   * Get the raw (possibly compressed) value bytes without FSST decoding. Use this for serialization
   * to preserve compression.
   * 
   * @return the raw bytes as stored, possibly FSST compressed
   */
  public byte[] getRawValueWithoutDecompression() {
    if (page != null && !valueParsed) {
      readPayloadFromPage();
    } else if (!valueParsed) {
      parseValueField();
    }
    return value;
  }

  @Override
  public void setRawValue(final byte[] value) {
    final var owner = this.ownerPage;
    if (owner != null) {
      final long nk = this.nodeKey;
      final int slot = this.slotIndex;
      unbind();
      this.value = value;
      this.isCompressed = false;
      this.fsstSymbolTable = null;
      this.decodedValue = null;
      owner.resizeRecord(this, nk, slot);
      return;
    }
    if (isBound())
      unbind();
    this.value = value;
    this.isCompressed = false;
    this.fsstSymbolTable = null;
    this.decodedValue = null;
  }

  /**
   * Set the raw value with compression information.
   * 
   * @param value the value bytes (possibly compressed)
   * @param isCompressed true if value is FSST compressed
   * @param fsstSymbolTable the symbol table for decompression (or null if not compressed)
   */
  public void setRawValue(final byte[] value, boolean isCompressed, byte[] fsstSymbolTable) {
    final var owner = this.ownerPage;
    if (owner != null) {
      final long nk = this.nodeKey;
      final int slot = this.slotIndex;
      unbind();
      this.value = value;
      this.isCompressed = isCompressed;
      this.fsstSymbolTable = fsstSymbolTable;
      this.decodedValue = null;
      owner.resizeRecord(this, nk, slot);
      return;
    }
    if (isBound())
      unbind();
    this.value = value;
    this.isCompressed = isCompressed;
    this.fsstSymbolTable = fsstSymbolTable;
    this.decodedValue = null;
  }

  /**
   * Check if the stored value is FSST compressed.
   * 
   * @return true if compressed
   */
  public boolean isCompressed() {
    if (page != null && !valueParsed) {
      readPayloadFromPage();
    }
    return isCompressed;
  }

  /**
   * Set compression state.
   *
   * @param isCompressed true if value is compressed
   */
  public void setCompressed(boolean isCompressed) {
    this.isCompressed = isCompressed;
  }

  /**
   * Get the FSST symbol table.
   * 
   * @return the symbol table, or null if not using FSST
   */
  public byte @Nullable [] getFsstSymbolTable() {
    return fsstSymbolTable;
  }

  /**
   * Set the FSST symbol table.
   * 
   * @param fsstSymbolTable the symbol table
   */
  public void setFsstSymbolTable(byte[] fsstSymbolTable) {
    this.fsstSymbolTable = fsstSymbolTable;
    this.decodedValue = null; // Reset decoded value when table changes
  }

  @Override
  public String getValue() {
    // Use getRawValue() which handles FSST decompression
    final byte[] rawValue = getRawValue();
    return new String(rawValue, Constants.DEFAULT_ENCODING);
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
      return readSignedField(NodeFieldLayout.STRVAL_PREV_REVISION);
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
      return readSignedField(NodeFieldLayout.STRVAL_LAST_MOD_REVISION);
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
   * byte[] allocation).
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
      // Already fully constructed (e.g., from constructor)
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
    // Store position where value starts (for separate value parsing)
    this.valueOffset = bytesIn.position();
    this.metadataParsed = true;
  }

  /**
   * Parse value field on demand (expensive - allocates byte[]). Called by getValue() and
   * getRawValue().
   */
  private void parseValueField() {
    if (valueParsed) {
      return;
    }
    if (lazySource instanceof RowPage rows) {
      value = rows.textOfCopy(lazyOffset, nodeKey);
      valueParsed = true;
      return;
    }

    // Must parse metadata first to know where value starts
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

    // Read compression flag (1 byte: 0 = none, 1 = FSST)
    this.isCompressed = bytesIn.readByte() == 1;

    int length = DeltaVarIntCodec.decodeSigned(bytesIn);
    this.value = new byte[length];
    bytesIn.read(this.value);
    this.valueParsed = true;
  }

  /**
   * Create a BytesIn for reading from the lazy source at the given offset.
   */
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
  public StringNode toSnapshot() {
    if (page != null) {
      // Bound mode: read all fields from page
      if (!valueParsed) {
        readPayloadFromPage();
      }
      return new StringNode(nodeKey, readDeltaField(NodeFieldLayout.STRVAL_PARENT_KEY, nodeKey),
          readSignedField(NodeFieldLayout.STRVAL_PREV_REVISION),
          readSignedField(NodeFieldLayout.STRVAL_LAST_MOD_REVISION),
          readDeltaField(NodeFieldLayout.STRVAL_RIGHT_SIB_KEY, nodeKey),
          readDeltaField(NodeFieldLayout.STRVAL_LEFT_SIB_KEY, nodeKey), 0L, value != null
              ? value.clone()
              : null,
          hashFunction, getDeweyIDAsBytes() != null
              ? getDeweyIDAsBytes().clone()
              : null,
          isCompressed, fsstSymbolTable != null
              ? fsstSymbolTable.clone()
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
    return new StringNode(nodeKey, parentKey, previousRevision, lastModifiedRevision, rightSiblingKey, leftSiblingKey,
        0L, value != null
            ? value.clone()
            : null,
        hashFunction, getDeweyIDAsBytes() != null
            ? getDeweyIDAsBytes().clone()
            : null,
        isCompressed, fsstSymbolTable != null
            ? fsstSymbolTable.clone()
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
    return visitor.visit(ImmutableStringNode.of(this));
  }

  @Override
  public String toString() {
    leaveRow();
    return ToStringHelper.of(this)
                         .add("nodeKey", nodeKey)
                         .add("value", getValue())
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
    return Objects.hash(nodeKey, parentKey, getValue());
  }

  @Override
  public boolean equals(final Object obj) {
    if (!(obj instanceof final StringNode other))
      return false;

    leaveRow();
    other.leaveRow();
    return nodeKey == other.nodeKey && parentKey == other.parentKey && Objects.equals(getValue(), other.getValue());
  }
}
