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

package io.sirix.node.xml;

import io.sirix.node.AbstractFlyweightNode;
import io.sirix.page.row.RowPage;
import io.sirix.page.row.RowRecord;
import io.sirix.utils.ToStringHelper;
import java.util.Objects;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.visitor.VisitResult;
import io.sirix.api.visitor.XmlNodeVisitor;
import io.sirix.node.ByteArrayBytesIn;
import io.sirix.node.Bytes;
import io.sirix.node.BytesIn;
import io.sirix.node.BytesOut;
import io.sirix.node.DeltaVarIntCodec;
import io.sirix.node.MemorySegmentBytesIn;
import io.sirix.node.NodeKind;
import io.sirix.node.SirixDeweyID;
import io.sirix.node.immutable.xml.ImmutableText;
import io.sirix.node.interfaces.FlyweightNode;
import io.sirix.node.interfaces.Node;
import io.sirix.node.interfaces.StructNode;
import io.sirix.node.interfaces.ValueNode;
import io.sirix.node.interfaces.immutable.ImmutableXmlNode;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.NodeFieldLayout;
import io.sirix.settings.Constants;
import io.sirix.settings.Fixed;
import io.sirix.utils.Compression;
import io.sirix.utils.NamePageHash;
import net.openhft.hashing.LongHashFunction;
import org.jspecify.annotations.Nullable;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;

/**
 * Text node implementation using primitive fields.
 *
 * <p>
 * Uses primitive fields for efficient storage with delta+varint encoding. Structural fields are
 * parsed immediately; metadata and value are parsed lazily.
 * </p>
 *
 * @author Johannes Lichtenberger
 */
public final class TextNode extends AbstractFlyweightNode
    implements StructNode, ValueNode, ImmutableXmlNode, FlyweightNode {

  // === IMMEDIATE STRUCTURAL FIELDS ===
  private long nodeKey;
  private long parentKey;
  private long rightSiblingKey;
  private long leftSiblingKey;

  // === LAZY FIELDS (Metadata) ===
  private int previousRevision;
  private int lastModifiedRevision;

  // === VALUE FIELD (Lazy) ===
  private byte[] value;
  private boolean isCompressed;

  // === NON-SERIALIZED FIELDS ===
  private LongHashFunction hashFunction;
  private SirixDeweyID sirixDeweyID;
  private byte[] deweyIDBytes;

  // === LAZY PARSING STATE ===
  private Object lazySource;
  private long lazyOffset;
  private boolean metadataParsed;
  private boolean valueParsed;
  private long valueOffset;
  private boolean fixedValueEncoding;
  private int fixedValueLength;
  private boolean fixedValueCompressed;

  // ==================== FLYWEIGHT BINDING (LeanStore page-direct access) ====================
  private MemorySegment page;
  private long recordBase;
  private long dataRegionStart;
  private int slotIndex;
  private boolean writeSingleton;
  private KeyValueLeafPage ownerPage;
  private static final int FIELD_COUNT = NodeFieldLayout.TEXT_FIELD_COUNT;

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
  public TextNode(long nodeKey, LongHashFunction hashFunction) {
    this.nodeKey = nodeKey;
    this.hashFunction = hashFunction;
  }

  /**
   * Primary constructor with all primitive fields.
   */
  public TextNode(long nodeKey, long parentKey, int previousRevision, int lastModifiedRevision, long rightSiblingKey,
      long leftSiblingKey, long hash, byte[] value, boolean isCompressed, LongHashFunction hashFunction,
      byte[] deweyID) {
    this.nodeKey = nodeKey;
    this.parentKey = parentKey;
    this.previousRevision = previousRevision;
    this.lastModifiedRevision = lastModifiedRevision;
    this.rightSiblingKey = rightSiblingKey;
    this.leftSiblingKey = leftSiblingKey;
    // The hash argument is ignored; leaf hashes are derived from the current fields.
    this.value = value;
    this.isCompressed = isCompressed;
    this.hashFunction = hashFunction;
    this.deweyIDBytes = deweyID;
    this.metadataParsed = true;
    this.valueParsed = true;
  }

  /**
   * Constructor with SirixDeweyID instead of byte array.
   */
  public TextNode(long nodeKey, long parentKey, int previousRevision, int lastModifiedRevision, long rightSiblingKey,
      long leftSiblingKey, long hash, byte[] value, boolean isCompressed, LongHashFunction hashFunction,
      SirixDeweyID deweyID) {
    this.nodeKey = nodeKey;
    this.parentKey = parentKey;
    this.previousRevision = previousRevision;
    this.lastModifiedRevision = lastModifiedRevision;
    this.rightSiblingKey = rightSiblingKey;
    this.leftSiblingKey = leftSiblingKey;
    // The hash argument is ignored; leaf hashes are derived from the current fields.
    this.value = value;
    this.isCompressed = isCompressed;
    this.hashFunction = hashFunction;
    this.sirixDeweyID = deweyID;
    this.metadataParsed = true;
    this.valueParsed = true;
  }

  // ==================== FLYWEIGHT BIND/UNBIND ====================

  @Override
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

  @Override
  public void unbind() {
    if (page == null) {
      leaveRow();
      return;
    }
    final long nk = this.nodeKey;
    this.parentKey = readDeltaField(NodeFieldLayout.TEXT_PARENT_KEY, nk);
    this.rightSiblingKey = readDeltaField(NodeFieldLayout.TEXT_RIGHT_SIB_KEY, nk);
    this.leftSiblingKey = readDeltaField(NodeFieldLayout.TEXT_LEFT_SIB_KEY, nk);
    this.previousRevision = readSignedField(NodeFieldLayout.TEXT_PREV_REVISION);
    this.lastModifiedRevision = readSignedField(NodeFieldLayout.TEXT_LAST_MOD_REVISION);
    // No hash to read back: a text node has none stored and derives it from its present fields
    // Payload needs to be read from page before unbinding
    if (!valueParsed) {
      readPayloadFromPage();
    }
    this.ownerPage = null;
    this.page = null;
  }

  @Override
  public void clearBinding() {
    this.ownerPage = null;
    this.page = null;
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
  public void referToRow(final RowRecord rowRecord) {
    page = null;
    ownerPage = null;
    nodeKey = rowRecord.nodeKey();
    isCompressed = false;
    fixedValueEncoding = false;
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
      final long revisions = rows.revisions(run, rows.lanesAt(run));
      previousRevision = (int) revisions;
      lastModifiedRevision = (int) (revisions >>> Integer.SIZE);
      rows.requireOpenAfterCopy();
    } catch (final RuntimeException thrown) {
      throw rows.failureOfCopy(thrown);
    }
    parseValuePayload();
    lazySource = null;
  }

  @Override
  public void copyRow(final RowRecord rowRecord) {
    readRowLinks(rowRecord);
    readRowRevisions(rowRecord);
    readRowValue(rowRecord);
    lazySource = null;
  }

  private void readRowLinks(final RowRecord rowRecord) {
    page = null;
    ownerPage = null;
    nodeKey = rowRecord.nodeKey();
    parentKey = rowRecord.parentKey();
    rightSiblingKey = rowRecord.rightSiblingKey();
    leftSiblingKey = rowRecord.leftSiblingKey();
    isCompressed = false;
    fixedValueEncoding = false;
  }

  private void readRowRevisions(final RowRecord rowRecord) {
    final long revisions = rowRecord.revisions();
    previousRevision = (int) revisions;
    lastModifiedRevision = (int) (revisions >>> Integer.SIZE);
    metadataParsed = true;
  }

  private void readRowValue(final RowRecord rowRecord) {
    value = rowRecord.text();
    valueParsed = true;
  }

  @Override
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
  public boolean isWriteSingleton() {
    return writeSingleton;
  }

  @Override
  public void setWriteSingleton(final boolean ws) {
    this.writeSingleton = ws;
  }

  @Override
  public KeyValueLeafPage getOwnerPage() {
    return ownerPage;
  }

  @Override
  public void setOwnerPage(final KeyValueLeafPage p) {
    this.ownerPage = p;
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

  // ==================== FLYWEIGHT FIELD READ HELPERS ====================

  private long readDeltaField(final int fieldIndex, final long baseKey) {
    final int fieldOff = page.get(ValueLayout.JAVA_BYTE, recordBase + 1 + fieldIndex) & 0xFF;
    return DeltaVarIntCodec.decodeDeltaFromSegment(page, dataRegionStart + fieldOff, baseKey);
  }

  private int readSignedField(final int fieldIndex) {
    final int fieldOff = page.get(ValueLayout.JAVA_BYTE, recordBase + 1 + fieldIndex) & 0xFF;
    return DeltaVarIntCodec.decodeSignedFromSegment(page, dataRegionStart + fieldOff);
  }

  /**
   * Read the payload (value bytes) directly from page memory when bound.
   */
  private void readPayloadFromPage() {
    final int payloadFieldOff = page.get(ValueLayout.JAVA_BYTE, recordBase + 1 + NodeFieldLayout.TEXT_PAYLOAD) & 0xFF;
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

  // ==================== DIRECT WRITE ====================

  /**
   * Encode a TextNode record directly to a MemorySegment from parameter values. Static -- reads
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
   * @param isCompressed whether the value is compressed
   * @return the total number of bytes written
   */
  public static int writeNewRecord(final MemorySegment target, final long offset, final int[] heapOffsets,
      final long nodeKey, final long parentKey, final long rightSibKey, final long leftSibKey, final int prevRev,
      final int lastModRev, final byte[] rawValue, final boolean isCompressed) {
    long pos = offset;

    // Write nodeKind byte
    target.set(ValueLayout.JAVA_BYTE, pos, NodeKind.TEXT.getId());
    pos++;

    // Reserve space for offset table
    final long offsetTableStart = pos;
    pos += FIELD_COUNT;

    // Data region start
    final long dataStart = pos;

    // Field 0: parentKey (delta-varint)
    heapOffsets[NodeFieldLayout.TEXT_PARENT_KEY] = (int) (pos - dataStart);
    pos += DeltaVarIntCodec.writeDeltaToSegment(target, pos, parentKey, nodeKey);

    // Field 1: rightSiblingKey (delta-varint)
    heapOffsets[NodeFieldLayout.TEXT_RIGHT_SIB_KEY] = (int) (pos - dataStart);
    pos += DeltaVarIntCodec.writeDeltaToSegment(target, pos, rightSibKey, nodeKey);

    // Field 2: leftSiblingKey (delta-varint)
    heapOffsets[NodeFieldLayout.TEXT_LEFT_SIB_KEY] = (int) (pos - dataStart);
    pos += DeltaVarIntCodec.writeDeltaToSegment(target, pos, leftSibKey, nodeKey);

    // Field 3: prevRevision (signed varint)
    heapOffsets[NodeFieldLayout.TEXT_PREV_REVISION] = (int) (pos - dataStart);
    pos += DeltaVarIntCodec.writeSignedToSegment(target, pos, prevRev);

    // Field 4: lastModRevision (signed varint)
    heapOffsets[NodeFieldLayout.TEXT_LAST_MOD_REVISION] = (int) (pos - dataStart);
    pos += DeltaVarIntCodec.writeSignedToSegment(target, pos, lastModRev);

    // Field 5: payload [isCompressed:1][length:varint][data:bytes]
    heapOffsets[NodeFieldLayout.TEXT_PAYLOAD] = (int) (pos - dataStart);
    target.set(ValueLayout.JAVA_BYTE, pos, isCompressed
        ? (byte) 1
        : (byte) 0);
    pos++;
    final byte[] val = rawValue != null
        ? rawValue
        : new byte[0];
    pos += DeltaVarIntCodec.writeSignedToSegment(target, pos, val.length);
    if (val.length > 0) {
      MemorySegment.copy(val, 0, target, ValueLayout.JAVA_BYTE, pos, val.length);
      pos += val.length;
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
  @Override
  public int serializeToHeap(final MemorySegment target, final long offset) {
    leaveRow();
    if (!metadataParsed)
      parseMetadataFields();
    if (!valueParsed)
      parseValuePayload();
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
    return NodeKind.TEXT;
  }

  @Override
  public long getNodeKey() {
    return nodeKey;
  }

  @Override
  public void setNodeKey(long nodeKey) {
    leaveRow();
    this.nodeKey = nodeKey;
  }

  // === STRUCTURAL GETTERS (dual-mode: flyweight or primitive) ===

  @Override
  public long getParentKey() {
    if (page != null) {
      return readDeltaField(NodeFieldLayout.TEXT_PARENT_KEY, nodeKey);
    }
    if (lazySource instanceof RowPage rows) {
      return rows.parentKeyOfCopy(lazyOffset, nodeKey);
    }
    return parentKey;
  }

  public void setParentKey(final long parentKey) {
    if (page != null) {
      final int fieldOff = page.get(ValueLayout.JAVA_BYTE, recordBase + 1 + NodeFieldLayout.TEXT_PARENT_KEY) & 0xFF;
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
    ownerPage.resizeRecordField(this, nodeKey, slotIndex, NodeFieldLayout.TEXT_PARENT_KEY,
        NodeFieldLayout.TEXT_FIELD_COUNT,
        (target, off) -> DeltaVarIntCodec.writeDeltaToSegment(target, off, parentKey, nodeKey));
  }

  @Override
  public boolean hasParent() {
    return getParentKey() != Fixed.NULL_NODE_KEY.getStandardProperty();
  }

  @Override
  public long getRightSiblingKey() {
    if (page != null) {
      return readDeltaField(NodeFieldLayout.TEXT_RIGHT_SIB_KEY, nodeKey);
    }
    if (lazySource instanceof RowPage rows) {
      return rows.rightSiblingKeyOfCopy(lazyOffset, nodeKey);
    }
    return rightSiblingKey;
  }

  public void setRightSiblingKey(final long key) {
    if (page != null) {
      final int fieldOff = page.get(ValueLayout.JAVA_BYTE, recordBase + 1 + NodeFieldLayout.TEXT_RIGHT_SIB_KEY) & 0xFF;
      final long absOff = dataRegionStart + fieldOff;
      final int currentWidth = DeltaVarIntCodec.readDeltaEncodedWidth(page, absOff);
      final int newWidth = DeltaVarIntCodec.computeDeltaEncodedWidth(key, nodeKey);
      if (newWidth == currentWidth) {
        DeltaVarIntCodec.writeDeltaToSegment(page, absOff, key, nodeKey);
        return;
      }
      resizeRightSiblingKey(key);
      return;
    }
    leaveRow();
    this.rightSiblingKey = key;
  }

  private void resizeRightSiblingKey(final long key) {
    ownerPage.resizeRecordField(this, nodeKey, slotIndex, NodeFieldLayout.TEXT_RIGHT_SIB_KEY,
        NodeFieldLayout.TEXT_FIELD_COUNT,
        (target, off) -> DeltaVarIntCodec.writeDeltaToSegment(target, off, key, nodeKey));
  }

  @Override
  public boolean hasRightSibling() {
    return getRightSiblingKey() != Fixed.NULL_NODE_KEY.getStandardProperty();
  }

  @Override
  public long getLeftSiblingKey() {
    if (page != null) {
      return readDeltaField(NodeFieldLayout.TEXT_LEFT_SIB_KEY, nodeKey);
    }
    if (lazySource instanceof RowPage rows) {
      return rows.leftSiblingKeyOfCopy(lazyOffset, nodeKey);
    }
    return leftSiblingKey;
  }

  public void setLeftSiblingKey(final long key) {
    if (page != null) {
      final int fieldOff = page.get(ValueLayout.JAVA_BYTE, recordBase + 1 + NodeFieldLayout.TEXT_LEFT_SIB_KEY) & 0xFF;
      final long absOff = dataRegionStart + fieldOff;
      final int currentWidth = DeltaVarIntCodec.readDeltaEncodedWidth(page, absOff);
      final int newWidth = DeltaVarIntCodec.computeDeltaEncodedWidth(key, nodeKey);
      if (newWidth == currentWidth) {
        DeltaVarIntCodec.writeDeltaToSegment(page, absOff, key, nodeKey);
        return;
      }
      resizeLeftSiblingKey(key);
      return;
    }
    leaveRow();
    this.leftSiblingKey = key;
  }

  private void resizeLeftSiblingKey(final long key) {
    ownerPage.resizeRecordField(this, nodeKey, slotIndex, NodeFieldLayout.TEXT_LEFT_SIB_KEY,
        NodeFieldLayout.TEXT_FIELD_COUNT,
        (target, off) -> DeltaVarIntCodec.writeDeltaToSegment(target, off, key, nodeKey));
  }

  @Override
  public boolean hasLeftSibling() {
    return getLeftSiblingKey() != Fixed.NULL_NODE_KEY.getStandardProperty();
  }

  // === LAZY GETTERS (dual-mode) ===

  @Override
  public int getPreviousRevisionNumber() {
    if (page != null) {
      return readSignedField(NodeFieldLayout.TEXT_PREV_REVISION);
    }
    if (lazySource instanceof RowPage rows) {
      return rows.previousRevisionOfCopy(lazyOffset);
    }
    if (!metadataParsed)
      parseMetadataFields();
    return previousRevision;
  }

  @Override
  public void setPreviousRevision(final int revision) {
    if (page != null) {
      final int fieldOff = page.get(ValueLayout.JAVA_BYTE, recordBase + 1 + NodeFieldLayout.TEXT_PREV_REVISION) & 0xFF;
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
    resizeRevisionField(NodeFieldLayout.TEXT_PREV_REVISION, revision);
  }

  @Override
  public int getLastModifiedRevisionNumber() {
    if (page != null) {
      return readSignedField(NodeFieldLayout.TEXT_LAST_MOD_REVISION);
    }
    if (lazySource instanceof RowPage rows) {
      return rows.lastModifiedRevisionOfCopy(lazyOffset);
    }
    if (!metadataParsed)
      parseMetadataFields();
    return lastModifiedRevision;
  }

  @Override
  public void setLastModifiedRevision(final int revision) {
    if (page != null) {
      final int fieldOff =
          page.get(ValueLayout.JAVA_BYTE, recordBase + 1 + NodeFieldLayout.TEXT_LAST_MOD_REVISION) & 0xFF;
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
    resizeRevisionField(NodeFieldLayout.TEXT_LAST_MOD_REVISION, revision);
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
  public byte[] getRawValue() {
    if (page != null && !valueParsed) {
      readPayloadFromPage();
    } else if (!valueParsed) {
      parseValuePayload();
    }
    if (value != null && isCompressed) {
      // Lazy decompress
      value = Compression.decompress(value);
      isCompressed = false;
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
      this.fixedValueEncoding = false;
      this.fixedValueLength = 0;
      this.fixedValueCompressed = false;
      this.isCompressed = false;
      owner.resizeRecord(this, nk, slot);
      return;
    }
    unbind();
    this.value = value;
    this.fixedValueEncoding = false;
    this.fixedValueLength = 0;
    this.fixedValueCompressed = false;
    this.isCompressed = false;
  }

  public void setLazyRawValue(Object source, long valueOffset, int valueLength, boolean compressed) {
    this.lazySource = source;
    this.lazyOffset = valueOffset;
    this.valueOffset = valueOffset;
    this.metadataParsed = true;
    this.valueParsed = false;
    this.fixedValueEncoding = true;
    this.fixedValueLength = valueLength;
    this.fixedValueCompressed = compressed;
    this.value = null;
    this.isCompressed = compressed;
  }

  public void setCompressed(boolean compressed) {
    this.isCompressed = compressed;
  }

  @Override
  public String getValue() {
    return new String(getRawValue(), Constants.DEFAULT_ENCODING);
  }

  /**
   * Returns the raw value bytes without triggering decompression. Used by the fixed-slot projector to
   * preserve the original compressed bytes.
   */
  public byte[] getRawValueWithoutDecompression() {
    if (page != null && !valueParsed) {
      readPayloadFromPage();
    } else if (!valueParsed) {
      parseValuePayload();
    }
    return value;
  }

  public boolean isCompressed() {
    if (page != null && !valueParsed) {
      readPayloadFromPage();
    }
    return isCompressed;
  }

  // === LEAF NODE METHODS (no children) ===

  @Override
  public long getFirstChildKey() {
    return Fixed.NULL_NODE_KEY.getStandardProperty();
  }

  public void setFirstChildKey(long key) {
    // No-op - text nodes can't have children
  }

  @Override
  public boolean hasFirstChild() {
    return false;
  }

  @Override
  public long getLastChildKey() {
    return Fixed.NULL_NODE_KEY.getStandardProperty();
  }

  public void setLastChildKey(long key) {
    // No-op - text nodes can't have children
  }

  @Override
  public boolean hasLastChild() {
    return false;
  }

  @Override
  public long getChildCount() {
    return 0;
  }

  public void setChildCount(long childCount) {
    // No-op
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
  public long getDescendantCount() {
    return 0;
  }

  @Override
  public void setDescendantCount(long descendantCount) {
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

  // === NON-SERIALIZED FIELD ACCESSORS ===

  @Override
  public boolean isSameItem(@Nullable Node other) {
    return other != null && other.getNodeKey() == nodeKey;
  }

  @Override
  public int getTypeKey() {
    return NamePageHash.generateHashForString("xs:untyped");
  }

  @Override
  public void setTypeKey(int typeKey) {
    // Not stored
  }

  @Override
  public void setDeweyID(SirixDeweyID id) {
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

  public void setDeweyIDBytes(byte[] deweyIDBytes) {
    this.deweyIDBytes = deweyIDBytes;
    this.sirixDeweyID = null;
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

  public LongHashFunction getHashFunction() {
    return hashFunction;
  }

  // === HASH COMPUTATION ===

  @Override
  public long computeHash(BytesOut<?> bytes) {
    if (hashFunction == null) {
      return 0L;
    }

    bytes.clear();
    bytes.writeLong(nodeKey).writeLong(getParentKey()).writeByte(NodeKind.TEXT.getId()).writeLong(getLeftSiblingKey());

    // A bound record hashes the value its page stores, without copying it to the heap first.
    if (page == null || !StoredValuePayload.appendUncompressed(page,
        dataRegionStart + (page.get(ValueLayout.JAVA_BYTE, recordBase + 1 + NodeFieldLayout.TEXT_PAYLOAD) & 0xFF),
        bytes)) {
      bytes.write(getRawValue());
    }

    return bytes.hashDirect(hashFunction);
  }

  // === LAZY PARSING ===

  /**
   * Populate this node from a BytesIn source for singleton reuse.
   */
  public void readFrom(BytesIn<?> source, long nodeKey, byte[] deweyId, LongHashFunction hashFunction,
      ResourceConfiguration config) {
    // Unbind flyweight -- ensures getters use Java fields, not stale page reference
    this.page = null;
    this.nodeKey = nodeKey;
    this.hashFunction = hashFunction;
    this.deweyIDBytes = deweyId;
    this.sirixDeweyID = null;

    // IMMEDIATE: Structural fields
    this.parentKey = DeltaVarIntCodec.decodeDelta(source, nodeKey);
    this.rightSiblingKey = DeltaVarIntCodec.decodeDelta(source, nodeKey);
    this.leftSiblingKey = DeltaVarIntCodec.decodeDelta(source, nodeKey);

    // LAZY: Store offset for deferred parsing
    this.lazySource = source.getSource();
    this.lazyOffset = source.position();
    this.metadataParsed = false;
    this.valueParsed = false;
    this.valueOffset = 0;
    this.fixedValueEncoding = false;
    this.fixedValueLength = 0;
    this.fixedValueCompressed = false;

    // Initialize lazy fields
    this.previousRevision = 0;
    this.lastModifiedRevision = 0;
    this.value = null;
    this.isCompressed = false;
  }

  private void parseMetadataFields() {
    if (metadataParsed) {
      return;
    }

    if (page != null) {
      // When bound to a page, metadata is read directly from MemorySegment via getters
      metadataParsed = true;
      return;
    }

    if (lazySource == null) {
      metadataParsed = true;
      return;
    }

    if (lazySource instanceof RowRecord rowRecord) {
      readRowRevisions(rowRecord.at(nodeKey));
      return;
    }

    BytesIn<?> bytesIn = createBytesIn(lazyOffset);

    this.previousRevision = DeltaVarIntCodec.decodeSigned(bytesIn);
    this.lastModifiedRevision = DeltaVarIntCodec.decodeSigned(bytesIn);
    this.valueOffset = bytesIn.position();
    this.metadataParsed = true;
  }

  private void parseValuePayload() {
    if (valueParsed) {
      return;
    }

    if (page != null) {
      readPayloadFromPage();
      return;
    }

    if (lazySource instanceof RowPage rows) {
      value = rows.textOfCopy(lazyOffset, nodeKey);
      valueParsed = true;
      return;
    }
    if (lazySource instanceof RowRecord rowRecord) {
      readRowValue(rowRecord.at(nodeKey));
      return;
    }

    if (!metadataParsed) {
      parseMetadataFields();
    }

    if (lazySource == null) {
      valueParsed = true;
      return;
    }

    if (fixedValueEncoding) {
      BytesIn<?> bytesIn = createBytesIn(valueOffset);
      this.isCompressed = fixedValueCompressed;
      this.value = new byte[fixedValueLength];
      if (fixedValueLength > 0) {
        bytesIn.read(this.value, 0, fixedValueLength);
      }
      this.valueParsed = true;
      return;
    }

    BytesIn<?> bytesIn = createBytesIn(valueOffset);

    this.isCompressed = bytesIn.readBoolean();
    int length = DeltaVarIntCodec.decodeSigned(bytesIn);
    this.value = new byte[length];
    bytesIn.read(this.value);
    this.valueParsed = true;
  }

  private BytesIn<?> createBytesIn(long offset) {
    if (lazySource instanceof MemorySegment segment) {
      var bytesIn = new MemorySegmentBytesIn(segment);
      bytesIn.position(offset);
      return bytesIn;
    } else if (lazySource instanceof byte[] bytes) {
      var bytesIn = new ByteArrayBytesIn(bytes);
      bytesIn.position(offset);
      return bytesIn;
    } else {
      throw new IllegalStateException("Unknown lazy source type: " + lazySource.getClass());
    }
  }

  /**
   * Create a deep copy snapshot of this node. Forces parsing of all lazy fields since snapshot must
   * be independent.
   */
  public TextNode toSnapshot() {
    if (page != null) {
      // Bound mode: read all fields from page
      if (!valueParsed) {
        readPayloadFromPage();
      }
      return new TextNode(nodeKey, readDeltaField(NodeFieldLayout.TEXT_PARENT_KEY, nodeKey),
          readSignedField(NodeFieldLayout.TEXT_PREV_REVISION), readSignedField(NodeFieldLayout.TEXT_LAST_MOD_REVISION),
          readDeltaField(NodeFieldLayout.TEXT_RIGHT_SIB_KEY, nodeKey),
          readDeltaField(NodeFieldLayout.TEXT_LEFT_SIB_KEY, nodeKey), 0L, value != null
              ? value.clone()
              : null,
          isCompressed, hashFunction, getDeweyIDAsBytes() != null
              ? getDeweyIDAsBytes().clone()
              : null);
    }
    leaveRow();
    // Force parse all lazy fields for snapshot (must be complete and independent)
    if (!metadataParsed) {
      parseMetadataFields();
    }
    if (!valueParsed) {
      parseValuePayload();
    }
    return new TextNode(nodeKey, parentKey, previousRevision, lastModifiedRevision, rightSiblingKey, leftSiblingKey, 0L,
        value != null
            ? value.clone()
            : null,
        isCompressed, hashFunction, getDeweyIDAsBytes() != null
            ? getDeweyIDAsBytes().clone()
            : null);
  }

  @Override
  public VisitResult acceptVisitor(XmlNodeVisitor visitor) {
    return visitor.visit(ImmutableText.of(this));
  }

  @Override
  public int hashCode() {
    return Objects.hash(nodeKey, getParentKey(), getValue());
  }

  @Override
  public boolean equals(@Nullable Object obj) {
    if (obj instanceof TextNode other) {
      return nodeKey == other.nodeKey && getParentKey() == other.getParentKey()
          && java.util.Arrays.equals(getRawValue(), other.getRawValue());
    }
    return false;
  }

  @Override
  public String toString() {
    return ToStringHelper.of(this)
                         .add("nodeKey", nodeKey)
                         .add("parentKey", getParentKey())
                         .add("rightSiblingKey", getRightSiblingKey())
                         .add("leftSiblingKey", getLeftSiblingKey())
                         .add("value", getValue())
                         .add("compressed", isCompressed)
                         .toString();
  }
}
