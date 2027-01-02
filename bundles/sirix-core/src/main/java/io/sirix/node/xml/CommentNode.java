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
import io.sirix.node.immutable.xml.ImmutableComment;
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
 * Comment node implementation using primitive fields.
 *
 * <p>
 * Uses primitive fields for efficient storage. Supports LeanStore-style flyweight binding for
 * zero-copy reads from slotted page MemorySegment.
 * </p>
 *
 * @author Johannes Lichtenberger
 */
public final class CommentNode extends AbstractFlyweightNode
    implements StructNode, ValueNode, ImmutableXmlNode, FlyweightNode {

  // === IMMEDIATE STRUCTURAL FIELDS ===
  private long nodeKey;
  private long parentKey;
  private long rightSiblingKey;
  private long leftSiblingKey;

  // === METADATA FIELDS ===
  private int previousRevision;
  private int lastModifiedRevision;

  // === VALUE FIELD ===
  private byte[] value;
  private boolean isCompressed;
  private Object lazyValueSource;
  private long lazyValueOffset;
  private int lazyValueLength;
  private boolean lazyValueCompressed;
  private boolean valueParsed = true;

  // === NON-SERIALIZED FIELDS ===
  private LongHashFunction hashFunction;
  private SirixDeweyID sirixDeweyID;
  private byte[] deweyIDBytes;

  // ==================== FLYWEIGHT BINDING (LeanStore page-direct access) ====================
  private MemorySegment page;
  private long recordBase;
  private long dataRegionStart;
  private int slotIndex;
  private boolean writeSingleton;
  private KeyValueLeafPage ownerPage;
  private static final int FIELD_COUNT = NodeFieldLayout.COMMENT_FIELD_COUNT;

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
  public CommentNode(long nodeKey, LongHashFunction hashFunction) {
    this.nodeKey = nodeKey;
    this.hashFunction = hashFunction;
  }

  /**
   * Primary constructor with all primitive fields.
   */
  public CommentNode(long nodeKey, long parentKey, int previousRevision, int lastModifiedRevision, long rightSiblingKey,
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
  }

  /**
   * Constructor with SirixDeweyID instead of byte array.
   */
  public CommentNode(long nodeKey, long parentKey, int previousRevision, int lastModifiedRevision, long rightSiblingKey,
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
  }

  // ==================== FLYWEIGHT BIND/UNBIND ====================

  @Override
  public void bind(final MemorySegment page, final long recordBase, final long nodeKey, final int slotIndex) {
    this.page = page;
    this.recordBase = recordBase;
    this.nodeKey = nodeKey;
    this.slotIndex = slotIndex;
    this.dataRegionStart = recordBase + 1 + FIELD_COUNT;
    this.valueParsed = false; // Payload still needs lazy parsing from page
    this.lazyValueSource = null;
  }

  @Override
  public void unbind() {
    if (page == null) {
      leaveRow();
      return;
    }
    final long nk = this.nodeKey;
    this.parentKey = readDeltaField(NodeFieldLayout.COMMENT_PARENT_KEY, nk);
    this.rightSiblingKey = readDeltaField(NodeFieldLayout.COMMENT_RIGHT_SIB_KEY, nk);
    this.leftSiblingKey = readDeltaField(NodeFieldLayout.COMMENT_LEFT_SIB_KEY, nk);
    this.previousRevision = readSignedField(NodeFieldLayout.COMMENT_PREV_REVISION);
    this.lastModifiedRevision = readSignedField(NodeFieldLayout.COMMENT_LAST_MOD_REVISION);
    // No hash to read back: a comment has none stored and derives it from its present fields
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
    if (lazyValueSource instanceof RowPage) {
      lazyValueSource = null;
    }
  }

  @Override
  public void bindRow(final RowRecord rowRecord) {
    page = null;
    ownerPage = null;
    nodeKey = rowRecord.nodeKey();
    parentKey = rowRecord.parentKey();
    rightSiblingKey = rowRecord.rightSiblingKey();
    leftSiblingKey = rowRecord.leftSiblingKey();
    final long revisions = rowRecord.revisions();
    previousRevision = (int) revisions;
    lastModifiedRevision = (int) (revisions >>> Integer.SIZE);
    isCompressed = false;
    valueParsed = false;
    lazyValueSource = rowRecord;
  }

  @Override
  public void referToRow(final RowRecord rowRecord) {
    page = null;
    ownerPage = null;
    nodeKey = rowRecord.nodeKey();
    isCompressed = false;
    valueParsed = false;
    lazyValueSource = rowRecord.page();
    lazyValueOffset = rowRecord.run();
  }

  /** Read all that a copy of a record of a row page has left there. It does not refer to the page after that. */
  private void leaveRow() {
    if (lazyValueSource instanceof RowPage rows) {
      readRestOfRow(rows);
    }
  }

  private void readRestOfRow(final RowPage rows) {
    if (deweyIDBytes == RowPage.LABEL_OF_COPY) {
      deweyIDBytes = rows.labelOfCopy(lazyValueOffset, nodeKey);
    }
    final long run = lazyValueOffset;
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
    parseLazyValue();
    lazyValueSource = null;
  }

  @Override
  public void copyRow(final RowRecord rowRecord) {
    bindRow(rowRecord);
    parseLazyValue();
  }

  @Override
  public boolean isBound() {
    return page != null || lazyValueSource instanceof RowPage;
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
    final int payloadFieldOff =
        page.get(ValueLayout.JAVA_BYTE, recordBase + 1 + NodeFieldLayout.COMMENT_PAYLOAD) & 0xFF;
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
   * Encode a CommentNode record directly to a MemorySegment from parameter values. Static -- reads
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
    target.set(ValueLayout.JAVA_BYTE, pos, NodeKind.COMMENT.getId());
    pos++;

    // Reserve space for offset table
    final long offsetTableStart = pos;
    pos += FIELD_COUNT;

    // Data region start
    final long dataStart = pos;

    // Field 0: parentKey (delta-varint)
    heapOffsets[NodeFieldLayout.COMMENT_PARENT_KEY] = (int) (pos - dataStart);
    pos += DeltaVarIntCodec.writeDeltaToSegment(target, pos, parentKey, nodeKey);

    // Field 1: rightSiblingKey (delta-varint)
    heapOffsets[NodeFieldLayout.COMMENT_RIGHT_SIB_KEY] = (int) (pos - dataStart);
    pos += DeltaVarIntCodec.writeDeltaToSegment(target, pos, rightSibKey, nodeKey);

    // Field 2: leftSiblingKey (delta-varint)
    heapOffsets[NodeFieldLayout.COMMENT_LEFT_SIB_KEY] = (int) (pos - dataStart);
    pos += DeltaVarIntCodec.writeDeltaToSegment(target, pos, leftSibKey, nodeKey);

    // Field 3: prevRevision (signed varint)
    heapOffsets[NodeFieldLayout.COMMENT_PREV_REVISION] = (int) (pos - dataStart);
    pos += DeltaVarIntCodec.writeSignedToSegment(target, pos, prevRev);

    // Field 4: lastModRevision (signed varint)
    heapOffsets[NodeFieldLayout.COMMENT_LAST_MOD_REVISION] = (int) (pos - dataStart);
    pos += DeltaVarIntCodec.writeSignedToSegment(target, pos, lastModRev);

    // Field 5: payload [isCompressed:1][length:varint][data:bytes]
    heapOffsets[NodeFieldLayout.COMMENT_PAYLOAD] = (int) (pos - dataStart);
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
    if (!valueParsed)
      parseLazyValue();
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
    return NodeKind.COMMENT;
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

  @Override
  public long getParentKey() {
    if (page != null) {
      return readDeltaField(NodeFieldLayout.COMMENT_PARENT_KEY, nodeKey);
    }
    if (lazyValueSource instanceof RowPage rows) {
      return rows.parentKeyOfCopy(lazyValueOffset, nodeKey);
    }
    return parentKey;
  }

  public void setParentKey(final long parentKey) {
    if (page != null) {
      final int fieldOff = page.get(ValueLayout.JAVA_BYTE, recordBase + 1 + NodeFieldLayout.COMMENT_PARENT_KEY) & 0xFF;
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
    ownerPage.resizeRecordField(this, nodeKey, slotIndex, NodeFieldLayout.COMMENT_PARENT_KEY,
        NodeFieldLayout.COMMENT_FIELD_COUNT,
        (target, off) -> DeltaVarIntCodec.writeDeltaToSegment(target, off, parentKey, nodeKey));
  }

  @Override
  public boolean hasParent() {
    return getParentKey() != Fixed.NULL_NODE_KEY.getStandardProperty();
  }

  @Override
  public long getRightSiblingKey() {
    if (page != null) {
      return readDeltaField(NodeFieldLayout.COMMENT_RIGHT_SIB_KEY, nodeKey);
    }
    if (lazyValueSource instanceof RowPage rows) {
      return rows.rightSiblingKeyOfCopy(lazyValueOffset, nodeKey);
    }
    return rightSiblingKey;
  }

  public void setRightSiblingKey(final long key) {
    if (page != null) {
      final int fieldOff =
          page.get(ValueLayout.JAVA_BYTE, recordBase + 1 + NodeFieldLayout.COMMENT_RIGHT_SIB_KEY) & 0xFF;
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
    ownerPage.resizeRecordField(this, nodeKey, slotIndex, NodeFieldLayout.COMMENT_RIGHT_SIB_KEY,
        NodeFieldLayout.COMMENT_FIELD_COUNT,
        (target, off) -> DeltaVarIntCodec.writeDeltaToSegment(target, off, key, nodeKey));
  }

  @Override
  public boolean hasRightSibling() {
    return getRightSiblingKey() != Fixed.NULL_NODE_KEY.getStandardProperty();
  }

  @Override
  public long getLeftSiblingKey() {
    if (page != null) {
      return readDeltaField(NodeFieldLayout.COMMENT_LEFT_SIB_KEY, nodeKey);
    }
    if (lazyValueSource instanceof RowPage rows) {
      return rows.leftSiblingKeyOfCopy(lazyValueOffset, nodeKey);
    }
    return leftSiblingKey;
  }

  public void setLeftSiblingKey(final long key) {
    if (page != null) {
      final int fieldOff =
          page.get(ValueLayout.JAVA_BYTE, recordBase + 1 + NodeFieldLayout.COMMENT_LEFT_SIB_KEY) & 0xFF;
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
    ownerPage.resizeRecordField(this, nodeKey, slotIndex, NodeFieldLayout.COMMENT_LEFT_SIB_KEY,
        NodeFieldLayout.COMMENT_FIELD_COUNT,
        (target, off) -> DeltaVarIntCodec.writeDeltaToSegment(target, off, key, nodeKey));
  }

  @Override
  public boolean hasLeftSibling() {
    return getLeftSiblingKey() != Fixed.NULL_NODE_KEY.getStandardProperty();
  }

  @Override
  public int getPreviousRevisionNumber() {
    if (page != null) {
      return readSignedField(NodeFieldLayout.COMMENT_PREV_REVISION);
    }
    if (lazyValueSource instanceof RowPage rows) {
      return rows.previousRevisionOfCopy(lazyValueOffset);
    }
    return previousRevision;
  }

  @Override
  public void setPreviousRevision(final int revision) {
    if (page != null) {
      final int fieldOff =
          page.get(ValueLayout.JAVA_BYTE, recordBase + 1 + NodeFieldLayout.COMMENT_PREV_REVISION) & 0xFF;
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
    resizeRevisionField(NodeFieldLayout.COMMENT_PREV_REVISION, revision);
  }

  @Override
  public int getLastModifiedRevisionNumber() {
    if (page != null) {
      return readSignedField(NodeFieldLayout.COMMENT_LAST_MOD_REVISION);
    }
    if (lazyValueSource instanceof RowPage rows) {
      return rows.lastModifiedRevisionOfCopy(lazyValueOffset);
    }
    return lastModifiedRevision;
  }

  @Override
  public void setLastModifiedRevision(final int revision) {
    if (page != null) {
      final int fieldOff =
          page.get(ValueLayout.JAVA_BYTE, recordBase + 1 + NodeFieldLayout.COMMENT_LAST_MOD_REVISION) & 0xFF;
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
    resizeRevisionField(NodeFieldLayout.COMMENT_LAST_MOD_REVISION, revision);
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
      parseLazyValue();
    }
    if (value != null && isCompressed) {
      value = Compression.decompress(value);
      isCompressed = false;
    }
    return value;
  }

  @Override
  public void setRawValue(byte[] value) {
    final var owner = this.ownerPage;
    if (owner != null) {
      final long nk = this.nodeKey;
      final int slot = this.slotIndex;
      unbind();
      this.value = value;
      this.valueParsed = true;
      this.lazyValueSource = null;
      this.lazyValueOffset = 0L;
      this.lazyValueLength = 0;
      this.lazyValueCompressed = false;
      this.isCompressed = false;
      owner.resizeRecord(this, nk, slot);
      return;
    }
    unbind();
    this.value = value;
    this.valueParsed = true;
    this.lazyValueSource = null;
    this.lazyValueOffset = 0L;
    this.lazyValueLength = 0;
    this.lazyValueCompressed = false;
    this.isCompressed = false;
  }

  public void setLazyRawValue(Object source, long valueOffset, int valueLength, boolean compressed) {
    this.lazyValueSource = source;
    this.lazyValueOffset = valueOffset;
    this.lazyValueLength = valueLength;
    this.lazyValueCompressed = compressed;
    this.value = null;
    this.valueParsed = false;
    this.isCompressed = compressed;
  }

  public void setCompressed(boolean compressed) {
    this.isCompressed = compressed;
  }

  @Override
  public String getValue() {
    return new String(getRawValue(), Constants.DEFAULT_ENCODING);
  }

  // === LEAF NODE METHODS ===

  @Override
  public long getFirstChildKey() {
    return Fixed.NULL_NODE_KEY.getStandardProperty();
  }

  public void setFirstChildKey(long key) {
    // No-op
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
    // No-op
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
      deweyIDBytes = lazyValueSource instanceof RowPage rows
          ? rows.labelOfCopy(lazyValueOffset, nodeKey)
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

    this.parentKey = DeltaVarIntCodec.decodeDelta(source, nodeKey);
    this.rightSiblingKey = DeltaVarIntCodec.decodeDelta(source, nodeKey);
    this.leftSiblingKey = DeltaVarIntCodec.decodeDelta(source, nodeKey);
    this.previousRevision = DeltaVarIntCodec.decodeSigned(source);
    this.lastModifiedRevision = DeltaVarIntCodec.decodeSigned(source);

    final boolean compressed = source.readByte() == (byte) 1;
    final int valueLength = DeltaVarIntCodec.decodeSigned(source);
    final long valueOffset = source.position();
    setLazyRawValue(source.getSource(), valueOffset, valueLength, compressed);
    source.position(valueOffset + valueLength);

  }

  private void parseLazyValue() {
    if (valueParsed) {
      return;
    }

    if (lazyValueSource == null) {
      valueParsed = true;
      return;
    }

    if (lazyValueSource instanceof RowPage rows) {
      value = rows.textOfCopy(lazyValueOffset, nodeKey);
      valueParsed = true;
      return;
    }
    if (lazyValueSource instanceof RowRecord rowRecord) {
      value = rowRecord.at(nodeKey).text();
      valueParsed = true;
      lazyValueSource = null;
      return;
    }

    final BytesIn<?> bytesIn = createBytesIn(lazyValueSource, lazyValueOffset);
    final byte[] parsedValue = new byte[lazyValueLength];
    if (lazyValueLength > 0) {
      bytesIn.read(parsedValue, 0, lazyValueLength);
    }
    value = parsedValue;
    isCompressed = lazyValueCompressed;
    valueParsed = true;
    lazyValueSource = null;
  }

  private static BytesIn<?> createBytesIn(Object source, long offset) {
    if (source instanceof MemorySegment segment) {
      final var bytesIn = new MemorySegmentBytesIn(segment);
      bytesIn.position(offset);
      return bytesIn;
    }
    if (source instanceof byte[] bytes) {
      final var bytesIn = new ByteArrayBytesIn(bytes);
      bytesIn.position(offset);
      return bytesIn;
    }
    throw new IllegalStateException("Unknown lazy source type: " + source.getClass());
  }

  /**
   * Returns the raw value bytes without triggering decompression. Used by the fixed-slot projector to
   * preserve the original compressed bytes.
   */
  public byte[] getRawValueWithoutDecompression() {
    if (page != null && !valueParsed) {
      readPayloadFromPage();
    } else if (!valueParsed) {
      parseLazyValue();
    }
    return value;
  }

  public boolean isCompressed() {
    if (page != null && !valueParsed) {
      readPayloadFromPage();
    }
    return isCompressed;
  }

  /**
   * Create a deep copy snapshot of this node. Forces parsing of all lazy fields since snapshot must
   * be independent.
   */
  public CommentNode toSnapshot() {
    if (page != null) {
      // Bound mode: read all fields from page
      if (!valueParsed) {
        readPayloadFromPage();
      }
      return new CommentNode(nodeKey, readDeltaField(NodeFieldLayout.COMMENT_PARENT_KEY, nodeKey),
          readSignedField(NodeFieldLayout.COMMENT_PREV_REVISION),
          readSignedField(NodeFieldLayout.COMMENT_LAST_MOD_REVISION),
          readDeltaField(NodeFieldLayout.COMMENT_RIGHT_SIB_KEY, nodeKey),
          readDeltaField(NodeFieldLayout.COMMENT_LEFT_SIB_KEY, nodeKey), 0L, value != null
              ? value.clone()
              : null,
          isCompressed, hashFunction, getDeweyIDAsBytes() != null
              ? getDeweyIDAsBytes().clone()
              : null);
    }
    leaveRow();
    // Force parse lazy value for snapshot (must be complete and independent)
    if (!valueParsed) {
      parseLazyValue();
    }
    return new CommentNode(nodeKey, parentKey, previousRevision, lastModifiedRevision, rightSiblingKey, leftSiblingKey,
        0L, value != null
            ? value.clone()
            : null,
        isCompressed, hashFunction, getDeweyIDAsBytes() != null
            ? getDeweyIDAsBytes().clone()
            : null);
  }

  @Override
  public long computeHash(BytesOut<?> bytes) {
    if (hashFunction == null) {
      return 0L;
    }

    bytes.clear();
    bytes.writeLong(nodeKey)
         .writeLong(getParentKey())
         .writeByte(NodeKind.COMMENT.getId())
         .writeLong(getLeftSiblingKey());

    // A bound record hashes the value its page stores, without copying it to the heap first.
    if (page == null || !StoredValuePayload.appendUncompressed(page,
        dataRegionStart + (page.get(ValueLayout.JAVA_BYTE, recordBase + 1 + NodeFieldLayout.COMMENT_PAYLOAD) & 0xFF),
        bytes)) {
      bytes.write(getRawValue());
    }

    return bytes.hashDirect(hashFunction);
  }

  @Override
  public VisitResult acceptVisitor(XmlNodeVisitor visitor) {
    return visitor.visit(ImmutableComment.of(this));
  }

  @Override
  public int hashCode() {
    return Objects.hash(nodeKey, getParentKey(), getValue());
  }

  @Override
  public boolean equals(@Nullable Object obj) {
    if (obj instanceof CommentNode other) {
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
