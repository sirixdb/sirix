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
import io.sirix.node.DescendantCountCodec;
import io.sirix.page.row.RowPage;
import io.sirix.page.row.RowRecord;
import io.sirix.page.row.ShapeEntry;
import io.sirix.utils.ToStringHelper;
import java.util.Objects;
import io.brackit.query.atomic.QNm;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.visitor.VisitResult;
import io.sirix.api.visitor.XmlNodeVisitor;
import io.sirix.node.ByteArrayBytesIn;
import io.sirix.node.BytesIn;
import io.sirix.node.BytesOut;
import io.sirix.node.DeltaVarIntCodec;
import io.sirix.node.MemorySegmentBytesIn;
import io.sirix.node.NodeKind;
import io.sirix.node.SirixDeweyID;
import io.sirix.node.immutable.xml.ImmutableElement;
import io.sirix.node.interfaces.CountedFlyweightNode;
import io.sirix.node.interfaces.FlyweightNode;
import io.sirix.node.interfaces.NameNode;
import io.sirix.node.interfaces.Node;
import io.sirix.node.interfaces.StructNode;
import io.sirix.node.interfaces.immutable.ImmutableXmlNode;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.NodeFieldLayout;
import io.sirix.settings.Fixed;
import io.sirix.utils.NamePageHash;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import it.unimi.dsi.fastutil.longs.LongList;
import net.openhft.hashing.LongHashFunction;
import org.jspecify.annotations.Nullable;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.util.Collections;
import java.util.List;

/**
 * Node representing an XML element.
 *
 * <p>
 * Uses primitive fields for efficient storage with delta+varint encoding. Implements FlyweightNode
 * for LeanStore-style zero-copy page-direct access.
 * </p>
 *
 * @author Johannes Lichtenberger
 */
public final class ElementNode extends AbstractFlyweightNode
    implements StructNode, NameNode, ImmutableXmlNode, CountedFlyweightNode {

  // === IMMEDIATE STRUCTURAL FIELDS ===
  private long nodeKey;
  private long parentKey;
  private long rightSiblingKey;
  private long leftSiblingKey;
  private long firstChildKey;
  private long lastChildKey;

  // === NAME FIELDS ===
  private long pathNodeKey;
  private int prefixKey;
  private int localNameKey;
  private int uriKey;

  // === METADATA FIELDS ===
  private int previousRevision;
  private int lastModifiedRevision;
  private long childCount;
  private long descendantCount;
  private long hash;

  // === NON-SERIALIZED FIELDS ===
  private LongHashFunction hashFunction;
  private SirixDeweyID sirixDeweyID;
  private byte[] deweyIDBytes;
  private LongList attributeKeys;
  private LongList namespaceKeys;
  private QNm qNm;

  // Lazy parsing state
  private Object lazySource;
  private long lazyOffset;
  private boolean lazyFieldsParsed;
  private boolean hasHash;

  /** Whether the lazily parsed codec image carries the count field (FMT-501). */
  private boolean hasDescendantCount;
  private boolean storeChildCount;

  // ==================== FLYWEIGHT BINDING ====================

  /** Page MemorySegment when bound (null = primitive mode). */
  private MemorySegment page;

  /** Absolute byte offset of this record in the page (after HEAP_START + heapOffset). */
  private long recordBase;

  /** Absolute byte offset where the data region starts (recordBase + 1 + FIELD_COUNT). */
  private long dataRegionStart;

  /** Slot index in the page directory (for re-serialization). */
  private int slotIndex;

  /** True if this node is a factory-managed write singleton (must not be stored in records[]). */
  private boolean writeSingleton;

  /** Owning page for resize-in-place on varint width changes. */
  private KeyValueLeafPage ownerPage;

  /** Whether the payload (attributeKeys, namespaceKeys) has been parsed from page memory. */
  private boolean payloadParsed;

  private static final int FIELD_COUNT = NodeFieldLayout.ELEMENT_FIELD_COUNT;

  /**
   * Constructor for flyweight binding. All fields except nodeKey and hashFunction will be read from
   * page memory after bind().
   *
   * @param nodeKey the node key
   * @param hashFunction the hash function from resource config
   */
  public ElementNode(long nodeKey, LongHashFunction hashFunction) {
    this.nodeKey = nodeKey;
    this.hashFunction = hashFunction;
    // attributeKeys/namespaceKeys stay null until the payload is parsed lazily —
    // most reads never touch them.
  }

  /**
   * Primary constructor with all primitive fields. Used by deserialization
   * (NodeKind.ELEMENT.deserialize).
   */
  public ElementNode(long nodeKey, long parentKey, int previousRevision, int lastModifiedRevision, long rightSiblingKey,
      long leftSiblingKey, long firstChildKey, long lastChildKey, long childCount, long descendantCount, long hash,
      long pathNodeKey, int prefixKey, int localNameKey, int uriKey, LongHashFunction hashFunction, byte[] deweyID,
      LongList attributeKeys, LongList namespaceKeys, QNm qNm) {
    this.nodeKey = nodeKey;
    this.parentKey = parentKey;
    this.previousRevision = previousRevision;
    this.lastModifiedRevision = lastModifiedRevision;
    this.rightSiblingKey = rightSiblingKey;
    this.leftSiblingKey = leftSiblingKey;
    this.firstChildKey = firstChildKey;
    this.lastChildKey = lastChildKey;
    this.childCount = childCount;
    this.descendantCount = descendantCount;
    this.hash = hash;
    this.pathNodeKey = pathNodeKey;
    this.prefixKey = prefixKey;
    this.localNameKey = localNameKey;
    this.uriKey = uriKey;
    this.hashFunction = hashFunction;
    this.deweyIDBytes = deweyID;
    this.attributeKeys = attributeKeys != null
        ? attributeKeys
        : new LongArrayList();
    this.namespaceKeys = namespaceKeys != null
        ? namespaceKeys
        : new LongArrayList();
    this.qNm = qNm;
    this.lazyFieldsParsed = true;
  }

  /**
   * Constructor with SirixDeweyID instead of byte array.
   */
  public ElementNode(long nodeKey, long parentKey, int previousRevision, int lastModifiedRevision, long rightSiblingKey,
      long leftSiblingKey, long firstChildKey, long lastChildKey, long childCount, long descendantCount, long hash,
      long pathNodeKey, int prefixKey, int localNameKey, int uriKey, LongHashFunction hashFunction,
      SirixDeweyID deweyID, LongList attributeKeys, LongList namespaceKeys, QNm qNm) {
    this.nodeKey = nodeKey;
    this.parentKey = parentKey;
    this.previousRevision = previousRevision;
    this.lastModifiedRevision = lastModifiedRevision;
    this.rightSiblingKey = rightSiblingKey;
    this.leftSiblingKey = leftSiblingKey;
    this.firstChildKey = firstChildKey;
    this.lastChildKey = lastChildKey;
    this.childCount = childCount;
    this.descendantCount = descendantCount;
    this.hash = hash;
    this.pathNodeKey = pathNodeKey;
    this.prefixKey = prefixKey;
    this.localNameKey = localNameKey;
    this.uriKey = uriKey;
    this.hashFunction = hashFunction;
    this.sirixDeweyID = deweyID;
    this.attributeKeys = attributeKeys != null
        ? attributeKeys
        : new LongArrayList();
    this.namespaceKeys = namespaceKeys != null
        ? namespaceKeys
        : new LongArrayList();
    this.qNm = qNm;
    this.lazyFieldsParsed = true;
  }

  // ==================== FLYWEIGHT BIND/UNBIND ====================

  /**
   * Bind this node as a flyweight to a page MemorySegment. When bound, getters/setters read/write
   * directly to page memory via the offset table. Attribute and namespace keys are parsed lazily from
   * the payload region on first access — plain structural navigation never needs them.
   *
   * @param page the page MemorySegment
   * @param recordBase absolute byte offset of this record in the page
   * @param nodeKey the node key (for delta decoding)
   * @param slotIndex the slot index in the page directory
   */
  @Override
  public void bind(final MemorySegment page, final long recordBase, final long nodeKey, final int slotIndex) {
    this.page = page;
    this.recordBase = recordBase;
    this.nodeKey = nodeKey;
    this.slotIndex = slotIndex;
    this.dataRegionStart = recordBase + 1 + FIELD_COUNT;
    this.lazyFieldsParsed = true; // No lazy state when bound
    this.lazySource = null;
    this.payloadParsed = false;
  }

  /**
   * Unbind from page memory and materialize all fields into Java primitives. After unbind, the node
   * operates in primitive mode.
   */
  @Override
  public void unbind() {
    if (page == null) {
      leaveRow();
      return;
    }
    // Materialize all fields from page to Java primitives
    final long nk = this.nodeKey;
    this.parentKey = readDeltaField(NodeFieldLayout.ELEM_PARENT_KEY, nk);
    this.rightSiblingKey = readDeltaField(NodeFieldLayout.ELEM_RIGHT_SIB_KEY, nk);
    this.leftSiblingKey = readDeltaField(NodeFieldLayout.ELEM_LEFT_SIB_KEY, nk);
    this.firstChildKey = readDeltaField(NodeFieldLayout.ELEM_FIRST_CHILD_KEY, nk);
    this.lastChildKey = readDeltaField(NodeFieldLayout.ELEM_LAST_CHILD_KEY, nk);
    this.pathNodeKey = readDeltaField(NodeFieldLayout.ELEM_PATH_NODE_KEY, nk);
    this.prefixKey = readSignedField(NodeFieldLayout.ELEM_PREFIX_KEY);
    this.localNameKey = readSignedField(NodeFieldLayout.ELEM_LOCAL_NAME_KEY);
    this.uriKey = readSignedField(NodeFieldLayout.ELEM_URI_KEY);
    this.previousRevision = readSignedField(NodeFieldLayout.ELEM_PREV_REVISION);
    this.lastModifiedRevision = readSignedField(NodeFieldLayout.ELEM_LAST_MOD_REVISION);
    this.hash = readLongField(NodeFieldLayout.ELEM_HASH);
    this.childCount = readSignedLongField(NodeFieldLayout.ELEM_CHILD_COUNT);
    this.descendantCount = readDescendantCountField();
    // Parse payload (attributeKeys, namespaceKeys) if not already parsed
    ensurePayloadParsed();
    this.ownerPage = null;
    this.page = null;
  }

  @Override
  public void clearBinding() {
    if (lazySource instanceof RowPage) {
      lazySource = null;
    }
    this.ownerPage = null;
    this.page = null;
  }

  @Override
  public void bindRow(final RowRecord rowRecord) {
    readRowLinks(rowRecord);
    lazyFieldsParsed = false;
    lazySource = rowRecord;
  }

  @Override
  public void referToRow(final RowRecord rowRecord) {
    page = null;
    ownerPage = null;
    nodeKey = rowRecord.nodeKey();
    lazyFieldsParsed = false; // the keys of its attributes and namespaces, for which it needs lists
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
      firstChildKey = rows.firstChildKey(links, run, key);
      lastChildKey = rows.lastChildKey(links, run, key);
      pathNodeKey = ShapeEntry.pathNodeKey(rows.headAt(entry));
      localNameKey = ShapeEntry.nameKey(names);
      prefixKey = rows.prefixKeyAt(entry);
      uriKey = rows.uriKeyAt(entry);
      final long counts = rows.countsAt(entry);
      childCount = rows.childCount(counts, run, key);
      descendantCount = rows.descendantCount(counts, run, key);
      hash = rows.hash(links, run);
      final long revisions = rows.revisions(run, rows.lanesAt(run));
      previousRevision = (int) revisions;
      lastModifiedRevision = (int) (revisions >>> Integer.SIZE);
      rows.requireOpenAfterCopy();
    } catch (final RuntimeException thrown) {
      throw rows.failureOfCopy(thrown);
    }
    parseLazyFields(); // the keys of its attributes and namespaces
    lazySource = null;
  }

  @Override
  public void copyRow(final RowRecord rowRecord) {
    readRowLinks(rowRecord);
    readRowFields(rowRecord);
    lazySource = null;
  }

  private void readRowLinks(final RowRecord rowRecord) {
    page = null;
    ownerPage = null;
    nodeKey = rowRecord.nodeKey();
    parentKey = rowRecord.parentKey();
    rightSiblingKey = rowRecord.rightSiblingKey();
    leftSiblingKey = rowRecord.leftSiblingKey();
    firstChildKey = rowRecord.firstChildKey();
    lastChildKey = rowRecord.lastChildKey();
    pathNodeKey = rowRecord.pathNodeKey();
    prefixKey = rowRecord.prefixKey();
    localNameKey = rowRecord.nameKey();
    uriKey = rowRecord.uriKey();
  }

  private void readRowCounts(final RowRecord rowRecord) {
    final long revisions = rowRecord.revisions();
    previousRevision = (int) revisions;
    lastModifiedRevision = (int) (revisions >>> Integer.SIZE);
    childCount = rowRecord.childCount();
    descendantCount = rowRecord.descendantCount();
    hash = rowRecord.hash();
  }

  /** Everything of a record of a row page that is read later. */
  private void readRowFields(final RowRecord rowRecord) {
    readRowCounts(rowRecord);
    final int attributes = rowRecord.attributeCount();
    attributeKeys = emptied(attributeKeys, attributes);
    if (attributes != 0) {
      rowRecord.addKeys(true, attributeKeys);
    }
    final int namespaces = rowRecord.namespaceCount();
    namespaceKeys = emptied(namespaceKeys, namespaces);
    if (namespaces != 0) {
      rowRecord.addKeys(false, namespaceKeys);
    }
    lazyFieldsParsed = true;
  }

  private static LongList emptied(final @Nullable LongList keys, final int room) {
    if (keys == null) {
      return new LongArrayList(room);
    }
    keys.clear();
    return keys;
  }

  /** Check if this node is bound to a page MemorySegment. */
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
  public void setWriteSingleton(final boolean writeSingleton) {
    this.writeSingleton = writeSingleton;
  }

  @Override
  public KeyValueLeafPage getOwnerPage() {
    return ownerPage;
  }

  @Override
  public void setOwnerPage(final KeyValueLeafPage ownerPage) {
    this.ownerPage = ownerPage;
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

  private long readSignedLongField(final int fieldIndex) {
    final int fieldOff = page.get(ValueLayout.JAVA_BYTE, recordBase + 1 + fieldIndex) & 0xFF;
    return DeltaVarIntCodec.decodeSignedLongFromSegment(page, dataRegionStart + fieldOff);
  }

  private long readLongField(final int fieldIndex) {
    final int fieldOff = page.get(ValueLayout.JAVA_BYTE, recordBase + 1 + fieldIndex) & 0xFF;
    return DeltaVarIntCodec.readLongFromSegment(page, (int) (dataRegionStart + fieldOff));
  }

  // ==================== PAYLOAD PARSING ====================

  /**
   * Parse the attribute and namespace key lists from the page payload region if not yet parsed. When
   * bound, reads from page memory; when unbound, does nothing (already materialized).
   */
  private void ensurePayloadParsed() {
    if (payloadParsed || page == null) {
      return;
    }
    payloadParsed = true;

    final int payloadFieldOff = page.get(ValueLayout.JAVA_BYTE, recordBase + 1 + NodeFieldLayout.ELEM_PAYLOAD) & 0xFF;
    long pos = dataRegionStart + payloadFieldOff;

    // Read attribute count and keys
    final int attrCount = DeltaVarIntCodec.decodeSignedFromSegment(page, pos);
    pos += DeltaVarIntCodec.readSignedVarintWidth(page, pos);
    if (attributeKeys == null) {
      attributeKeys = new LongArrayList(attrCount);
    } else {
      attributeKeys.clear();
    }
    for (int i = 0; i < attrCount; i++) {
      final long attrKey = DeltaVarIntCodec.decodeDeltaFromSegment(page, pos, nodeKey);
      final int width = DeltaVarIntCodec.readDeltaEncodedWidth(page, pos);
      pos += width;
      attributeKeys.add(attrKey);
    }

    // Read namespace count and keys
    final int nsCount = DeltaVarIntCodec.decodeSignedFromSegment(page, pos);
    pos += DeltaVarIntCodec.readSignedVarintWidth(page, pos);
    if (namespaceKeys == null) {
      namespaceKeys = new LongArrayList(nsCount);
    } else {
      namespaceKeys.clear();
    }
    for (int i = 0; i < nsCount; i++) {
      final long nsKey = DeltaVarIntCodec.decodeDeltaFromSegment(page, pos, nodeKey);
      final int width = DeltaVarIntCodec.readDeltaEncodedWidth(page, pos);
      pos += width;
      namespaceKeys.add(nsKey);
    }
  }

  // ==================== DIRECT WRITE ====================

  /**
   * Encode an ElementNode record directly to a MemorySegment from parameter values. Static -- reads
   * nothing from any instance. Zero field intermediation. At creation time, attribute and namespace
   * lists are always empty.
   *
   * @param target the target MemorySegment (reinterpreted slotted page)
   * @param offset absolute byte offset to write at
   * @param heapOffsets pre-allocated offset array (reused, FIELD_COUNT elements)
   * @param nodeKey the node key (delta base for structural keys)
   * @param parentKey the parent node key
   * @param rightSibKey the right sibling key
   * @param leftSibKey the left sibling key
   * @param firstChildKey the first child key
   * @param lastChildKey the last child key
   * @param pathNodeKey the path node key
   * @param prefixKey the prefix key
   * @param localNameKey the local name key
   * @param uriKey the URI key
   * @param prevRev the previous revision number
   * @param lastModRev the last modified revision number
   * @param hash the hash value
   * @param childCount the child count
   * @param descendantCount the descendant count
   * @param storeDescendantCount whether the resource stores descendant counts; without them the field
   *        is absent (FMT-501)
   * @return the total number of bytes written
   */
  public static int writeNewRecord(final MemorySegment target, final long offset, final int[] heapOffsets,
      final long nodeKey, final long parentKey, final long rightSibKey, final long leftSibKey, final long firstChildKey,
      final long lastChildKey, final long pathNodeKey, final int prefixKey, final int localNameKey, final int uriKey,
      final int prevRev, final int lastModRev, final long hash, final long childCount, final long descendantCount,
      final boolean storeDescendantCount) {
    long pos = offset;

    // Write nodeKind byte
    target.set(ValueLayout.JAVA_BYTE, pos, NodeKind.ELEMENT.getId());
    pos++;

    // Reserve space for offset table
    final long offsetTableStart = pos;
    pos += FIELD_COUNT;

    // Data region start
    final long dataStart = pos;

    // Field 0: parentKey (delta-varint)
    heapOffsets[NodeFieldLayout.ELEM_PARENT_KEY] = (int) (pos - dataStart);
    pos += DeltaVarIntCodec.writeDeltaToSegment(target, pos, parentKey, nodeKey);

    // Field 1: rightSiblingKey (delta-varint)
    heapOffsets[NodeFieldLayout.ELEM_RIGHT_SIB_KEY] = (int) (pos - dataStart);
    pos += DeltaVarIntCodec.writeDeltaToSegment(target, pos, rightSibKey, nodeKey);

    // Field 2: leftSiblingKey (delta-varint)
    heapOffsets[NodeFieldLayout.ELEM_LEFT_SIB_KEY] = (int) (pos - dataStart);
    pos += DeltaVarIntCodec.writeDeltaToSegment(target, pos, leftSibKey, nodeKey);

    // Field 3: firstChildKey (delta-varint)
    heapOffsets[NodeFieldLayout.ELEM_FIRST_CHILD_KEY] = (int) (pos - dataStart);
    pos += DeltaVarIntCodec.writeDeltaToSegment(target, pos, firstChildKey, nodeKey);

    // Field 4: lastChildKey (delta-varint)
    heapOffsets[NodeFieldLayout.ELEM_LAST_CHILD_KEY] = (int) (pos - dataStart);
    pos += DeltaVarIntCodec.writeDeltaToSegment(target, pos, lastChildKey, nodeKey);

    // Field 5: pathNodeKey (delta-varint)
    heapOffsets[NodeFieldLayout.ELEM_PATH_NODE_KEY] = (int) (pos - dataStart);
    pos += DeltaVarIntCodec.writeDeltaToSegment(target, pos, pathNodeKey, nodeKey);

    // Field 6: prefixKey (signed varint)
    heapOffsets[NodeFieldLayout.ELEM_PREFIX_KEY] = (int) (pos - dataStart);
    pos += DeltaVarIntCodec.writeSignedToSegment(target, pos, prefixKey);

    // Field 7: localNameKey (signed varint)
    heapOffsets[NodeFieldLayout.ELEM_LOCAL_NAME_KEY] = (int) (pos - dataStart);
    pos += DeltaVarIntCodec.writeSignedToSegment(target, pos, localNameKey);

    // Field 8: uriKey (signed varint)
    heapOffsets[NodeFieldLayout.ELEM_URI_KEY] = (int) (pos - dataStart);
    pos += DeltaVarIntCodec.writeSignedToSegment(target, pos, uriKey);

    // Field 9: previousRevision (signed varint)
    heapOffsets[NodeFieldLayout.ELEM_PREV_REVISION] = (int) (pos - dataStart);
    pos += DeltaVarIntCodec.writeSignedToSegment(target, pos, prevRev);

    // Field 10: lastModifiedRevision (signed varint)
    heapOffsets[NodeFieldLayout.ELEM_LAST_MOD_REVISION] = (int) (pos - dataStart);
    pos += DeltaVarIntCodec.writeSignedToSegment(target, pos, lastModRev);

    // Field 11: hash (fixed 8 bytes)
    heapOffsets[NodeFieldLayout.ELEM_HASH] = (int) (pos - dataStart);
    DeltaVarIntCodec.writeLongToSegment(target, pos, hash);
    pos += Long.BYTES;

    // Field 12: childCount (signed long varint)
    heapOffsets[NodeFieldLayout.ELEM_CHILD_COUNT] = (int) (pos - dataStart);
    pos += DeltaVarIntCodec.writeSignedLongToSegment(target, pos, childCount);

    // Field 13: descendantCount (FMT-501 unsigned varint; absent without descendant counts)
    heapOffsets[NodeFieldLayout.ELEM_DESCENDANT_COUNT] = (int) (pos - dataStart);
    if (storeDescendantCount) {
      pos += DescendantCountCodec.write(target, pos, descendantCount);
    }

    // Field 14: PAYLOAD -- at creation, attribute and namespace lists are always empty
    heapOffsets[NodeFieldLayout.ELEM_PAYLOAD] = (int) (pos - dataStart);
    pos += DeltaVarIntCodec.writeSignedToSegment(target, pos, 0); // attrCount = 0
    pos += DeltaVarIntCodec.writeSignedToSegment(target, pos, 0); // nsCount = 0

    // Write offset table
    for (int i = 0; i < FIELD_COUNT; i++) {
      target.set(ValueLayout.JAVA_BYTE, offsetTableStart + i, (byte) heapOffsets[i]);
    }

    return (int) (pos - offset);
  }

  /**
   * Serialize this node from Java fields. Delegates to static writeNewRecord for structural fields,
   * but writes the full payload (attribute/namespace keys) inline since writeNewRecord only writes
   * empty lists.
   */
  @Override
  public int serializeToHeap(final MemorySegment target, final long offset, final boolean storeDescendantCount) {
    // Bound-mode getters read page memory, not the Java fields serialized below — serializing a
    // still-bound node would silently write stale primitives. unbind() (which also materializes
    // the attr/ns payload) must run first; every call site does so.
    assert page == null : "serializeToHeap requires an unbound node";
    // Ensure all lazy fields are materialized
    leaveRow();
    if (!lazyFieldsParsed) {
      parseLazyFields();
    }

    long pos = offset;

    // Write nodeKind byte
    target.set(ValueLayout.JAVA_BYTE, pos, NodeKind.ELEMENT.getId());
    pos++;

    // Reserve space for offset table
    final long offsetTableStart = pos;
    pos += FIELD_COUNT;

    // Data region start
    final long dataStart = pos;
    final int[] offsets = getHeapOffsets();

    // Field 0: parentKey (delta-varint)
    offsets[NodeFieldLayout.ELEM_PARENT_KEY] = (int) (pos - dataStart);
    pos += DeltaVarIntCodec.writeDeltaToSegment(target, pos, parentKey, nodeKey);

    // Field 1: rightSiblingKey (delta-varint)
    offsets[NodeFieldLayout.ELEM_RIGHT_SIB_KEY] = (int) (pos - dataStart);
    pos += DeltaVarIntCodec.writeDeltaToSegment(target, pos, rightSiblingKey, nodeKey);

    // Field 2: leftSiblingKey (delta-varint)
    offsets[NodeFieldLayout.ELEM_LEFT_SIB_KEY] = (int) (pos - dataStart);
    pos += DeltaVarIntCodec.writeDeltaToSegment(target, pos, leftSiblingKey, nodeKey);

    // Field 3: firstChildKey (delta-varint)
    offsets[NodeFieldLayout.ELEM_FIRST_CHILD_KEY] = (int) (pos - dataStart);
    pos += DeltaVarIntCodec.writeDeltaToSegment(target, pos, firstChildKey, nodeKey);

    // Field 4: lastChildKey (delta-varint)
    offsets[NodeFieldLayout.ELEM_LAST_CHILD_KEY] = (int) (pos - dataStart);
    pos += DeltaVarIntCodec.writeDeltaToSegment(target, pos, lastChildKey, nodeKey);

    // Field 5: pathNodeKey (delta-varint)
    offsets[NodeFieldLayout.ELEM_PATH_NODE_KEY] = (int) (pos - dataStart);
    pos += DeltaVarIntCodec.writeDeltaToSegment(target, pos, pathNodeKey, nodeKey);

    // Field 6: prefixKey (signed varint)
    offsets[NodeFieldLayout.ELEM_PREFIX_KEY] = (int) (pos - dataStart);
    pos += DeltaVarIntCodec.writeSignedToSegment(target, pos, prefixKey);

    // Field 7: localNameKey (signed varint)
    offsets[NodeFieldLayout.ELEM_LOCAL_NAME_KEY] = (int) (pos - dataStart);
    pos += DeltaVarIntCodec.writeSignedToSegment(target, pos, localNameKey);

    // Field 8: uriKey (signed varint)
    offsets[NodeFieldLayout.ELEM_URI_KEY] = (int) (pos - dataStart);
    pos += DeltaVarIntCodec.writeSignedToSegment(target, pos, uriKey);

    // Field 9: previousRevision (signed varint)
    offsets[NodeFieldLayout.ELEM_PREV_REVISION] = (int) (pos - dataStart);
    pos += DeltaVarIntCodec.writeSignedToSegment(target, pos, previousRevision);

    // Field 10: lastModifiedRevision (signed varint)
    offsets[NodeFieldLayout.ELEM_LAST_MOD_REVISION] = (int) (pos - dataStart);
    pos += DeltaVarIntCodec.writeSignedToSegment(target, pos, lastModifiedRevision);

    // Field 11: hash (fixed 8 bytes)
    offsets[NodeFieldLayout.ELEM_HASH] = (int) (pos - dataStart);
    DeltaVarIntCodec.writeLongToSegment(target, pos, hash);
    pos += Long.BYTES;

    // Field 12: childCount (signed long varint)
    offsets[NodeFieldLayout.ELEM_CHILD_COUNT] = (int) (pos - dataStart);
    pos += DeltaVarIntCodec.writeSignedLongToSegment(target, pos, childCount);

    // Field 13: descendantCount (FMT-501 unsigned varint; absent without descendant counts)
    offsets[NodeFieldLayout.ELEM_DESCENDANT_COUNT] = (int) (pos - dataStart);
    if (storeDescendantCount) {
      pos += DescendantCountCodec.write(target, pos, descendantCount);
    }

    // Field 14: PAYLOAD [attrCount:signed varint][attrKeys:delta...][nsCount:signed
    // varint][nsKeys:delta...]
    offsets[NodeFieldLayout.ELEM_PAYLOAD] = (int) (pos - dataStart);
    final int attrCount = attributeKeys != null
        ? attributeKeys.size()
        : 0;
    pos += DeltaVarIntCodec.writeSignedToSegment(target, pos, attrCount);
    for (int i = 0; i < attrCount; i++) {
      pos += DeltaVarIntCodec.writeDeltaToSegment(target, pos, attributeKeys.getLong(i), nodeKey);
    }
    final int nsCount = namespaceKeys != null
        ? namespaceKeys.size()
        : 0;
    pos += DeltaVarIntCodec.writeSignedToSegment(target, pos, nsCount);
    for (int i = 0; i < nsCount; i++) {
      pos += DeltaVarIntCodec.writeDeltaToSegment(target, pos, namespaceKeys.getLong(i), nodeKey);
    }

    // Write offset table
    for (int i = 0; i < FIELD_COUNT; i++) {
      target.set(ValueLayout.JAVA_BYTE, offsetTableStart + i, (byte) offsets[i]);
    }

    return (int) (pos - offset);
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
  public int estimateSerializedSize() {
    final int attributeCount = attributeKeys != null
        ? attributeKeys.size()
        : 0;
    final int namespaceCount = namespaceKeys != null
        ? namespaceKeys.size()
        : 0;
    return estimateSerializedSize(attributeCount, namespaceCount);
  }

  static int estimateSerializedSize(final int attributeCount, final int namespaceCount) {
    final long estimatedSize = 128L + (long) attributeCount * 10L + (long) namespaceCount * 10L;
    return FlyweightNode.saturatingSerializedSize(estimatedSize);
  }

  @Override
  public NodeKind getKind() {
    return NodeKind.ELEMENT;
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

  // === IMMEDIATE STRUCTURAL GETTERS (dual-mode: page or Java field) ===

  @Override
  public long getParentKey() {
    if (page != null) {
      return readDeltaField(NodeFieldLayout.ELEM_PARENT_KEY, nodeKey);
    }
    if (lazySource instanceof RowPage rows) {
      return rows.parentKeyOfCopy(lazyOffset, nodeKey);
    }
    return parentKey;
  }

  public void setParentKey(final long parentKey) {
    if (page != null) {
      final int fieldOff = page.get(ValueLayout.JAVA_BYTE, recordBase + 1 + NodeFieldLayout.ELEM_PARENT_KEY) & 0xFF;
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
    ownerPage.resizeRecordField(this, nodeKey, slotIndex, NodeFieldLayout.ELEM_PARENT_KEY,
        NodeFieldLayout.ELEMENT_FIELD_COUNT,
        (target, off) -> DeltaVarIntCodec.writeDeltaToSegment(target, off, parentKey, nodeKey));
  }

  @Override
  public boolean hasParent() {
    return getParentKey() != Fixed.NULL_NODE_KEY.getStandardProperty();
  }

  @Override
  public long getRightSiblingKey() {
    if (page != null) {
      return readDeltaField(NodeFieldLayout.ELEM_RIGHT_SIB_KEY, nodeKey);
    }
    if (lazySource instanceof RowPage rows) {
      return rows.rightSiblingKeyOfCopy(lazyOffset, nodeKey);
    }
    return rightSiblingKey;
  }

  public void setRightSiblingKey(final long rightSibling) {
    if (page != null) {
      final int fieldOff = page.get(ValueLayout.JAVA_BYTE, recordBase + 1 + NodeFieldLayout.ELEM_RIGHT_SIB_KEY) & 0xFF;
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
    ownerPage.resizeRecordField(this, nodeKey, slotIndex, NodeFieldLayout.ELEM_RIGHT_SIB_KEY,
        NodeFieldLayout.ELEMENT_FIELD_COUNT,
        (target, off) -> DeltaVarIntCodec.writeDeltaToSegment(target, off, rightSibling, nodeKey));
  }

  @Override
  public boolean hasRightSibling() {
    return getRightSiblingKey() != Fixed.NULL_NODE_KEY.getStandardProperty();
  }

  @Override
  public long getLeftSiblingKey() {
    if (page != null) {
      return readDeltaField(NodeFieldLayout.ELEM_LEFT_SIB_KEY, nodeKey);
    }
    if (lazySource instanceof RowPage rows) {
      return rows.leftSiblingKeyOfCopy(lazyOffset, nodeKey);
    }
    return leftSiblingKey;
  }

  public void setLeftSiblingKey(final long leftSibling) {
    if (page != null) {
      final int fieldOff = page.get(ValueLayout.JAVA_BYTE, recordBase + 1 + NodeFieldLayout.ELEM_LEFT_SIB_KEY) & 0xFF;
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
    ownerPage.resizeRecordField(this, nodeKey, slotIndex, NodeFieldLayout.ELEM_LEFT_SIB_KEY,
        NodeFieldLayout.ELEMENT_FIELD_COUNT,
        (target, off) -> DeltaVarIntCodec.writeDeltaToSegment(target, off, leftSibling, nodeKey));
  }

  @Override
  public boolean hasLeftSibling() {
    return getLeftSiblingKey() != Fixed.NULL_NODE_KEY.getStandardProperty();
  }

  @Override
  public long getFirstChildKey() {
    if (page != null) {
      return readDeltaField(NodeFieldLayout.ELEM_FIRST_CHILD_KEY, nodeKey);
    }
    if (lazySource instanceof RowPage rows) {
      return rows.firstChildKeyOfCopy(lazyOffset, nodeKey);
    }
    return firstChildKey;
  }

  public void setFirstChildKey(final long firstChild) {
    if (page != null) {
      final int fieldOff =
          page.get(ValueLayout.JAVA_BYTE, recordBase + 1 + NodeFieldLayout.ELEM_FIRST_CHILD_KEY) & 0xFF;
      final long absOff = dataRegionStart + fieldOff;
      final int currentWidth = DeltaVarIntCodec.readDeltaEncodedWidth(page, absOff);
      final int newWidth = DeltaVarIntCodec.computeDeltaEncodedWidth(firstChild, nodeKey);
      if (newWidth == currentWidth) {
        DeltaVarIntCodec.writeDeltaToSegment(page, absOff, firstChild, nodeKey);
        return;
      }
      resizeFirstChildKey(firstChild);
      return;
    }
    leaveRow();
    this.firstChildKey = firstChild;
  }

  private void resizeFirstChildKey(final long firstChild) {
    ownerPage.resizeRecordField(this, nodeKey, slotIndex, NodeFieldLayout.ELEM_FIRST_CHILD_KEY,
        NodeFieldLayout.ELEMENT_FIELD_COUNT,
        (target, off) -> DeltaVarIntCodec.writeDeltaToSegment(target, off, firstChild, nodeKey));
  }

  @Override
  public boolean hasFirstChild() {
    return getFirstChildKey() != Fixed.NULL_NODE_KEY.getStandardProperty();
  }

  @Override
  public long getLastChildKey() {
    if (page != null) {
      return readDeltaField(NodeFieldLayout.ELEM_LAST_CHILD_KEY, nodeKey);
    }
    if (lazySource instanceof RowPage rows) {
      return rows.lastChildKeyOfCopy(lazyOffset, nodeKey);
    }
    return lastChildKey;
  }

  public void setLastChildKey(final long lastChild) {
    if (page != null) {
      final int fieldOff = page.get(ValueLayout.JAVA_BYTE, recordBase + 1 + NodeFieldLayout.ELEM_LAST_CHILD_KEY) & 0xFF;
      final long absOff = dataRegionStart + fieldOff;
      final int currentWidth = DeltaVarIntCodec.readDeltaEncodedWidth(page, absOff);
      final int newWidth = DeltaVarIntCodec.computeDeltaEncodedWidth(lastChild, nodeKey);
      if (newWidth == currentWidth) {
        DeltaVarIntCodec.writeDeltaToSegment(page, absOff, lastChild, nodeKey);
        return;
      }
      resizeLastChildKey(lastChild);
      return;
    }
    leaveRow();
    this.lastChildKey = lastChild;
  }

  private void resizeLastChildKey(final long lastChild) {
    ownerPage.resizeRecordField(this, nodeKey, slotIndex, NodeFieldLayout.ELEM_LAST_CHILD_KEY,
        NodeFieldLayout.ELEMENT_FIELD_COUNT,
        (target, off) -> DeltaVarIntCodec.writeDeltaToSegment(target, off, lastChild, nodeKey));
  }

  @Override
  public boolean hasLastChild() {
    return getLastChildKey() != Fixed.NULL_NODE_KEY.getStandardProperty();
  }

  // === METADATA/NAME GETTERS (dual-mode) ===

  @Override
  public long getPathNodeKey() {
    if (page != null) {
      return readDeltaField(NodeFieldLayout.ELEM_PATH_NODE_KEY, nodeKey);
    }
    if (lazySource instanceof RowPage rows) {
      return rows.pathNodeKeyOfCopy(lazyOffset, nodeKey);
    }
    return pathNodeKey;
  }

  @Override
  public void setPathNodeKey(long pathNodeKey) {
    if (page != null) {
      final int fieldOff = page.get(ValueLayout.JAVA_BYTE, recordBase + 1 + NodeFieldLayout.ELEM_PATH_NODE_KEY) & 0xFF;
      final long absOff = dataRegionStart + fieldOff;
      final int currentWidth = DeltaVarIntCodec.readDeltaEncodedWidth(page, absOff);
      final int newWidth = DeltaVarIntCodec.computeDeltaEncodedWidth(pathNodeKey, nodeKey);
      if (newWidth == currentWidth) {
        DeltaVarIntCodec.writeDeltaToSegment(page, absOff, pathNodeKey, nodeKey);
        return;
      }
      resizePathNodeKey(pathNodeKey);
      return;
    }
    leaveRow();
    this.pathNodeKey = pathNodeKey;
  }

  private void resizePathNodeKey(final long pathNodeKey) {
    ownerPage.resizeRecordField(this, nodeKey, slotIndex, NodeFieldLayout.ELEM_PATH_NODE_KEY,
        NodeFieldLayout.ELEMENT_FIELD_COUNT,
        (target, off) -> DeltaVarIntCodec.writeDeltaToSegment(target, off, pathNodeKey, nodeKey));
  }

  @Override
  public int getPrefixKey() {
    if (page != null) {
      return readSignedField(NodeFieldLayout.ELEM_PREFIX_KEY);
    }
    if (lazySource instanceof RowPage rows) {
      return rows.prefixKeyOfCopy(lazyOffset, nodeKey);
    }
    return prefixKey;
  }

  @Override
  public void setPrefixKey(int prefixKey) {
    if (page != null) {
      final int fieldOff = page.get(ValueLayout.JAVA_BYTE, recordBase + 1 + NodeFieldLayout.ELEM_PREFIX_KEY) & 0xFF;
      final long absOff = dataRegionStart + fieldOff;
      final int currentWidth = DeltaVarIntCodec.readSignedVarintWidth(page, absOff);
      final int newWidth = DeltaVarIntCodec.computeSignedEncodedWidth(prefixKey);
      if (newWidth == currentWidth) {
        DeltaVarIntCodec.writeSignedToSegment(page, absOff, prefixKey);
        return;
      }
      resizePrefixKey(prefixKey);
      return;
    }
    leaveRow();
    this.prefixKey = prefixKey;
  }

  private void resizePrefixKey(final int prefixKey) {
    ownerPage.resizeRecordField(this, nodeKey, slotIndex, NodeFieldLayout.ELEM_PREFIX_KEY,
        NodeFieldLayout.ELEMENT_FIELD_COUNT,
        (target, off) -> DeltaVarIntCodec.writeSignedToSegment(target, off, prefixKey));
  }

  @Override
  public int getLocalNameKey() {
    if (page != null) {
      return readSignedField(NodeFieldLayout.ELEM_LOCAL_NAME_KEY);
    }
    if (lazySource instanceof RowPage rows) {
      return rows.nameKeyOfCopy(lazyOffset, nodeKey);
    }
    return localNameKey;
  }

  @Override
  public void setLocalNameKey(int localNameKey) {
    if (page != null) {
      final int fieldOff = page.get(ValueLayout.JAVA_BYTE, recordBase + 1 + NodeFieldLayout.ELEM_LOCAL_NAME_KEY) & 0xFF;
      final long absOff = dataRegionStart + fieldOff;
      final int currentWidth = DeltaVarIntCodec.readSignedVarintWidth(page, absOff);
      final int newWidth = DeltaVarIntCodec.computeSignedEncodedWidth(localNameKey);
      if (newWidth == currentWidth) {
        DeltaVarIntCodec.writeSignedToSegment(page, absOff, localNameKey);
        return;
      }
      resizeLocalNameKey(localNameKey);
      return;
    }
    leaveRow();
    this.localNameKey = localNameKey;
  }

  private void resizeLocalNameKey(final int localNameKey) {
    ownerPage.resizeRecordField(this, nodeKey, slotIndex, NodeFieldLayout.ELEM_LOCAL_NAME_KEY,
        NodeFieldLayout.ELEMENT_FIELD_COUNT,
        (target, off) -> DeltaVarIntCodec.writeSignedToSegment(target, off, localNameKey));
  }

  @Override
  public int getURIKey() {
    if (page != null) {
      return readSignedField(NodeFieldLayout.ELEM_URI_KEY);
    }
    if (lazySource instanceof RowPage rows) {
      return rows.uriKeyOfCopy(lazyOffset, nodeKey);
    }
    return uriKey;
  }

  @Override
  public void setURIKey(int uriKey) {
    if (page != null) {
      final int fieldOff = page.get(ValueLayout.JAVA_BYTE, recordBase + 1 + NodeFieldLayout.ELEM_URI_KEY) & 0xFF;
      final long absOff = dataRegionStart + fieldOff;
      final int currentWidth = DeltaVarIntCodec.readSignedVarintWidth(page, absOff);
      final int newWidth = DeltaVarIntCodec.computeSignedEncodedWidth(uriKey);
      if (newWidth == currentWidth) {
        DeltaVarIntCodec.writeSignedToSegment(page, absOff, uriKey);
        return;
      }
      resizeURIKey(uriKey);
      return;
    }
    leaveRow();
    this.uriKey = uriKey;
  }

  private void resizeURIKey(final int uriKey) {
    ownerPage.resizeRecordField(this, nodeKey, slotIndex, NodeFieldLayout.ELEM_URI_KEY,
        NodeFieldLayout.ELEMENT_FIELD_COUNT,
        (target, off) -> DeltaVarIntCodec.writeSignedToSegment(target, off, uriKey));
  }

  @Override
  public int getPreviousRevisionNumber() {
    if (page != null) {
      return readSignedField(NodeFieldLayout.ELEM_PREV_REVISION);
    }
    if (lazySource instanceof RowPage rows) {
      return rows.previousRevisionOfCopy(lazyOffset);
    }
    if (!lazyFieldsParsed) {
      parseLazyFields();
    }
    return previousRevision;
  }

  @Override
  public void setPreviousRevision(int revision) {
    if (page != null) {
      final int fieldOff = page.get(ValueLayout.JAVA_BYTE, recordBase + 1 + NodeFieldLayout.ELEM_PREV_REVISION) & 0xFF;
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
    resizeRevisionField(NodeFieldLayout.ELEM_PREV_REVISION, revision);
  }

  @Override
  public int getLastModifiedRevisionNumber() {
    if (page != null) {
      return readSignedField(NodeFieldLayout.ELEM_LAST_MOD_REVISION);
    }
    if (lazySource instanceof RowPage rows) {
      return rows.lastModifiedRevisionOfCopy(lazyOffset);
    }
    if (!lazyFieldsParsed) {
      parseLazyFields();
    }
    return lastModifiedRevision;
  }

  @Override
  public void setLastModifiedRevision(int revision) {
    if (page != null) {
      final int fieldOff =
          page.get(ValueLayout.JAVA_BYTE, recordBase + 1 + NodeFieldLayout.ELEM_LAST_MOD_REVISION) & 0xFF;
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
    resizeRevisionField(NodeFieldLayout.ELEM_LAST_MOD_REVISION, revision);
  }

  @Override
  public long getChildCount() {
    if (page != null) {
      return readSignedLongField(NodeFieldLayout.ELEM_CHILD_COUNT);
    }
    if (lazySource instanceof RowPage rows) {
      return rows.childCountOfCopy(lazyOffset, nodeKey);
    }
    if (!lazyFieldsParsed) {
      parseLazyFields();
    }
    return childCount;
  }

  public void setChildCount(final long childCount) {
    if (page != null) {
      final int fieldOff = page.get(ValueLayout.JAVA_BYTE, recordBase + 1 + NodeFieldLayout.ELEM_CHILD_COUNT) & 0xFF;
      final long absOff = dataRegionStart + fieldOff;
      final int currentWidth = DeltaVarIntCodec.readSignedVarintWidth(page, absOff);
      final int newWidth = DeltaVarIntCodec.computeSignedLongEncodedWidth(childCount);
      if (newWidth == currentWidth) {
        DeltaVarIntCodec.writeSignedLongToSegment(page, absOff, childCount);
        return;
      }
      resizeChildCount(childCount);
      return;
    }
    leaveRow();
    this.childCount = childCount;
  }

  private void resizeChildCount(final long childCount) {
    ownerPage.resizeRecordField(this, nodeKey, slotIndex, NodeFieldLayout.ELEM_CHILD_COUNT,
        NodeFieldLayout.ELEMENT_FIELD_COUNT,
        (target, off) -> DeltaVarIntCodec.writeSignedLongToSegment(target, off, childCount));
  }

  @Override
  public long getDescendantCount() {
    if (page != null) {
      return readDescendantCountField();
    }
    if (lazySource instanceof RowPage rows) {
      return rows.descendantCountOfCopy(lazyOffset, nodeKey);
    }
    if (!lazyFieldsParsed) {
      parseLazyFields();
    }
    return descendantCount;
  }

  @Override
  public void setDescendantCount(long descendantCount) {
    // TXN-902: a negative count is refused before the record or the page changes.
    DescendantCountCodec.requireStorable(descendantCount);
    if (page != null) {
      final long absOff = dataRegionStart
          + (page.get(ValueLayout.JAVA_BYTE, recordBase + 1 + NodeFieldLayout.ELEM_DESCENDANT_COUNT) & 0xFF);
      if (!DescendantCountCodec.writeInPlace(page, absOff, descendantCountFieldEnd(), descendantCount)) {
        resizeDescendantCount(descendantCount);
      }
      return;
    }
    leaveRow();
    this.descendantCount = descendantCount;
  }

  /**
   * The bound record's count; zero when the resource stores none and the field is absent (FMT-501).
   */
  private long readDescendantCountField() {
    final long start = dataRegionStart
        + (page.get(ValueLayout.JAVA_BYTE, recordBase + 1 + NodeFieldLayout.ELEM_DESCENDANT_COUNT) & 0xFF);
    return DescendantCountCodec.readField(page, start, descendantCountFieldEnd());
  }

  /** One past the count field: the start of the field after it. */
  private long descendantCountFieldEnd() {
    return dataRegionStart + (page.get(ValueLayout.JAVA_BYTE, recordBase + 1 + NodeFieldLayout.ELEM_PAYLOAD) & 0xFF);
  }

  private void resizeDescendantCount(final long descendantCount) {
    ownerPage.resizeRecordField(this, nodeKey, slotIndex, NodeFieldLayout.ELEM_DESCENDANT_COUNT,
        NodeFieldLayout.ELEMENT_FIELD_COUNT, (target, off) -> DescendantCountCodec.write(target, off, descendantCount));
  }

  @Override
  public long getHash() {
    // The stored value only: computing one here would write into a page a reader may share.
    if (page != null) {
      return readLongField(NodeFieldLayout.ELEM_HASH);
    }
    if (lazySource instanceof RowPage rows) {
      return rows.hashOfCopy(lazyOffset, nodeKey);
    }
    if (!lazyFieldsParsed) {
      parseLazyFields();
    }
    return hash;
  }

  @Override
  public void setHash(final long hash) {
    if (page != null) {
      // Hash is ALWAYS in-place (fixed 8 bytes)
      final int fieldOff = page.get(ValueLayout.JAVA_BYTE, recordBase + 1 + NodeFieldLayout.ELEM_HASH) & 0xFF;
      DeltaVarIntCodec.writeLongToSegment(page, dataRegionStart + fieldOff, hash);
      return;
    }
    leaveRow();
    this.hash = hash;
  }

  @Override
  public void incrementChildCount() {
    setChildCount(getChildCount() + 1);
  }

  @Override
  public void decrementChildCount() {
    setChildCount(getChildCount() - 1);
  }

  @Override
  public void incrementDescendantCount() {
    setDescendantCount(getDescendantCount() + 1);
  }

  @Override
  public void decrementDescendantCount() {
    setDescendantCount(getDescendantCount() - 1);
  }

  // === NON-SERIALIZED FIELD ACCESSORS ===

  @Override
  public QNm getName() {
    return qNm;
  }

  public void setName(QNm name) {
    this.qNm = name;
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
    // Not stored for elements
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

  // === ATTRIBUTE METHODS (dual-mode) ===

  /**
   * Materialize the attribute/namespace key lists in whichever mode the node is in: bound (parse the
   * payload region from page memory) or unbound-lazy after {@link #readFrom} (parse the remaining
   * lazy fields, which include the key lists).
   */
  private void ensureKeysMaterialized() {
    if (page != null) {
      ensurePayloadParsed();
    } else if (!lazyFieldsParsed) {
      parseLazyFields();
    }
  }

  /** Absolute offset of the payload region ({@code [attrCount][attrKeys][nsCount][nsKeys]}). */
  private long payloadStart() {
    final int payloadFieldOff = page.get(ValueLayout.JAVA_BYTE, recordBase + 1 + NodeFieldLayout.ELEM_PAYLOAD) & 0xFF;
    return dataRegionStart + payloadFieldOff;
  }

  public int getAttributeCount() {
    if (page != null) {
      if (!payloadParsed) {
        // Count-only fast path: the attribute count is the leading varint of the payload —
        // no need to materialize the key lists.
        return DeltaVarIntCodec.decodeSignedFromSegment(page, payloadStart());
      }
    } else if (lazySource instanceof RowPage rows) {
      return rows.attributesOfCopy(lazyOffset, nodeKey);
    } else if (!lazyFieldsParsed) {
      parseLazyFields();
    }
    return attributeKeys.size();
  }

  public long getAttributeKey(int index) {
    ensureKeysMaterialized();
    if (attributeKeys.size() <= index) {
      return Fixed.NULL_NODE_KEY.getStandardProperty();
    }
    return attributeKeys.getLong(index);
  }

  public void insertAttribute(long attrKey) {
    leaveRow();
    ensureKeysMaterialized();
    if (page != null) {
      // Payload changed: must unbind and re-serialize
      unbind();
    }
    attributeKeys.add(attrKey);
  }

  public void removeAttribute(long attrNodeKey) {
    leaveRow();
    ensureKeysMaterialized();
    if (page != null) {
      unbind();
    }
    attributeKeys.removeIf(key -> key == attrNodeKey);
  }

  public void clearAttributeKeys() {
    leaveRow();
    ensureKeysMaterialized();
    if (page != null) {
      unbind();
    }
    attributeKeys.clear();
  }

  public List<Long> getAttributeKeys() {
    ensureKeysMaterialized();
    return Collections.unmodifiableList(attributeKeys);
  }

  // === NAMESPACE METHODS (dual-mode) ===

  public int getNamespaceCount() {
    if (page != null) {
      if (!payloadParsed) {
        // Count-only fast path: width-skip the attribute keys, then read the namespace count —
        // allocation-free, no list materialization.
        long pos = payloadStart();
        final int attrCount = DeltaVarIntCodec.decodeSignedFromSegment(page, pos);
        pos += DeltaVarIntCodec.readSignedVarintWidth(page, pos);
        for (int i = 0; i < attrCount; i++) {
          pos += DeltaVarIntCodec.readDeltaEncodedWidth(page, pos);
        }
        return DeltaVarIntCodec.decodeSignedFromSegment(page, pos);
      }
    } else if (lazySource instanceof RowPage rows) {
      return rows.namespacesOfCopy(lazyOffset, nodeKey);
    } else if (!lazyFieldsParsed) {
      parseLazyFields();
    }
    return namespaceKeys.size();
  }

  public long getNamespaceKey(int namespaceKey) {
    ensureKeysMaterialized();
    if (namespaceKeys.size() <= namespaceKey) {
      return Fixed.NULL_NODE_KEY.getStandardProperty();
    }
    return namespaceKeys.getLong(namespaceKey);
  }

  public void insertNamespace(long namespaceKey) {
    leaveRow();
    ensureKeysMaterialized();
    if (page != null) {
      unbind();
    }
    namespaceKeys.add(namespaceKey);
  }

  public void removeNamespace(long namespaceKey) {
    leaveRow();
    ensureKeysMaterialized();
    if (page != null) {
      unbind();
    }
    namespaceKeys.removeIf(key -> key == namespaceKey);
  }

  public void clearNamespaceKeys() {
    leaveRow();
    ensureKeysMaterialized();
    if (page != null) {
      unbind();
    }
    namespaceKeys.clear();
  }

  public List<Long> getNamespaceKeys() {
    ensureKeysMaterialized();
    return Collections.unmodifiableList(namespaceKeys);
  }

  // === HASH COMPUTATION ===

  @Override
  public long computeHash(BytesOut<?> bytes) {
    if (hashFunction == null) {
      return 0L;
    }

    bytes.clear();
    bytes.writeLong(getNodeKey()).writeLong(getParentKey()).writeByte(getKind().getId());

    bytes.writeLong(getChildCount())
         .writeLong(getDescendantCount())
         .writeLong(getLeftSiblingKey())
         .writeLong(getFirstChildKey());

    if (getLastChildKey() != Fixed.INVALID_KEY_FOR_TYPE_CHECK.getStandardProperty()) {
      bytes.writeLong(getLastChildKey());
    }

    return bytes.hashDirect(hashFunction);
  }

  /**
   * Populate this node from a BytesIn source for singleton reuse. LAZY OPTIMIZATION: Only parses
   * structural fields immediately (NEW ORDER).
   */
  public void readFrom(BytesIn<?> source, long nodeKey, byte[] deweyId, LongHashFunction hashFunction,
      ResourceConfiguration config) {
    // Unbind flyweight -- ensures getters use Java fields, not stale page reference
    this.page = null;
    this.nodeKey = nodeKey;
    this.hashFunction = hashFunction;
    this.deweyIDBytes = deweyId;
    this.sirixDeweyID = null;
    this.payloadParsed = false;
    if (this.attributeKeys == null) {
      this.attributeKeys = new LongArrayList();
    }
    if (this.namespaceKeys == null) {
      this.namespaceKeys = new LongArrayList();
    }
    this.attributeKeys.clear();
    this.namespaceKeys.clear();

    this.parentKey = DeltaVarIntCodec.decodeDelta(source, nodeKey);
    this.rightSiblingKey = DeltaVarIntCodec.decodeDelta(source, nodeKey);
    this.leftSiblingKey = DeltaVarIntCodec.decodeDelta(source, nodeKey);
    this.firstChildKey = DeltaVarIntCodec.decodeDelta(source, nodeKey);
    this.lastChildKey = DeltaVarIntCodec.decodeDelta(source, nodeKey);
    this.pathNodeKey = DeltaVarIntCodec.decodeDelta(source, nodeKey);
    this.prefixKey = DeltaVarIntCodec.decodeSigned(source);
    this.localNameKey = DeltaVarIntCodec.decodeSigned(source);
    this.uriKey = DeltaVarIntCodec.decodeSigned(source);

    // Store for lazy parsing of remaining fields
    this.lazySource = source.getSource();
    this.lazyOffset = source.position();
    this.lazyFieldsParsed = false;
    this.hasHash = config.hashType != HashType.NONE;
    this.hasDescendantCount = config.hasDescendantCounts();
    this.storeChildCount = config.storeChildCount();

    this.previousRevision = 0;
    this.lastModifiedRevision = 0;
    this.childCount = 0;
    this.hash = 0;
    this.descendantCount = 0;
  }

  /** Everything that is read later; of a copy of a record of a row only the keys of its attributes and namespaces. */
  private void parseLazyFields() {
    if (lazyFieldsParsed) {
      return;
    }

    if (lazySource == null) {
      lazyFieldsParsed = true;
      return;
    }

    if (lazySource instanceof RowPage rows) {
      attributeKeys = emptied(attributeKeys, rows.attributesOfCopy(lazyOffset, nodeKey));
      namespaceKeys = emptied(namespaceKeys, rows.namespacesOfCopy(lazyOffset, nodeKey));
      rows.addKeysOfCopy(lazyOffset, nodeKey, namespaceKeys, attributeKeys);
      lazyFieldsParsed = true;
      return;
    }
    if (lazySource instanceof RowRecord rowRecord) {
      readRowFields(rowRecord.at(nodeKey));
      return;
    }

    BytesIn<?> bytesIn;
    if (lazySource instanceof MemorySegment segment) {
      bytesIn = new MemorySegmentBytesIn(segment);
      bytesIn.position(lazyOffset);
    } else if (lazySource instanceof byte[] bytes) {
      bytesIn = new ByteArrayBytesIn(bytes);
      bytesIn.position(lazyOffset);
    } else {
      throw new IllegalStateException("Unknown lazy source type: " + lazySource.getClass());
    }

    this.previousRevision = DeltaVarIntCodec.decodeSigned(bytesIn);
    this.lastModifiedRevision = DeltaVarIntCodec.decodeSigned(bytesIn);
    this.childCount = storeChildCount
        ? DeltaVarIntCodec.decodeSigned(bytesIn)
        : 0L;
    this.hash = hasHash
        ? bytesIn.readLong()
        : 0L;
    this.descendantCount = hasDescendantCount
        ? DescendantCountCodec.decode(bytesIn)
        : 0L;

    final int attributeCount = DeltaVarIntCodec.decodeSigned(bytesIn);
    for (int i = 0; i < attributeCount; i++) {
      this.attributeKeys.add(DeltaVarIntCodec.decodeDelta(bytesIn, nodeKey));
    }

    final int namespaceCount = DeltaVarIntCodec.decodeSigned(bytesIn);
    for (int i = 0; i < namespaceCount; i++) {
      this.namespaceKeys.add(DeltaVarIntCodec.decodeDelta(bytesIn, nodeKey));
    }

    this.lazyFieldsParsed = true;
  }

  /**
   * Create a deep copy snapshot of this node.
   *
   * @return a new instance with copied values
   */
  public ElementNode toSnapshot() {
    if (page != null) {
      final long nk = this.nodeKey;
      ensurePayloadParsed();
      final ElementNode snapshot = new ElementNode(nk, readDeltaField(NodeFieldLayout.ELEM_PARENT_KEY, nk),
          readSignedField(NodeFieldLayout.ELEM_PREV_REVISION), readSignedField(NodeFieldLayout.ELEM_LAST_MOD_REVISION),
          readDeltaField(NodeFieldLayout.ELEM_RIGHT_SIB_KEY, nk), readDeltaField(NodeFieldLayout.ELEM_LEFT_SIB_KEY, nk),
          readDeltaField(NodeFieldLayout.ELEM_FIRST_CHILD_KEY, nk),
          readDeltaField(NodeFieldLayout.ELEM_LAST_CHILD_KEY, nk),
          readSignedLongField(NodeFieldLayout.ELEM_CHILD_COUNT), readDescendantCountField(),
          readLongField(NodeFieldLayout.ELEM_HASH), readDeltaField(NodeFieldLayout.ELEM_PATH_NODE_KEY, nk),
          readSignedField(NodeFieldLayout.ELEM_PREFIX_KEY), readSignedField(NodeFieldLayout.ELEM_LOCAL_NAME_KEY),
          readSignedField(NodeFieldLayout.ELEM_URI_KEY), hashFunction, getDeweyIDAsBytes() != null
              ? getDeweyIDAsBytes().clone()
              : null,
          new LongArrayList(attributeKeys), new LongArrayList(namespaceKeys), qNm);
      if (sirixDeweyID != null) {
        snapshot.sirixDeweyID = sirixDeweyID;
      }
      return snapshot;
    }
    leaveRow();
    if (!lazyFieldsParsed) {
      parseLazyFields();
    }
    final ElementNode snapshot = new ElementNode(nodeKey, parentKey, previousRevision, lastModifiedRevision,
        rightSiblingKey, leftSiblingKey, firstChildKey, lastChildKey, childCount, descendantCount, hash, pathNodeKey,
        prefixKey, localNameKey, uriKey, hashFunction, getDeweyIDAsBytes() != null
            ? getDeweyIDAsBytes().clone()
            : null,
        new LongArrayList(attributeKeys), new LongArrayList(namespaceKeys), qNm);
    if (sirixDeweyID != null) {
      snapshot.sirixDeweyID = sirixDeweyID;
    }
    return snapshot;
  }

  @Override
  public VisitResult acceptVisitor(XmlNodeVisitor visitor) {
    return visitor.visit(ImmutableElement.of(this));
  }

  @Override
  public String toString() {
    leaveRow();
    return ToStringHelper.of(this)
                         .add("nodeKey", nodeKey)
                         .add("qName", qNm)
                         .add("parentKey", parentKey)
                         .add("rightSibling", rightSiblingKey)
                         .add("leftSibling", leftSiblingKey)
                         .add("firstChild", firstChildKey)
                         .add("lastChild", lastChildKey)
                         // Accessors, not raw fields: a bound node's lists may be unparsed or stale
                         // from a previous binding.
                         .add("attributeKeys", getAttributeKeys())
                         .add("namespaceKeys", getNamespaceKeys())
                         .toString();
  }

  @Override
  public int hashCode() {
    leaveRow();
    return Objects.hash(nodeKey, parentKey, getPrefixKey(), getLocalNameKey(), getURIKey());
  }

  @Override
  public boolean equals(Object obj) {
    if (!(obj instanceof ElementNode other))
      return false;

    leaveRow();
    other.leaveRow();
    return nodeKey == other.nodeKey && parentKey == other.parentKey && getPrefixKey() == other.getPrefixKey()
        && getLocalNameKey() == other.getLocalNameKey() && getURIKey() == other.getURIKey();
  }
}
