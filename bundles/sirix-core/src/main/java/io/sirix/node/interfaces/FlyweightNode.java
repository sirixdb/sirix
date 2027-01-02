package io.sirix.node.interfaces;

import io.sirix.page.row.RowRecord;
import java.lang.foreign.MemorySegment;

import io.sirix.page.KeyValueLeafPage;

/**
 * Interface for nodes that support LeanStore-style flyweight binding to a slotted page
 * MemorySegment.
 *
 * <p>
 * Flyweight nodes can serialize themselves directly to a page heap (with per-record offset tables)
 * and bind to an existing record in the heap for direct in-place reads/writes without Java object
 * intermediation.
 * </p>
 *
 * <p>
 * When bound, all getters/setters operate directly on the page MemorySegment via the offset table.
 * When unbound, they operate on Java primitive fields (normal mode).
 * </p>
 */
public interface FlyweightNode extends DataRecord {

  /**
   * Serialize this node to the target MemorySegment in the slotted page heap format:
   * {@code [nodeKind:1][fieldOffsets:N×1byte][varint fields + hash + payload]}.
   *
   * <p>
   * All Java primitive fields must be materialized before calling this method (i.e., if the node has
   * lazy fields, they must be parsed first).
   * </p>
   *
   * <p>
   * Only kinds whose image is the same under either {@code descendantCounts} setting write it here. A
   * kind with a descendant-count field refuses this form, because the image it would have to write is
   * not determined without the setting (FMT-501).
   * </p>
   *
   * @param target the target MemorySegment to write to
   * @param offset the absolute byte offset to start writing at
   * @return the total number of bytes written
   * @throws UnsupportedOperationException on a kind with a descendant-count field
   */
  int serializeToHeap(MemorySegment target, long offset);

  /**
   * Serialize this node into a page of a resource with the given {@code descendantCounts} setting.
   * This is the only form that serializes a kind with a descendant-count field: such kinds override
   * it, and their count field is present exactly when the resource stores descendant counts
   * (FMT-501). Every other kind has no such field and writes the same bytes either way.
   *
   * @param target the target MemorySegment to write to
   * @param offset the absolute byte offset to start writing at
   * @param storeDescendantCount the resource's {@code descendantCounts} setting
   * @return the total number of bytes written
   */
  default int serializeToHeap(final MemorySegment target, final long offset, final boolean storeDescendantCount) {
    return serializeToHeap(target, offset);
  }

  /**
   * Bind this node as a flyweight to a page MemorySegment. After binding, all getters/setters
   * read/write directly to page memory via the offset table.
   *
   * @param page the page MemorySegment
   * @param recordBase absolute byte offset of this record in the page
   * @param nodeKey the node key (for delta decoding)
   * @param slotIndex the slot index in the page directory
   */
  void bind(MemorySegment page, long recordBase, long nodeKey, int slotIndex);

  /**
   * Bind this node to a record that lies outside a slotted page, from offset zero of {@code record}.
   * A node whose last field ends where its record ends takes that end from {@code recordLength},
   * because no slot directory states it there.
   *
   * @param record the segment holding the record
   * @param recordLength the record's length in bytes, without a DeweyID trailer
   * @param nodeKey the node key (for delta decoding)
   * @param slotIndex the slot index the record belongs to
   */
  default void bindDetached(final MemorySegment record, final int recordLength, final long nodeKey,
      final int slotIndex) {
    bind(record, 0L, nodeKey, slotIndex);
  }

  /**
   * Unbind from page memory and materialize all fields into Java primitives. After unbind, the node
   * operates in primitive mode.
   */
  void unbind();

  /**
   * Clear the page binding without materializing fields. Use this instead of {@link #unbind()} when
   * all Java fields will be overwritten immediately after clearing (e.g., in factory bind methods
   * that set all fields via setters). This avoids the cost of reading each field from the
   * MemorySegment back to Java primitives only to have them overwritten a moment later.
   */
  void clearBinding();

  /**
   * Take everything from a record of a row page (FMT-272). Links, counts, names, path and revisions
   * are in the fields of the node afterwards and {@link #isBound()} is {@code false}. A text or a number
   * is read from the page when somebody asks for it, so the page has to stay open until then or until
   * the cursor leaves it.
   *
   * @param rowRecord a record of the kind of this node, whose value is not in an overflow page
   */
  default void bindRow(final RowRecord rowRecord) {
    throw new UnsupportedOperationException("A row page has no record of kind " + getKind());
  }

  /**
   * {@link #bindRow} for a node that outlives the page: everything is read at once, and nothing of the page is needed
   * afterwards.
   */
  default void copyRow(final RowRecord rowRecord) {
    bindRow(rowRecord);
  }

  /**
   * {@link #bindRow} for a node of its own that is asked for a field or two. It keeps the page and the row, and reads a
   * field from them each time somebody asks, as a node does that is bound to a slot, so {@link #isBound()} is
   * {@code true} until {@link #unbind()} or a setter reads the rest. If the page was given back before that,
   * the node fails with an {@link IllegalStateException}.
   */
  default void referToRow(final RowRecord rowRecord) {
    copyRow(rowRecord);
  }

  /**
   * Check if this node reads its fields from a page, from the memory of a slot or from a row.
   *
   * @return true if it needs the page (flyweight mode), false if everything is in Java fields or a cursor reads it
   */
  boolean isBound();

  /**
   * Check if this node is bound to a specific page MemorySegment. Used to detect cross-page bindings
   * (e.g., bound to complete page but need to rebind to modified page).
   *
   * @param page the page MemorySegment to check against
   * @return true if bound to the specified page
   */
  boolean isBoundTo(MemorySegment page);

  /**
   * The page of this node has a larger frame, which holds the same bytes at the same offsets. Only
   * valid when {@link #isBound()} is true. What was read already stays read.
   *
   * @param frame the new frame of the page
   */
  void moveToFrame(MemorySegment frame);

  /**
   * Get the slot index this node is currently bound to. Only valid when {@link #isBound()} is true.
   *
   * @return the slot index in the page directory
   */
  int getSlotIndex();

  /**
   * Estimate the serialized size of this record in bytes. Used to ensure the slotted page has enough
   * space before serialization. Structural nodes return a small constant; value nodes add their
   * payload size.
   *
   * @return conservative upper bound on serialized byte count
   */
  default int estimateSerializedSize() {
    return 256;
  }

  /**
   * Guaranteed LOWER bound on {@link #serializeToHeap}'s byte count — the size the record cannot
   * serialize below.
   *
   * <p>
   * {@link #estimateSerializedSize()} pads its metadata term to a worst case, and the pad decides
   * more than capacity: {@code KeyValueLeafPage#serializeToHeap} refuses records whose estimate
   * exceeds {@link io.sirix.page.PageConstants#MAX_RECORD_SIZE}, and a refused record is
   * re-serialized generically at commit — losing its fused directory kind and with it its membership
   * in every PAX region. On the ClickBench hits corpus that band (estimate over the cap, actual under
   * it) held 6146 of 1,000,000 records, all invisible to anchored scans. Refusals therefore key on
   * THIS bound: only a record that cannot possibly fit is turned away without attempting the write;
   * the post-write size check keeps the cap exact.
   *
   * <p>
   * The default equals the upper estimate, which keeps the refusal behavior of every node kind that
   * does not override it byte-for-byte unchanged. Value nodes whose payload dominates the record
   * should override with {@code minimalMetadataBytes + payloadLength}.
   *
   * @return a size {@code serializeToHeap} can never undercut; never larger than
   *         {@link #estimateSerializedSize()}
   */
  default int estimateSerializedSizeLowerBound() {
    return estimateSerializedSize();
  }

  /**
   * Convert a non-negative serialized-size estimate to the {@code int} API contract without wrapping.
   * Variable-sized flyweights perform their additions and multiplications in {@code long}, then use
   * this helper for the final narrowing conversion.
   *
   * @param estimatedSize non-negative serialized-size estimate computed in {@code long}
   * @return {@link Integer#MAX_VALUE} when the estimate is not representable as an {@code int},
   *         otherwise the exact estimate
   */
  static int saturatingSerializedSize(final long estimatedSize) {
    return estimatedSize >= Integer.MAX_VALUE
        ? Integer.MAX_VALUE
        : (int) estimatedSize;
  }

  /**
   * Check if this node is a write-path singleton managed by a node factory. Write singletons are
   * rebound per-access and must NOT be stored in records[].
   *
   * @return true if this is a factory-managed write singleton
   */
  default boolean isWriteSingleton() {
    return false;
  }

  /**
   * Mark this node as a write-path singleton (or clear the mark).
   *
   * @param writeSingleton true to mark as write singleton
   */
  default void setWriteSingleton(boolean writeSingleton) {
    // Default no-op; concrete types override
  }

  /**
   * Get the owning KeyValueLeafPage for resize-in-place operations. Only valid when bound
   * ({@link #isBound()} is true).
   *
   * @return the owner page, or null if not set
   */
  default KeyValueLeafPage getOwnerPage() {
    return null;
  }

  /**
   * Set the owning KeyValueLeafPage. Called after bind/serializeToHeap so resize-in-place can
   * re-serialize on width changes.
   *
   * <p>
   * A bound node without an owner is one a cursor reads: its page may be a committed one, and nobody
   * may set a field of it. The setters of the structural fields and of the name keys do not check it.
   * They need not: whoever changes a record gets it from {@code prepareRecordForModification} or a
   * node factory, which bind with an owner or return an unbound node, or installs the cursor's node
   * in the modified page first, which unbinds it.
   *
   * @param ownerPage the owner page
   */
  default void setOwnerPage(KeyValueLeafPage ownerPage) {
    // Default no-op; concrete write-singleton types override
  }

  /**
   * Create an independent snapshot copy of this node with all fields materialized. The snapshot is a
   * non-singleton DataRecord that can be safely stored in records[] without singleton aliasing
   * issues.
   *
   * @return a new DataRecord copy with all fields set
   */
  DataRecord toSnapshot();
}
