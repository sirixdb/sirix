/*
 * Copyright (c) 2011, University of Konstanz, Distributed Systems Group All rights reserved.
 *
 * Redistribution and use in source and binary forms, with or without modification, are permitted
 * provided that the following conditions are met: * Redistributions of source code must retain the
 * above copyright notice, this list of conditions and the following disclaimer. * Redistributions
 * in binary form must reproduce the above copyright notice, this list of conditions and the
 * following disclaimer in the documentation and/or other materials provided with the distribution.
 * * Neither the name of the University of Konstanz nor the names of its contributors may be used to
 * endorse or promote products derived from this software without specific prior written permission.
 *
 * THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS" AND ANY EXPRESS OR
 * IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED WARRANTIES OF MERCHANTABILITY AND
 * FITNESS FOR A PARTICULAR PURPOSE ARE DISCLAIMED. IN NO EVENT SHALL <COPYRIGHT HOLDER> BE LIABLE
 * FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES (INCLUDING,
 * BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES; LOSS OF USE, DATA, OR PROFITS;
 * OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN CONTRACT,
 * STRICT LIABILITY, OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE
 * OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
 */

package io.sirix.io;

import io.sirix.access.ResourceConfiguration;
import io.sirix.exception.SirixIOException;
import io.sirix.page.PageReference;
import io.sirix.page.interfaces.Page;
import io.sirix.node.BytesOut;
import java.lang.foreign.MemorySegment;
import java.util.function.Predicate;

import java.lang.foreign.MemorySegment;

/**
 * Interface to provide the abstract layer related to write access of the Sirix-backend.
 *
 * @author Sebastian Graf, University of Konstanz
 */
public interface Writer extends Reader {

  /** What a backend without a spill file answers. */
  String NO_SPILLED_WRITES = "This backend does not support spilled writes.";

  short PAGE_FRAGMENT_BYTE_ALIGN = 8; // Must be a power of two.

  int FLUSH_SIZE = 64_000;

  /**
   * Writing a page related to the reference.
   *
   * @param resourceConfiguration the resource configuration
   * @param pageReference that points to a page
   * @param page the page to write
   * @param bufferedBytes the bytes to write
   * @return this writer instance
   * @throws SirixIOException exception to be thrown if something bad happens
   */
  Writer write(ResourceConfiguration resourceConfiguration, PageReference pageReference, Page page,
      BytesOut<?> bufferedBytes);

  /**
   * Write beacon for the first reference.
   *
   * <p>
   * DURABILITY CONTRACT: when this method returns, the new revision is fully durable and acknowledged
   * — the data tail, the revision record, and both uber-page beacons have reached stable storage in
   * write-ahead order. Callers add NO further barrier; the commit may be acknowledged to the client
   * immediately.
   *
   * @param resourceConfiguration the resource configuration
   * @param pageReference that points to the beacon
   * @param page the page to write
   * @param bufferedBytes the bytes to write
   * @return this writer instance
   * @throws SirixIOException if an I/O error occured
   */
  Writer writeUberPageReference(ResourceConfiguration resourceConfiguration, PageReference pageReference, Page page,
      BytesOut<?> bufferedBytes);

  /**
   * Truncate to a specific revision.
   *
   * <p>
   * Callers must run this BEFORE opening anything that reads the file: it is a crash-recovery /
   * rollback operation, and any page already loaded from the discarded range stays reachable through
   * swizzled {@code PageReference}s and page guards that cache invalidation cannot follow.
   * </p>
   *
   * @param revision the revision to truncate to.
   * @return this writer instance
   */
  Writer truncateTo(int revision);

  /**
   * Recovers a frontier inherited from an earlier database instance. Validate the revision, write and
   * force each beacon in turn, then truncate. A cached beacon may be marked clean after a failed
   * force even though the device still names pages that truncation would discard.
   * {@code spec: TXN-705} clause 5
   *
   * @param revision the committed frontier read from the surviving beacon
   */
  default void recoverTo(final int revision) {
    throw new UnsupportedOperationException("Storage cannot recover a persistent frontier");
  }

  /**
   * Makes both beacon copies name the committed frontier, durably, before a truncation overwrites one
   * of them. After a power failure one copy may be damaged or a revision behind; a truncation that
   * then loses the other one would leave no beacon at all, or a frontier that is neither the old one
   * nor the target. Writes nothing when the copies agree. {@code spec: TXN-604}
   */
  default void mirrorFrontierBeacon() {
    throw new UnsupportedOperationException("Storage cannot mirror its beacon");
  }

  default void requireCompatibleRevisionRoots(final int lastRevision) {
    throw new UnsupportedOperationException("Storage cannot validate revision-root format compatibility");
  }

  /**
   * Whether {@link #truncateTo(int)} can actually roll this storage back.
   *
   * <p>
   * Ask BEFORE starting a rollback, not after. {@code truncateTo} is the last step of a sequence that
   * has already downgraded the uber-page beacons and the session's last-committed uber page — a
   * backend that discovers only there that it cannot truncate leaves the caller half-rolled-back,
   * advertising a revision whose pages were never discarded. An unsupported backend must be refused
   * while nothing has been mutated yet.
   *
   * @return {@code true} unless the backend cannot identify the pages to discard or the uber page to
   *         restore (in-memory storage)
   */
  default boolean supportsTruncateTo() {
    return true;
  }

  /**
   * Truncate, that is remove all file content.
   */
  Writer truncate();

  /**
   * Flush buffered writes from the given buffer to storage without forcing to durable storage. Used
   * by background async commit threads to batch-flush their writes.
   *
   * @param bufferedBytes the buffer containing accumulated writes
   */
  default void flushBufferedWrites(final BytesOut<?> bufferedBytes) {}

  /**
   * Whether this backend can take the pages a storage epoch flushes before the commit into a spill
   * file ({@link #writeSpilled}), so that the data file only ever receives committed pages.
   */
  default boolean supportsSpilledWrites() {
    return false;
  }

  /**
   * Append {@code page} to the spill file through {@code bufferedBytes} and give the reference a
   * spill key ({@link IOStorage#isSpillKey}). Flushed with {@link #flushSpilledBufferedWrites}; the
   * buffer must hold spilled frames only.
   */
  default Writer writeSpilled(final ResourceConfiguration resourceConfiguration, final PageReference pageReference,
      final Page page, final BytesOut<?> bufferedBytes) {
    throw new UnsupportedOperationException(NO_SPILLED_WRITES);
  }

  /** Write the buffered spilled frames out to the spill file. */
  default void flushSpilledBufferedWrites(final BytesOut<?> bufferedBytes) {}

  /**
   * Copy the spilled frame {@code pageReference} addresses into the data file through
   * {@code bufferedBytes}, exactly as {@link #write} would have appended that page, and give the
   * reference its data-file key. The page hash is unchanged.
   */
  default void copySpilledPage(final ResourceConfiguration resourceConfiguration, final PageReference pageReference,
      final BytesOut<?> bufferedBytes) {
    throw new UnsupportedOperationException(NO_SPILLED_WRITES);
  }

  /**
   * The same for a page that is changed on the way. Its checksum is that of the changed bytes.
   *
   * @param change gets the bytes of the page as they are in the spill file, behind the byte pipeline of the resource, and
   *        changes them in place. If it says {@code false}, nothing is copied and the reference keeps its spill key
   * @return what {@code change} said
   */
  default boolean copySpilledPage(final ResourceConfiguration resourceConfiguration, final PageReference pageReference,
      final BytesOut<?> bufferedBytes, final Predicate<MemorySegment> change) {
    throw new UnsupportedOperationException(NO_SPILLED_WRITES);
  }

  /**
   * Write bytes of the running transaction to the spill file at once, not through a buffer. They can
   * be written again at the same place. The caller owns the append permit, so no spilled frame is
   * buffered meanwhile.
   *
   * @param offset where the bytes were written before, or a negative number for a new place
   * @param extent the size of a new place, at least {@code length}
   * @return the offset of the place
   */
  default long writeSpilledBytes(final long offset, final MemorySegment source, final int length, final int extent) {
    throw new UnsupportedOperationException("This backend does not support spilled writes.");
  }

  /** Read bytes that {@link #writeSpilledBytes} wrote at {@code offset}. */
  default void readSpilledBytes(final long offset, final MemorySegment destination, final int length) {
    throw new UnsupportedOperationException("This backend does not support spilled writes.");
  }

  /** Forget every spilled frame (after a commit copied the live ones, or on abort). */
  default void discardSpilledWrites() {}

  /**
   * Whether pages may be written before the owning revision is published. Such a page can be read
   * back by the writing transaction, becomes part of the revision its commit publishes, and is
   * unreachable after a rollback. This is what lets a long transaction write the pages it can no
   * longer change out of memory before its final commit instead of holding them until then.
   *
   * <p>
   * It says nothing about the bytes of an aborted transaction; see
   * {@link #supportsReclaimableUncommittedWrites()}. A backend that can reclaim them can always take
   * them, which is the default. RAM and in-memory backends keep the default {@code false}.
   * </p>
   */
  default boolean supportsUncommittedWrites() {
    return supportsReclaimableUncommittedWrites();
  }

  /**
   * Whether bytes written before the owning revision is published can be safely reused after a
   * rollback.
   *
   * <p>
   * A backend that returns {@code true} derives each new writer's logical append frontier from the
   * last durable revision, so the next writer overwrites an aborted transaction's tail; the storage
   * engine drops the resource's cached pages before that reuse. Append-at-physical-size backends
   * leave the tail unreachable in the file and in-memory backends take no such pages; both keep the
   * default {@code false}. Whether a backend takes such pages at all is
   * {@link #supportsUncommittedWrites()}.
   * </p>
   */
  default boolean supportsReclaimableUncommittedWrites() {
    return false;
  }

  /**
   * Force all pending writes to durable storage. This is a single fsync barrier that ensures all
   * written data is persisted. Should be called once at the end of a commit after all pages and
   * uberpage beacons are written.
   *
   * @throws SirixIOException if an I/O error occurs during force
   */
  void forceAll();

}
