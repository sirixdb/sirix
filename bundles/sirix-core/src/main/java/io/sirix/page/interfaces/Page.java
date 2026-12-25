/**
 * Copyright (c) 2011, University of Konstanz, Distributed Systems Group All rights reserved.
 * <p>
 * Redistribution and use in source and binary forms, with or without modification, are permitted
 * provided that the following conditions are met: * Redistributions of source code must retain the
 * above copyright notice, this list of conditions and the following disclaimer. * Redistributions
 * in binary form must reproduce the above copyright notice, this list of conditions and the
 * following disclaimer in the documentation and/or other materials provided with the distribution.
 * * Neither the name of the University of Konstanz nor the names of its contributors may be used to
 * endorse or promote products derived from this software without specific prior written permission.
 * <p>
 * THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS" AND ANY EXPRESS OR
 * IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED WARRANTIES OF MERCHANTABILITY AND
 * FITNESS FOR A PARTICULAR PURPOSE ARE DISCLAIMED. IN NO EVENT SHALL <COPYRIGHT HOLDER> BE LIABLE
 * FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES (INCLUDING,
 * BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES; LOSS OF USE, DATA, OR PROFITS;
 * OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN CONTRACT,
 * STRICT LIABILITY, OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE
 * OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
 */
package io.sirix.page.interfaces;

import io.sirix.api.StorageEngineWriter;
import io.sirix.io.IOStorage;
import io.sirix.page.PageReference;
import io.sirix.page.RetainedHeap;
import io.sirix.settings.Constants;

import java.util.List;

/**
 * Page interface all pages have to implement.
 *
 * @author Sebastian Graf, University of Konstanz
 * @author Johannes Lichtenberger
 */
public interface Page extends AutoCloseable {

  /**
   * Get all page references.
   *
   * @return all page references
   */
  List<PageReference> getReferences();

  /**
   * Number of page references — equivalent to {@code getReferences().size()} but allowed to skip
   * building the list when the implementation knows the count directly. This is a cardinality, not a
   * highest-addressed-slot bound: sparse reference pages may contain one reference at slot 911 and
   * therefore report {@code 1}. Code resolving an externally assigned slot must use the page type's
   * exact-slot accessor instead of comparing the slot number with this count. The default
   * implementation is the safe cardinality fallback for implementations that materialise the list
   * lazily (for example {@link io.sirix.index.hot.page.HOTIndirectPage} or
   * {@code FullReferencesPage}).
   *
   * @return the number of references
   */
  default int getReferencesCount() {
    return getReferences().size();
  }

  /**
   * The Java heap this page keeps alive by itself, in bytes: the page, its references and their
   * fragment lists, but no page a reference points at. An upper bound that costs one pass over the
   * references, for the byte budget of the page cache; never called on a read of a cached page.
   *
   * @return the retained bytes
   */
  default long retainedHeapBytes() {
    final List<PageReference> references = getReferences();
    return RetainedHeap.OBJECT_BYTES + RetainedHeap.ofReferenceArray(references.size())
        + RetainedHeap.ofReferences(references);
  }

  /**
   * Whether every reference of this page leads to a record page, so that the page neither keeps
   * another parent page alive nor grows while it is cached. A page answers {@code false} unless it is
   * known; the page cache then has to look at its references.
   *
   * @return {@code true} if it is known that no reference points at a parent page
   */
  default boolean pointsAtRecordPagesOnly() {
    return false;
  }

  /**
   * Commit page.
   *
   * @param storageEngineWriter {@link StorageEngineWriter} implementation
   */
  default void commit(StorageEngineWriter storageEngineWriter) {
    final var references = getReferences();
    // final var log = storageEngineWriter.getLog();
    // final List<CompletableFuture<Void>> futures = new ArrayList<>(references.size());
    // for (final PageReference reference : references) {
    // if (reference != null && (reference.getLogKey() != Constants.NULL_ID_INT
    // || reference.getPersistentLogKey() != Constants.NULL_ID_LONG)) {
    // final PageContainer container = log.get(reference, storageEngineWriter);
    //
    // assert container != null;
    //
    // final Page page = container.getModified();
    //
    // assert page != null;
    //
    // if (page instanceof UnorderedKeyValuePage unorderedKeyValuePage) {
    // final var byteBufferBytes = Bytes.elasticByteBuffer(10_000);
    // futures.add(CompletableFuture.runAsync(() -> unorderedKeyValuePage.serialize(byteBufferBytes,
    // SerializationType.DATA)));
    // }
    // }
    // }
    //
    // CompletableFuture.allOf(futures.toArray(new CompletableFuture[futures.size()])).join();

    for (final PageReference reference : references) {
      // A child that left the log has nothing to serialize, unless a storage epoch spilled it: the
      // commit then copies its frame into the data file and finalizes its key.
      if (reference.getLogKey() != Constants.NULL_ID_INT || IOStorage.isSpillKey(reference.getKey())) {
        storageEngineWriter.commit(reference);
      }
    }
  }

  /**
   * Get the {@link PageReference} at the specified offset
   *
   * @param offset the offset
   * @return the {@link PageReference} at the specified offset
   */
  PageReference getOrCreateReference(int offset);

  /**
   * Set the reference at the specified offset
   *
   * @param offset the offset
   * @param pageReference the page reference
   * @return {@code true}, if the page is already full, {@code false} otherwise
   */
  boolean setOrCreateReference(int offset, PageReference pageReference);

  @Override
  default void close() {
    // Nothing to do.
  }

  default boolean isClosed() {
    return false;
  }
}
