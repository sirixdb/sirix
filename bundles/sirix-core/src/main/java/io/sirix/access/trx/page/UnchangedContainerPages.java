/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.page;

import io.sirix.access.ResourceConfiguration;
import io.sirix.io.IOStorage;
import io.sirix.node.MemorySegmentBytesOut;
import io.sirix.page.PagePersister;
import io.sirix.page.PageReference;
import io.sirix.page.RevisionRootPage;
import io.sirix.page.SerializationType;
import io.sirix.page.interfaces.Page;
import io.sirix.settings.Constants;
import org.jspecify.annotations.Nullable;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.foreign.MemorySegment;
import java.util.List;

import static java.util.Objects.requireNonNull;

/**
 * TXN-312: decides at commit whether a container page of the new revision root would be written
 * with the image its predecessor already has in the store.
 *
 * <p>
 * The decision is made on the two serialized images, never on which code path touched the
 * container: a getter of the writing transaction cannot tell a read from a write, so the
 * transaction holds a private copy of every container it touched. The predecessor is never read
 * again for it: whoever logs a container hands the stored one over at that moment, as the page the
 * private copy was made from ({@link #keepStoredPage}) or, for a container that is changed in
 * place, as its image before the first change ({@link #keepStoredImage}). A container nobody handed
 * over is written.
 * </p>
 *
 * <p>
 * One instance belongs to one writer.
 * </p>
 */
final class UnchangedContainerPages {

  /** Container images are tens to a few hundred bytes; the scratch grows when one is larger. */
  private static final int INITIAL_SCRATCH_BYTES = 256;

  private static final PagePersister PAGE_PERSISTER = new PagePersister();

  /**
   * Holds one image at a time, or the two of one comparison. Per thread and not per writer: every
   * commit opens a new writer, and nothing outlives the call that fills it.
   */
  private static final ThreadLocal<MemorySegmentBytesOut> SCRATCH =
      ThreadLocal.withInitial(() -> MemorySegmentBytesOut.synchronousScratch(INITIAL_SCRATCH_BYTES));

  private final ResourceConfiguration resourceConfiguration;

  private final RevisionRootPage representedRoot;

  private final RevisionRootPage newRoot;

  /**
   * What the store holds for a slot of the new revision root: the page ({@link Page}), its image
   * ({@code byte[]}), or nothing.
   */
  private final Object[] stored = new Object[RevisionRootPage.REVISION_ROOT_PAGE_REFERENCE_COUNT];

  /**
   * @param resourceConfiguration the resource configuration
   * @param representedRoot the revision root the transaction is derived from
   * @param newRoot the revision root of the transaction; the same object for the bootstrap revision
   */
  UnchangedContainerPages(final ResourceConfiguration resourceConfiguration, final RevisionRootPage representedRoot,
      final RevisionRootPage newRoot) {
    this.resourceConfiguration = requireNonNull(resourceConfiguration);
    this.representedRoot = requireNonNull(representedRoot);
    this.newRoot = requireNonNull(newRoot);
  }

  /**
   * Hand over the stored page a private copy was made from, before the copy is logged. The page must
   * not be changed as long as this writer lives. Costs one reference.
   *
   * @param reference the reference of the new revision root the container is logged under
   * @param storedPage the page as it was read from the store
   */
  void keepStoredPage(final PageReference reference, final Page storedPage) {
    requireNonNull(storedPage);
    if (namesPredecessor(reference)) {
      stored[newRoot.offsetOfReference(reference)] = storedPage;
    }
  }

  /**
   * Hand over a container that the transaction changes in place, before it is logged and before its
   * first change: its image is taken now.
   *
   * @param reference the reference of the new revision root the container is logged under
   * @param container the container as it was read from the store
   */
  void keepStoredImage(final PageReference reference, final Page container) {
    requireNonNull(container);
    if (namesPredecessor(reference)) {
      final MemorySegmentBytesOut image = clearedScratch();
      serialize(image, container);
      stored[newRoot.offsetOfReference(reference)] = image.toByteArray();
    }
  }

  /**
   * Whether {@code reference} still names the page the represented revision stores in its slot. A
   * container this transaction itself flushed has another key and is no predecessor.
   */
  private boolean namesPredecessor(final PageReference reference) {
    final PageReference predecessor = predecessorOf(representedRoot, newRoot, reference);
    return predecessor != null && predecessor.getKey() == reference.getKey();
  }

  /**
   * Let {@code reference} name the stored predecessor of {@code container} if the commit would write
   * the same image again. Reads no page.
   *
   * @param reference the reference of the new revision root that holds the container
   * @param container the container page the commit is about to write
   * @return {@code true} if the reference now names the stored page and nothing is to be written;
   *         {@code false} if the images differ or the stored container was not handed over
   */
  boolean keepsPredecessor(final PageReference reference, final Page container) {
    requireNonNull(container);
    final PageReference predecessor = predecessorOf(representedRoot, newRoot, reference);
    if (predecessor == null) {
      return false;
    }
    final Object storedContainer = stored[newRoot.offsetOfReference(reference)];
    if (storedContainer == null || !hasImageOf(container, storedContainer)) {
      return false;
    }
    referToStoredPage(reference, predecessor);
    return true;
  }

  /**
   * Whether the commit writes a page below {@code container}. Such a page gets a new key, so the
   * container's image changes and no comparison is needed. The test is the one {@link Page#commit}
   * uses to descend into a child.
   *
   * @param container the container page about to be committed
   * @return {@code true} if a page below the container is part of this commit
   */
  static boolean hasChildInCommit(final Page container) {
    final List<PageReference> references = container.getReferences();
    for (int i = 0, size = references.size(); i < size; i++) {
      final PageReference child = references.get(i);
      // A container of more than 1,008 indexes answers its slots without an index as null.
      if (child != null && (child.getLogKey() != Constants.NULL_ID_INT || IOStorage.isSpillKey(child.getKey()))) {
        return true;
      }
    }
    return false;
  }

  /**
   * The reference under which the revision the transaction is derived from stores the page that
   * {@code reference} holds in the new revision root.
   *
   * @param representedRoot the revision root the transaction is derived from
   * @param newRoot the revision root being committed
   * @param reference a reference of {@code newRoot}
   * @return the stored predecessor, or {@code null} if the page has none: the bootstrap revision, a
   *         reference that is not a slot of the new root, or a slot the predecessor never stored
   */
  static @Nullable PageReference predecessorOf(final RevisionRootPage representedRoot, final RevisionRootPage newRoot,
      final PageReference reference) {
    if (representedRoot == newRoot) {
      return null;
    }
    final int offset = newRoot.offsetOfReference(reference);
    if (offset == RevisionRootPage.NO_SLOT) {
      return null;
    }
    final PageReference predecessor = representedRoot.referenceAtOffset(offset);
    // The represented root is a committed page: a slot it filled names a stored page or nothing.
    return predecessor == null || predecessor.getKey() == Constants.NULL_ID_LONG
        ? null
        : predecessor;
  }

  /**
   * Let {@code reference} name the stored page of {@code predecessor}: the same key and the same
   * checksum, or no checksum if the predecessor has none. The reference of a new revision root
   * usually still carries that checksum from the root it was copied from; it is set here so that the
   * rule does not depend on it.
   *
   * @param reference the reference of the new revision root
   * @param predecessor the stored predecessor, from {@link #predecessorOf}
   */
  private static void referToStoredPage(final PageReference reference, final PageReference predecessor) {
    reference.setKey(predecessor.getKey());
    reference.copyHashFrom(predecessor);
  }

  private boolean hasImageOf(final Page container, final Object storedContainer) {
    final MemorySegmentBytesOut images = clearedScratch();
    serialize(images, container);
    final long containerBytes = images.writePosition();
    if (storedContainer instanceof Page storedPage) {
      serialize(images, storedPage);
    } else {
      images.write((byte[]) storedContainer);
    }
    final MemorySegment written = images.getDestination();
    // -1 only for two ranges of the same length and content; a proper prefix answers its length.
    return MemorySegment.mismatch(written, 0L, containerBytes, written, containerBytes, written.byteSize()) == -1L;
  }

  private void serialize(final MemorySegmentBytesOut sink, final Page page) {
    try {
      PAGE_PERSISTER.serializePage(resourceConfiguration, sink, page, SerializationType.DATA);
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private static MemorySegmentBytesOut clearedScratch() {
    final MemorySegmentBytesOut bytes = SCRATCH.get();
    bytes.clear();
    return bytes;
  }
}
