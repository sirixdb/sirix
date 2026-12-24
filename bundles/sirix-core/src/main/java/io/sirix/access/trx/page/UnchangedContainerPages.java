/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.page;

import io.sirix.access.ResourceConfiguration;
import io.sirix.io.IOStorage;
import io.sirix.io.Reader;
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
 * transaction holds a private copy of every container it touched. One instance belongs to one
 * writer and is used by its committing thread only; the scratch is reused between containers and
 * commits.
 * </p>
 */
final class UnchangedContainerPages {

  /** Container images are a few hundred bytes; the scratch holds both images of one comparison. */
  private static final int INITIAL_SCRATCH_BYTES = 1024;

  private final PagePersister pagePersister = new PagePersister();

  private @Nullable MemorySegmentBytesOut scratch;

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
      if (child.getLogKey() != Constants.NULL_ID_INT || IOStorage.isSpillKey(child.getKey())) {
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
  static void referToStoredPage(final PageReference reference, final PageReference predecessor) {
    reference.setKey(predecessor.getKey());
    reference.copyHashFrom(predecessor);
  }

  /**
   * Whether {@code container} serializes to the image stored under {@code predecessor}. Reads exactly
   * one page.
   *
   * @param reader the storage the predecessor is read from
   * @param resourceConfiguration the resource configuration
   * @param container the container page the commit is about to write
   * @param predecessor the stored predecessor, from {@link #predecessorOf}
   * @return {@code true} if both images are byte-identical
   */
  boolean hasImageOf(final Reader reader, final ResourceConfiguration resourceConfiguration, final Page container,
      final PageReference predecessor) {
    requireNonNull(container);
    // A detached reference: the read must not swizzle a page into the committed root.
    final PageReference stored = new PageReference().setKey(predecessor.getKey());
    stored.copyHashFrom(predecessor);
    final Page predecessorPage = reader.read(stored, resourceConfiguration);

    MemorySegmentBytesOut images = scratch;
    if (images == null) {
      images = MemorySegmentBytesOut.synchronousScratch(INITIAL_SCRATCH_BYTES);
      scratch = images;
    } else {
      images.clear();
    }
    try {
      pagePersister.serializePage(resourceConfiguration, images, container, SerializationType.DATA);
      final long containerBytes = images.writePosition();
      pagePersister.serializePage(resourceConfiguration, images, predecessorPage, SerializationType.DATA);
      final MemorySegment written = images.getDestination();
      // -1 only for two ranges of the same length and content; a proper prefix answers its length.
      return MemorySegment.mismatch(written, 0L, containerBytes, written, containerBytes, written.byteSize()) == -1L;
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }
}
