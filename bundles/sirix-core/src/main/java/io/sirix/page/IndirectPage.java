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

package io.sirix.page;

import io.sirix.page.delegates.BitmapReferencesPage;
import io.sirix.page.delegates.FullReferencesPage;
import io.sirix.page.delegates.ReferencesPage4;
import io.sirix.page.interfaces.Page;
import io.sirix.settings.Constants;
import org.jspecify.annotations.Nullable;

import java.util.Objects;

/**
 * Bitmap based indirect page holds a set of references to build a reference tree.
 */
public final class IndirectPage extends AbstractForwardingPage {

  /**
   * The reference delegate.
   */
  private Page delegate;

  /** Set once and never cleared, so a reader that misses it only leaves the page to a full look. */
  private boolean pointsAtRecordPagesOnly;

  /**
   * Create indirect page.
   */
  public IndirectPage() {
    delegate = new ReferencesPage4();
  }

  /**
   * Read indirect page deserialized.
   *
   * @param delegate The reference delegate.
   */
  public IndirectPage(final Page delegate) {
    this.delegate = delegate;
  }

  /**
   * Clone indirect page.
   *
   * @param page {@link IndirectPage} to clone
   * @throws IllegalStateException if the delegate type is unknown and cannot be copied
   */
  public IndirectPage(final IndirectPage page) {
    pointsAtRecordPagesOnly = false; // a writer changes the copy, so a read has to find out again
    final Page pageDelegate = page.delegate();

    if (pageDelegate instanceof ReferencesPage4 ref) {
      delegate = new ReferencesPage4(ref);
    } else if (pageDelegate instanceof BitmapReferencesPage bmp) {
      delegate = new BitmapReferencesPage(pageDelegate, bmp.getBitmap());
    } else if (pageDelegate instanceof FullReferencesPage full) {
      delegate = new FullReferencesPage(full);
    } else {
      throw new IllegalStateException(
          "Unknown IndirectPage delegate type, cannot clone: " + pageDelegate.getClass().getName());
    }
  }

  @Override
  protected Page delegate() {
    return delegate;
  }

  @Override
  public boolean pointsAtRecordPagesOnly() {
    return pointsAtRecordPagesOnly;
  }

  /**
   * A read reached a record page through this page, which is therefore of the last level of its trie.
   * A trie grows at its root, so the page stays on that level.
   */
  // spec: MEM-303
  public void reachedRecordPage() {
    if (!pointsAtRecordPagesOnly) { // readers share the page: write its cache line once
      pointsAtRecordPagesOnly = true;
    }
  }

  @Override
  public boolean setOrCreateReference(int offset, PageReference pageReference) {
    delegate = PageUtils.setReference(delegate, offset, pageReference);

    return false;
  }

  @Override
  public PageReference getOrCreateReference(int offset) {
    PageReference reference = super.getOrCreateReference(offset);

    if (reference == null) {
      if (delegate instanceof ReferencesPage4) {
        delegate = new BitmapReferencesPage(Constants.INP_REFERENCE_COUNT, (ReferencesPage4) delegate());
        reference = delegate.getOrCreateReference(offset);
      } else if (delegate instanceof BitmapReferencesPage) {
        delegate = new FullReferencesPage((BitmapReferencesPage) delegate());
        reference = delegate.getOrCreateReference(offset);
      }
    }

    if (reference == null) {
      throw new IllegalStateException("Failed to create page reference at offset " + offset + " (delegate type: "
          + delegate.getClass().getSimpleName() + ")");
    }

    return reference;
  }

  public @Nullable PageReference referenceAt(final int offset) {
    Objects.checkIndex(offset, Constants.INP_REFERENCE_COUNT);
    final PageReference reference = switch (delegate) {
      case ReferencesPage4 references -> references.referenceAtOffset(offset);
      case BitmapReferencesPage references -> references.referenceAtOffset(offset);
      case FullReferencesPage references -> references.referenceAt(offset);
      default ->
        throw new IllegalStateException("Unknown IndirectPage delegate type: " + delegate.getClass().getName());
    };
    return reference == null || reference.isVirginStructuralPlaceholder()
        ? null
        : reference;
  }

  /**
   * Allocation-free bottom-up spill proof for every materialized child reference.
   *
   * <p>
   * The full delegate needs a special path: {@link FullReferencesPage#getReferences()} creates an
   * {@code Arrays.asList} wrapper, and its copy constructor represents unused positions as virgin
   * {@link PageReference} objects rather than {@code null}. Sparse delegates already expose their
   * retained list directly. Any non-virgin slot must resolve to a durable, unclaimed offset.
   * </p>
   *
   * @return {@code true} if this page can be serialized without recursing into a child
   */
  public boolean allChildReferencesDurableAndUnclaimed() {
    if (delegate instanceof FullReferencesPage fullReferencesPage) {
      final int referenceCount = fullReferencesPage.getReferencesCount();
      for (int i = 0; i < referenceCount; i++) {
        final PageReference reference = fullReferencesPage.referenceAt(i);
        if (reference != null && !reference.isVirginStructuralPlaceholder()
            && !reference.refreshesToUnclaimedDurableReference()) {
          return false;
        }
      }
      return true;
    }

    final var references = delegate.getReferences();
    for (int i = 0; i < references.size(); i++) {
      final PageReference reference = references.get(i);
      if (reference != null && !reference.isVirginStructuralPlaceholder()
          && !reference.refreshesToUnclaimedDurableReference()) {
        return false;
      }
    }
    return true;
  }
}
