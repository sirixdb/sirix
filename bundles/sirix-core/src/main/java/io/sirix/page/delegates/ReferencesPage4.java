/*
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

package io.sirix.page.delegates;

import io.sirix.node.BytesIn;
import io.sirix.node.BytesOut;
import io.sirix.page.DeserializedReferencesPage4Tuple;
import io.sirix.page.PageReference;
import io.sirix.page.RetainedHeap;
import io.sirix.page.SerializationType;
import io.sirix.page.interfaces.Page;
import io.sirix.utils.ToStringHelper;
import it.unimi.dsi.fastutil.shorts.ShortArrayList;
import it.unimi.dsi.fastutil.shorts.ShortList;
import org.jspecify.annotations.Nullable;

import java.util.ArrayList;
import java.util.List;

/**
 * Class to provide basic reference handling functionality.
 */
public final class ReferencesPage4 implements Page {

  /**
   * Page reference 1.
   */
  private final List<PageReference> references;

  /**
   * Page reference 4.
   */
  private final ShortList offsets;

  /**
   * Constructor to initialize instance.
   */
  public ReferencesPage4() {
    references = new ArrayList<>(4);
    offsets = new ShortArrayList(4);
  }

  /**
   * Constructor to initialize instance.
   *
   * @param in input stream to read from
   * @param type the serialization type
   */
  public ReferencesPage4(final BytesIn<?> in, final SerializationType type) {
    final DeserializedReferencesPage4Tuple tuple = type.deserializeReferencesPage4(in);
    references = tuple.references();
    offsets = tuple.offsets();
  }

  /**
   * Constructor to initialize instance.
   *
   * @param pageToClone committed page
   */
  public ReferencesPage4(final ReferencesPage4 pageToClone) {
    references = new ArrayList<>(4);
    offsets = new ShortArrayList(4);

    final var otherOffsets = pageToClone.getOffsets();

    for (int offset = 0, size = otherOffsets.size(); offset < size; offset++) {
      offsets.add(otherOffsets.getShort(offset));
      // Route through the PageReference copy constructor: it copies the page hash (a manual
      // field-by-field copy dropped hashInBytes, silently disabling checksum verification for
      // unchanged children in every CoW'd revision), copies the fragment list freshly, and nulls
      // the swizzled pointer when the reference is resolvable via logKey/disk key (an eagerly
      // copied pointer can go stale and be read after free through recycled frames).
      references.add(new PageReference(pageToClone.getReferences().get(offset)));
    }
  }

  public ShortList getOffsets() {
    return offsets;
  }

  @Override
  public List<PageReference> getReferences() {
    return references;
  }

  @Override
  public long retainedHeapBytes() {
    // The page, the list of offsets with its array, and the list of references.
    return 3L * RetainedHeap.OBJECT_BYTES + RetainedHeap.ofReferenceList(references)
        + RetainedHeap.ofReferences(references);
  }

  /** Serialize the retained compact lists through the trusted codec without intermediary views. */
  public void serializeReferences(final BytesOut<?> sink, final SerializationType type) {
    type.serializeReferencesPage4(sink, references, offsets);
  }

  /**
   * Get page reference of given offset.
   *
   * @param offset offset of page reference
   * @return {@link PageReference} at given offset
   */
  @Override
  public PageReference getOrCreateReference(final int offset) {
    // Search for existing offset and return corresponding reference
    for (int i = 0, count = offsets.size(); i < count; i++) {
      if (offsets.getShort(i) == offset) {
        return references.get(i);
      }
    }

    // Not found - create new reference if space available
    if (offsets.size() < 4) {
      offsets.add((short) offset);
      final var newReference = new PageReference();
      references.add(newReference);
      return newReference;
    }

    return null;
  }

  public @Nullable PageReference referenceAtOffset(final int offset) {
    for (int index = 0, count = offsets.size(); index < count; index++) {
      if (offsets.getShort(index) == offset) {
        return references.get(index);
      }
    }
    return null;
  }

  @Override
  public boolean setOrCreateReference(final int offset, final PageReference pageReference) {
    for (int i = 0, count = offsets.size(); i < count; i++) {
      if (offsets.getShort(i) == offset) {
        references.set(i, pageReference);
        return false;
      }
    }

    if (offsets.size() < 4) {
      offsets.add((short) offset);
      references.add(pageReference);
      return false;
    }

    return true;
  }

  // NullAway 0.13.x crashes analyzing the short->int widening in this loop
  // (ClassCastException: WideningConversionNode vs MethodInvocationNode); suppress until fixed
  // upstream (https://github.com/uber/NullAway).
  @SuppressWarnings("NullAway")
  @Override
  public String toString() {
    final ToStringHelper helper = ToStringHelper.of(this);
    for (final int offset : offsets) {
      helper.add("offset", offset);
    }
    for (final PageReference ref : references) {
      helper.add("reference", ref);
    }
    return helper.toString();
  }

  @Override
  public void close() {
    offsets.clear();
    references.clear();
  }
}
