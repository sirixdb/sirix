/*
 * Copyright (c) 2018, Sirix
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
package io.sirix.page;

import it.unimi.dsi.fastutil.shorts.ShortArrayList;
import it.unimi.dsi.fastutil.shorts.ShortList;
import io.sirix.node.BytesIn;
import io.sirix.node.BytesOut;
import io.sirix.utils.GapList;
import io.sirix.settings.Constants;

import java.util.ArrayList;
import java.util.BitSet;
import java.util.List;

/**
 * Defines the serialization/deserialization type.
 *
 * @author Johannes Lichtenberger <a href="mailto:lichtenberger.johannes@gmail.com">mail</a>
 */
public enum SerializationType {

  /**
   * The actual data.
   */
  DATA {
    @Override
    public void serializeBitmapReferencesPage(BytesOut<?> out, List<PageReference> pageReferences, BitSet bitmap) {
      assert out != null;
      assert pageReferences != null;

      serializeBitSet(out, bitmap);
      writeReferenceBlock(out, pageReferences);
    }

    @Override
    public void serializeReferencesPage4(BytesOut<?> out, List<PageReference> pageReferences, ShortList offsets) {
      out.writeByte((byte) pageReferences.size());
      writeReferenceBlock(out, pageReferences);
      for (int index = 0; index < offsets.size(); index++) {
        out.writeShort(offsets.getShort(index));
      }
    }

    @Override
    public DeserializedBitmapReferencesPageTuple deserializeBitmapReferencesPage(final int referenceCount,
        final BytesIn<?> in) {
      assert in != null;

      final BitSet bitmap = deserializeBitSet(in);
      if (bitmap.length() > referenceCount) {
        throw new IllegalStateException(FormatReservations.refusedReferenceSlotMessage(referenceCount,
            bitmap.get(FormatReservations.RESERVED_REVISION_ROOT_SLOT_ERASURE_LOG),
            "Unknown reference slot " + (bitmap.length() - 1) + " (known slot count " + referenceCount + ")"));
      }
      FormatReservations.refuseRetiredReferenceSlot(referenceCount,
          bitmap.get(FormatReservations.RETIRED_REVISION_ROOT_SLOT_1));
      final int length = bitmap.cardinality();
      final GapList<PageReference> references = new GapList<>(length);
      readReferenceBlock(in, length, references);
      return new DeserializedBitmapReferencesPageTuple(references, bitmap);
    }

    @Override
    public DeserializedReferencesPage4Tuple deserializeReferencesPage4(BytesIn<?> in) {
      final int size = in.readByte() & 0xFF;
      if (size > FOUR_REFERENCES) {
        throw new IllegalStateException(
            "Corrupt parent page: " + size + " references in a body of at most " + FOUR_REFERENCES);
      }
      final List<PageReference> pageReferences = new ArrayList<>(FOUR_REFERENCES);
      final ShortList offsets = new ShortArrayList(FOUR_REFERENCES);
      readReferenceBlock(in, size, pageReferences);
      for (int i = 0; i < size; i++) {
        offsets.add(in.readShort());
      }
      return new DeserializedReferencesPage4Tuple(pageReferences, offsets);
    }

    @Override
    public void serializeFullReferencesPage(BytesOut<?> out, PageReference[] pageReferences) {
      serializeReferencePresence(out, pageReferences);
      long summary = 0;
      boolean present = false;
      for (final PageReference pageReference : pageReferences) {
        if (pageReference != null) {
          summary = ReferenceBlock.summarize(summary, pageReference);
          present = true;
        }
      }
      if (!present) {
        return;
      }
      ReferenceBlock.writeHeader(out, summary);
      for (final PageReference pageReference : pageReferences) {
        if (pageReference != null) {
          ReferenceBlock.writeReference(out, summary, pageReference);
        }
      }
    }

    @Override
    public PageReference[] deserializeFullReferencesPage(BytesIn<?> in) {
      final PageReference[] references = new PageReference[Constants.INP_REFERENCE_COUNT];
      final BitSet bitSet = deserializeBitSet(in);
      if (bitSet.length() > references.length) {
        throw new IllegalStateException(
            "Corrupt parent page: slot " + (bitSet.length() - 1) + " in a body of " + references.length + " slots");
      }
      int slot = bitSet.nextSetBit(0);
      if (slot < 0) {
        return references;
      }
      final long base = ReferenceBlock.readBase(in);
      final int form = ReferenceBlock.readHashForm(in);
      int seen = 0;
      for (; slot >= 0; slot = bitSet.nextSetBit(slot + 1)) {
        final PageReference pageReference = new PageReference();
        seen |= ReferenceBlock.readReference(in, base, form, pageReference);
        references[slot] = pageReference;
      }
      ReferenceBlock.finish(base, form, seen);
      return references;
    }
  };

  /** The most references that a four-slot body holds. */
  private static final int FOUR_REFERENCES = 4;

  /**
   * The most older fragments a page reference can name: their number is stored in one byte. Writers
   * bound the chain by it (VER-307).
   */
  public static final int MAX_OLDER_FRAGMENTS = 255;

  /** Hash form of a page reference that carries no hash (FMT-207). */
  public static final int HASH_FORM_NONE = 0;

  /**
   * Hash form of the overflow references of a page: an eight-byte XXH3-64 hash for each (FMT-249).
   * Form 2 is {@link FormatReservations#RESERVED_HASH_FORM_DIGEST_256}; every form without a constant
   * is unknown.
   */
  public static final int HASH_FORM_XXH3_64 = 1;

  /**
   * Hash form of a reference block: an eight-byte XXH3-64 hash for the newest fragment of a child and
   * none for its older ones, which stand in the newest one (FMT-228, FMT-249).
   */
  public static final int HASH_FORM_XXH3_64_OF_HEAD = 3;

  /**
   * Write the reference block (FMT-228) of the references of a bitmap or four-slot body. A body
   * without references has no block.
   */
  private static void writeReferenceBlock(final BytesOut<?> out, final List<PageReference> pageReferences) {
    final int size = pageReferences.size();
    if (size == 0) {
      return;
    }
    long summary = 0;
    for (int index = 0; index < size; index++) {
      summary = ReferenceBlock.summarize(summary, pageReferences.get(index));
    }
    ReferenceBlock.writeHeader(out, summary);
    for (int index = 0; index < size; index++) {
      ReferenceBlock.writeReference(out, summary, pageReferences.get(index));
    }
  }

  /** Read a reference block of {@code count} children and append them to {@code references}. */
  private static void readReferenceBlock(final BytesIn<?> in, final int count, final List<PageReference> references) {
    if (count <= 0) {
      return;
    }
    final long base = ReferenceBlock.readBase(in);
    final int form = ReferenceBlock.readHashForm(in);
    int seen = 0;
    for (int index = 0; index < count; index++) {
      final PageReference reference = new PageReference();
      seen |= ReferenceBlock.readReference(in, base, form, reference);
      references.add(reference);
    }
    ReferenceBlock.finish(base, form, seen);
  }

  public static void serializeBitSet(BytesOut<?> out, final BitSet bitmap) {
    final int byteLength = Math.toIntExact((bitmap.length() + 7L) >>> 3);
    if (byteLength > Short.MAX_VALUE) {
      throw new IllegalStateException("Bitmap wire length exceeds signed-short limit: " + byteLength);
    }
    out.writeShort((short) byteLength);

    int nextSetBit = bitmap.nextSetBit(0);
    for (int byteIndex = 0; byteIndex < byteLength; byteIndex++) {
      final int byteStartBit = byteIndex << 3;
      final int byteEndBit = byteStartBit + Byte.SIZE;
      int byteValue = 0;
      while (nextSetBit >= byteStartBit && nextSetBit < byteEndBit) {
        byteValue |= 1 << (nextSetBit - byteStartBit);
        nextSetBit = bitmap.nextSetBit(nextSetBit + 1);
      }
      out.writeByte((byte) byteValue);
    }
  }

  /** Serialize a full delegate's presence bitmap directly from indexed references. */
  private static void serializeReferencePresence(final BytesOut<?> out, final PageReference[] references) {
    int lastPresent = references.length - 1;
    while (lastPresent >= 0 && references[lastPresent] == null) {
      lastPresent--;
    }
    final int byteLength = lastPresent < 0
        ? 0
        : (lastPresent >>> 3) + 1;
    out.writeShort((short) byteLength);
    for (int byteIndex = 0; byteIndex < byteLength; byteIndex++) {
      final int referenceBase = byteIndex << 3;
      final int referenceEnd = Math.min(referenceBase + Byte.SIZE, references.length);
      int byteValue = 0;
      for (int referenceIndex = referenceBase; referenceIndex < referenceEnd; referenceIndex++) {
        if (references[referenceIndex] != null) {
          byteValue |= 1 << (referenceIndex - referenceBase);
        }
      }
      out.writeByte((byte) byteValue);
    }
  }

  /**
   * Read a bitmap that {@link #serializeBitSet} wrote. Its last byte holds the highest set bit, so a
   * last byte of zero is not the form a writer emits (FMT-207).
   *
   * @throws IllegalStateException if the length is negative or the last byte is zero
   */
  public static BitSet deserializeBitSet(BytesIn<?> in) {
    final int len = in.readShort();
    if (len < 0) {
      throw new IllegalStateException("Corrupt slot bitmap: a length of " + len + " bytes");
    }
    final var bytes = new byte[len];
    in.read(bytes);
    if (len != 0 && bytes[len - 1] == 0) {
      throw new IllegalStateException("Corrupt slot bitmap: the last of its " + len + " bytes is zero");
    }
    return BitSet.valueOf(bytes);
  }

  /**
   * Serialize all page references.
   *
   * @param out the output
   * @param pageReferences the page references
   * @param bitmap the bitmap
   * @throws SirixIOException if an I/O error occurs.
   */
  public abstract void serializeBitmapReferencesPage(BytesOut<?> out, List<PageReference> pageReferences,
      BitSet bitmap);

  /**
   * Serialize all page references.
   *
   * @param out the output
   * @param pageReferences the page references
   * @param offsets the offset indexes
   * @throws SirixIOException if an I/O error occurs.
   */
  public abstract void serializeReferencesPage4(BytesOut<?> out, List<PageReference> pageReferences, ShortList offsets);

  /**
   * Deserialize all page references.
   *
   * @param referenceCount the number of references
   * @param in the input
   * @return the in-memory instances
   */
  public abstract DeserializedBitmapReferencesPageTuple deserializeBitmapReferencesPage(int referenceCount,
      BytesIn<?> in);

  /**
   * Deserialize all page references.
   *
   * @param in the input
   * @return the in-memory instances
   */
  public abstract DeserializedReferencesPage4Tuple deserializeReferencesPage4(BytesIn<?> in);

  /**
   * Serialize all page references.
   *
   * @param out the output
   * @param pageReferences the page references
   * @throws SirixIOException if an I/O error occurs.
   */
  public abstract void serializeFullReferencesPage(BytesOut<?> out, PageReference[] pageReferences);

  /**
   * Deserialize all page references.
   *
   * @param in the input
   * @return the in-memory instances
   */
  public abstract PageReference[] deserializeFullReferencesPage(BytesIn<?> in);
}
