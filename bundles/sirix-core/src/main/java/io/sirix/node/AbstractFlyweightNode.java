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

package io.sirix.node;

import io.sirix.node.interfaces.FlyweightNode;
import io.sirix.node.interfaces.Node;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.PageLayout;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import org.jspecify.annotations.Nullable;

/**
 * Base class for flyweight (page-direct) node implementations, owning the DeweyID, which a bound
 * record leaves on its page until somebody asks for it (JAPI-114), and the field-offset scratch
 * array used when serializing a record to a page heap. The array is serialize-only state — reads
 * never touch it — so it is allocated lazily on first serialization instead of once per node shell
 * (which would cost an {@code int[]} on every record read).
 *
 * @author Johannes Lichtenberger
 */
public abstract class AbstractFlyweightNode implements FlyweightNode, Node {

  /** Stands in {@link #deweyIDBytes} for a DeweyID that has not been copied from the page. */
  private static final byte[] DEWEY_ID_ON_PAGE = new byte[0];

  // Resize consumes the encoder synchronously. Share one primitive scratch value per
  // thread instead of capturing a lambda on every record at revision 64, 8192, etc.
  // Intentional thread-lifetime cache: one int, no node/page/session references. Removing it
  // after each resize would reintroduce allocation at every revision-width transition.
  @SuppressWarnings("java:S5164")
  private static final ThreadLocal<RevisionEncoder> REVISION_ENCODER = ThreadLocal.withInitial(RevisionEncoder::new);

  private static final class RevisionEncoder implements DeltaVarIntCodec.FieldEncoder {
    private int revision;

    @Override
    public int encode(final MemorySegment target, final long offset) {
      return DeltaVarIntCodec.writeSignedToSegment(target, offset, revision);
    }
  }

  protected final void resizeRevisionField(final int field, final int revision) {
    final RevisionEncoder encoder = REVISION_ENCODER.get();
    encoder.revision = revision;
    getOwnerPage().resizeRecordField(this, getNodeKey(), getSlotIndex(), field, heapOffsetFieldCount(), encoder);
  }

  /** Page this record is bound to, or {@code null} while its fields are Java values. */
  protected @Nullable MemorySegment page;

  /** Parsed DeweyID, or {@code null} if there is none or nobody has asked for it. */
  protected @Nullable SirixDeweyID sirixDeweyID;

  /**
   * Encoded DeweyID, or {@code null} if there is none or only the parsed one is at hand. May stand
   * for one that is still on the page: read it through {@link #getDeweyIDAsBytes()}, or after
   * {@link #loadDeweyID()}.
   */
  protected byte @Nullable [] deweyIDBytes;

  /** Offset array reused across serializations; lazily allocated because reads never need it. */
  private int[] heapOffsets;

  /**
   * Number of entries in this record kind's field-offset table (the per-kind {@code FIELD_COUNT} from
   * {@link io.sirix.page.NodeFieldLayout}).
   *
   * @return the field count
   */
  protected abstract int heapOffsetFieldCount();

  /**
   * Get the lazily-allocated field-offset scratch array for use with the static
   * {@code writeNewRecord} methods and {@code serializeToHeap}.
   *
   * @return the reused offset array
   */
  public final int[] getHeapOffsets() {
    int[] offsets = heapOffsets;
    if (offsets == null) {
      offsets = new int[heapOffsetFieldCount()];
      heapOffsets = offsets;
    }
    return offsets;
  }

  /**
   * Leave the DeweyID on the page this record has just been bound to, instead of copying it. It is
   * read with the first call that needs it, or when the record leaves its page. Like every other
   * field of a bound record it is found through the slot directory or the record itself, so it stays
   * readable when the record moves within its page.
   */
  public final void leaveDeweyIDOnPage() {
    deweyIDBytes = DEWEY_ID_ON_PAGE;
    sirixDeweyID = null;
  }

  /** Copy a DeweyID that was left on the page. Every {@code unbind} must call this first. */
  protected final void loadDeweyID() {
    if (deweyIDBytes == DEWEY_ID_ON_PAGE) {
      final MemorySegment stored = PageLayout.getDeweyId(page, getSlotIndex());
      deweyIDBytes = stored == null
          ? null
          : stored.toArray(ValueLayout.JAVA_BYTE);
    }
  }

  @Override
  public @Nullable SirixDeweyID getDeweyID() {
    if (sirixDeweyID == null) {
      loadDeweyID();
      if (deweyIDBytes != null) {
        sirixDeweyID = new SirixDeweyID(deweyIDBytes);
      }
    }
    return sirixDeweyID;
  }

  @Override
  public byte @Nullable [] getDeweyIDAsBytes() {
    loadDeweyID();
    if (deweyIDBytes == null && sirixDeweyID != null) {
      deweyIDBytes = sirixDeweyID.toBytes();
    }
    return deweyIDBytes;
  }

  @Override
  public final void setDeweyID(final @Nullable SirixDeweyID id) {
    // Before unbind(), which would otherwise copy the DeweyID that is replaced here.
    sirixDeweyID = id;
    deweyIDBytes = null;
    final KeyValueLeafPage owner = getOwnerPage();
    if (owner != null) {
      final long nodeKey = getNodeKey();
      final int slotIndex = getSlotIndex();
      unbind();
      owner.resizeRecord(this, nodeKey, slotIndex);
    }
  }

  @Override
  public final void setDeweyIDBytes(final byte @Nullable [] bytes) {
    deweyIDBytes = bytes;
    sirixDeweyID = null;
  }

  /**
   * Set DeweyID fields directly after creation, bypassing write-through. The DeweyID is already in
   * the page trailer -- this just sets the Java cache fields.
   */
  public final void setDeweyIDAfterCreation(final @Nullable SirixDeweyID id, final byte @Nullable [] bytes) {
    sirixDeweyID = id;
    deweyIDBytes = bytes;
  }
}
