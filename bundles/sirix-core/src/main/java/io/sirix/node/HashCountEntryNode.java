/*
 * Copyright (c) 2019.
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

package io.sirix.node;

import io.sirix.utils.ToStringHelper;
import io.sirix.node.interfaces.DataRecord;

/**
 * The number of nodes of a revision that carry one name (FMT-502).
 *
 * @author Johannes Lichtenberger <a href="mailto:lichtenberger.johannes@gmail.com">mail</a>
 *
 */
public final class HashCountEntryNode implements DataRecord {

  private final long nodeKey;

  private long value;

  /**
   * Constructor.
   *
   * @param nodeKey the node key
   * @param value the number of nodes
   */
  public HashCountEntryNode(final long nodeKey, final long value) {
    this.nodeKey = nodeKey;
    this.value = value;
  }

  @Override
  public NodeKind getKind() {
    return NodeKind.HASH_NAME_COUNT_TO_NAME_ENTRY;
  }

  public long getValue() {
    return value;
  }

  /**
   * Counts one more node.
   *
   * @return this record
   * @throws ArithmeticException if the count would pass {@link Long#MAX_VALUE}; it is then unchanged
   */
  public HashCountEntryNode incrementValue() {
    value = Math.incrementExact(value);
    return this;
  }

  /**
   * Batched form of {@link #incrementValue()} for delta application; {@code delta} must be positive.
   */
  public HashCountEntryNode incrementValueBy(final long delta) {
    if (delta <= 0) {
      throw new IllegalArgumentException("delta must be positive: " + delta);
    }
    value = Math.addExact(value, delta);
    return this;
  }

  public HashCountEntryNode decrementValue() {
    if (value <= 0) {
      throw new IllegalStateException("The name is not in use: " + value);
    }
    value--;
    return this;
  }

  @Override
  public int hashCode() {
    return Long.hashCode(value);
  }

  @Override
  public boolean equals(final Object obj) {
    if (!(obj instanceof HashCountEntryNode other))
      return false;

    return value == other.value;
  }

  @Override
  public String toString() {
    return ToStringHelper.of(this).add("value", value).toString();
  }

  @Override
  public long getNodeKey() {
    return nodeKey;
  }

  @Override
  public int getPreviousRevisionNumber() {
    throw new UnsupportedOperationException();
  }

  @Override
  public int getLastModifiedRevisionNumber() {
    throw new UnsupportedOperationException();
  }

  @Override
  public SirixDeweyID getDeweyID() {
    return null;
  }

  @Override
  public byte[] getDeweyIDAsBytes() {
    return null;
  }
}
