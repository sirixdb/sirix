package io.sirix.node.interfaces.immutable;

import io.sirix.node.NodeKind;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.node.interfaces.Node;
import io.sirix.node.BytesOut;
import org.jspecify.annotations.Nullable;


/**
 * An immutable node.
 *
 * @author Johannes Lichtenberger
 */
public interface ImmutableNode extends DataRecord {

  @Override
  NodeKind getKind();

  /**
   * Determines if {@code other} is the same item.
   *
   * @param other the other node
   * @return {@code true}, if it is the same item, {@code false} otherwise
   */
  boolean isSameItem(@Nullable Node other);

  /**
   * Getting the hash: the stored one where the record stores one, and otherwise the hash derived from
   * the record's present fields (TXN-909 clause 3). Of a named record that stores none this lacks the
   * name part, which takes the dictionary of a revision: the hash of the node is the one its
   * transaction returns.
   *
   * @return the hash code
   */
  long getHash();

  /**
   * Compute the hash of the record's fields: its own hash without the name part (TXN-909 clause 7),
   * which the record does not know.
   *
   * @param bytes the bytes to serialize the node to before hashing
   * @return the computed hash code
   */
  long computeHash(BytesOut<?> bytes);

  /**
   * Gets key of the context item's parent.
   *
   * @return parent key
   */
  long getParentKey();

  /**
   * Declares, whether the item has a parent.
   *
   * @return {@code true}, if item has a parent, {@code false} otherwise
   */
  boolean hasParent();
}
