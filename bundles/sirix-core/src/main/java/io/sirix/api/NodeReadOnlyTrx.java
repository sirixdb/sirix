package io.sirix.api;

import io.sirix.access.User;
import io.sirix.access.trx.node.CommitCredentials;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.node.NodeKind;
import io.sirix.node.SirixDeweyID;
import io.sirix.exception.SirixException;
import io.sirix.utils.ChildCounts;
import io.brackit.query.atomic.QNm;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Arrays;
import java.util.Optional;

public interface NodeReadOnlyTrx extends AutoCloseable {

  /**
   * Get the transaction-ID of transaction.
   *
   * @return ID of the transaction
   */
  int getId();

  /**
   * Get the revision number of this transaction.
   *
   * @return immutable revision number of this transaction
   */
  int getRevisionNumber();

  /**
   * Whether the revision this transaction reads was asked for, as opposed to being the newest one when
   * the transaction was opened ({@code spec: QRY-811}). An updating query starts from a revision that
   * was asked for; otherwise it is refused once that revision is no longer the newest.
   *
   * @return {@code true} after {@link #markRevisionRequested()}
   */
  boolean isRevisionRequested();

  /**
   * Notes that the revision this transaction reads was asked for: by its number, by a point in time or
   * by a walk through the history. Call it after opening the transaction and before handing it on. A
   * caller that binds an item of an older revision to an updating query does so to change that
   * revision instead of the newest one.
   */
  void markRevisionRequested();

  /**
   * Effective commit timestamp of the revision.
   *
   * @return the stored instant at microsecond precision (VER-201)
   */
  Instant getRevisionTimestamp();

  /**
   * Getting the maximum nodekey available in this revision.
   *
   * @return the maximum nodekey
   */
  long getMaxNodeKey();

  /**
   * Close shared read transaction and immediately release all resources.
   * <p>
   * This is an idempotent operation and does nothing if the transaction is already closed.
   *
   * @throws SirixException if can't close {@link XmlNodeReadOnlyTrx}
   */
  @Override
  void close();

  /**
   * Get the node key of the currently selected node.
   *
   * @return node key of the currently selected node
   */
  long getNodeKey();

  /**
   * Get the {@link ResourceSession} this instance is bound to.
   *
   * @return the resource session this transaction is bound to
   */
  ResourceSession<? extends NodeReadOnlyTrx, ? extends NodeTrx> getResourceSession();

  /**
   * Get the commit credentials.
   *
   * @return the commit credentials
   */
  CommitCredentials getCommitCredentials();

  /**
   * Move to a specific node.
   *
   * @param key the nodeKey of the node to move to
   * @return this transaction instance
   */
  boolean moveTo(long key);

  /**
   * Get the underlying page transaction.
   *
   * @return the underlying page transaction
   */
  StorageEngineReader getStorageEngineReader();

  /**
   * Get the path node key of the current node.
   *
   * @return the path node key
   */
  long getPathNodeKey();

  /**
   * Returns the hash used to probe the name dictionary. Hash collisions can give a stored name a
   * different key. For exact matching, compare the name resolved from its stored key in the
   * appropriate dictionary.
   *
   * @param name name, i.e., local part, URI, or prefix
   * @return initial dictionary probe hash for the given name
   */
  int keyForName(String name);

  /**
   * Resolves a stored name key using the dictionary for the current node kind. For XML namespace URI
   * keys, use {@link XmlNodeReadOnlyTrx#getNamespaceURI()} instead.
   *
   * @param key stored name key in the current node kind's dictionary
   * @return String containing name for given key
   */
  String nameForKey(int key);

  /**
   * Get the number of counted records below the current node: the stored count of a container, and
   * {@code 0} for a leaf, XML attributes and namespaces included.
   *
   * <p>
   * A resource created without descendant counts stores none. The call then refuses for every node
   * kind, leaves the cursor where it was and the transaction usable; test
   * {@code ResourceConfiguration.hasDescendantCounts()} first where a count is optional.
   *
   * @return the descendant count of the current node
   * @throws UnsupportedOperationException if the resource stores no descendant counts
   */
  long getDescendantCount();

  /**
   * Get the number of children of the current node.
   *
   * <p>
   * When the resource omits child counts ({@code storeChildCount=false}), this metadata may be zero
   * even for a nonempty node. Use the first-child and sibling links to establish emptiness or count
   * children in that case, or use {@link ChildCounts#get(NodeReadOnlyTrx)} for an exact count that
   * preserves the cursor position.
   *
   * @return the number of children of the current node
   */
  long getChildCount();

  /**
   * Get the kind of path of the current node (only supported for path summary transactions).
   *
   * @return the kind of path of the current node
   */
  NodeKind getPathKind();

  /**
   * Determines if the current node is the document root node or not.
   *
   * @return {@code true}, if the current node is the document root node, {@code false} otherwise
   */
  boolean isDocumentRoot();

  /**
   * Determines if the state of the transaction has been changed to {@code closed}.
   *
   * @return {@code true}, if the transaction has been closed, {@code false} otherwise
   */
  boolean isClosed();

  /**
   * Get the name of the current node or {@code null}.
   *
   * @return the name of the current node or {@code null} if the node has no name
   */
  QNm getName();

  /**
   * Determines if the current node has children or not.
   *
   * @return {@code true}, if the current node has children, {@code false} otherwise
   */
  boolean hasChildren();

  /**
   * Get the hash code of the node.
   *
   * <p>
   * Subtree change detection requires node hashing to be enabled for the resource. With
   * {@code HashType.NONE}, JSON containers return zero; primitive leaves and XML elements may derive
   * a hash from their own record, without aggregating descendant content.
   *
   * @return the stored hash, or the node kind's unstored fallback
   */
  long getHash();

  /**
   * Get the value of the current node or {@code null}.
   *
   * @return the value of the current node or {@code null} if the node has no value
   */
  String getValue();

  /**
   * Get the raw value bytes of the current node without creating a String. HFT-grade: zero allocation
   * for repeated aggregation over the same values. Returns null if the node has no value.
   *
   * @return the raw UTF-8 bytes of the value, or null
   */
  default byte[] getValueBytes() {
    String value = getValue();
    return value != null
        ? value.getBytes(StandardCharsets.UTF_8)
        : null;
  }

  /**
   * Whether the current node's value equals {@code expected}, without materializing it where the
   * implementation can avoid it. Same answer as {@code Arrays.equals(getValueBytes(), expected)}; the
   * point is the allocation it does not make.
   *
   * @param expected the raw UTF-8 bytes to compare against
   * @return {@code true} if the current node's value equals {@code expected}
   */
  default boolean valueEquals(final byte[] expected) {
    return Arrays.equals(getValueBytes(), expected);
  }

  /**
   * Get the user who committed the revision, if available.
   *
   * @return the user who committed the revision, if available
   */
  Optional<User> getUser();

  /**
   * Determines if DeweyIDs should be store or not.
   *
   * @return {@code true}, if DeweyIDs should be stored, {@code false} if not
   */
  boolean storeDeweyIDs();

  /**
   * Get the DeweyID of the node, the transactional cursor currently points to.
   *
   * @return the DeweyID of the current node
   */
  SirixDeweyID getDeweyID();

  /**
   * Get the revision number of the previous revision of the node, the transactional cursor currently
   * points to.
   * 
   * @return the revision number of the previous revision of the current node
   */
  int getPreviousRevisionNumber();

  /** Writing revision of the last semantic change to the current node (VER-206). */
  int getLastModifiedRevisionNumber();
}
