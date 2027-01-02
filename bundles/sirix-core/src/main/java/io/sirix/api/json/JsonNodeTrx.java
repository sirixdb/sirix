package io.sirix.api.json;

import com.fasterxml.jackson.core.JsonParser;
import com.google.gson.stream.JsonReader;
import io.brackit.query.jdm.Item;
import io.sirix.access.trx.node.json.objectvalue.ObjectRecordValue;
import io.sirix.api.NodeTrx;
import io.sirix.exception.SirixException;
import io.sirix.service.InsertPosition;

public interface JsonNodeTrx extends JsonNodeReadOnlyTrx, NodeTrx {
  enum Commit {
    IMPLICIT,

    NO
  }

  enum CheckParentNode {
    YES,

    NO
  }

  enum SkipRootToken {
    YES,

    NO
  }

  /**
   * Copy subtree from another {@code database/resource/revision} (the subtree rooted at the provided
   * transaction) and insert as right sibling of the current node.
   *
   * @param rtx read transaction reference which implements the {@link JsonNodeReadOnlyTrx} interface
   * @return the transaction instance
   * @throws SirixException if anything in sirix fails
   * @throws NullPointerException if {@code rtx} is {@code null}
   */
  JsonNodeTrx copySubtreeAsFirstChild(JsonNodeReadOnlyTrx rtx);

  /**
   * Copy subtree from another {@code database/resource/revision} (the subtree rooted at the provided
   * transaction) and insert as left sibling of the current node.
   *
   * @param rtx read transaction reference which implements the {@link JsonNodeReadOnlyTrx} interface
   * @return the transaction instance
   * @throws SirixException if anything in sirix fails
   * @throws NullPointerException if {@code rtx} is {@code null}
   */
  JsonNodeTrx copySubtreeAsLeftSibling(JsonNodeReadOnlyTrx rtx);

  /**
   * Copy subtree from another {@code database/resource/revision} (the subtree rooted at the provided
   * transaction) and insert as right sibling of the current node.
   *
   * @param rtx read transaction reference which implements the {@link JsonNodeReadOnlyTrx} interface
   * @return the transaction instance
   * @throws SirixException if anything in sirix fails
   * @throws NullPointerException if {@code rtx} is {@code null}
   */
  JsonNodeTrx copySubtreeAsRightSibling(JsonNodeReadOnlyTrx rtx);

  /**
   * Copy the current source node with its original key. Children are copied separately; the
   * destination's allocation frontier never decreases.
   *
   * <p>
   * The key must be above every key of the destination's last committed revision, because a node key is
   * made once (VER-104). A removed node of a committed revision does not come back this way: revert to a
   * revision that holds it, or insert its content as a new node. A refusal changes nothing, and the
   * transaction stays usable.
   * </p>
   *
   * @param rtx the transaction positioned on the source node
   * @param position the insertion position relative to this transaction's cursor
   * @return this transaction, positioned on the copied node
   * @throws NullPointerException if either argument is {@code null}
   * @throws IllegalArgumentException if the source key is not positive or the position is
   *         {@link InsertPosition#AS_LAST_CHILD}
   * @throws IllegalStateException if the destination already contains a live node with the source key,
   *         or if a committed revision of the destination has used that key
   */
  JsonNodeTrx copyNodeWithKey(JsonNodeReadOnlyTrx rtx, InsertPosition position);

  JsonNodeTrx insertObjectAsFirstChild();

  JsonNodeTrx insertObjectAsLastChild();

  JsonNodeTrx insertObjectAsLeftSibling();

  JsonNodeTrx insertObjectAsRightSibling();

  JsonNodeTrx insertObjectRecordAsFirstChild(String key, ObjectRecordValue<?> value);

  JsonNodeTrx insertObjectRecordAsLastChild(String key, ObjectRecordValue<?> value);

  JsonNodeTrx insertObjectRecordAsLeftSibling(String key, ObjectRecordValue<?> value);

  JsonNodeTrx insertObjectRecordAsRightSibling(String key, ObjectRecordValue<?> value);

  /**
   * Insert a fused {@code OBJECT_NAMED_*} record representing an object key paired with a primitive
   * scalar value, as the first child of the current {@link io.sirix.node.NodeKind#OBJECT} node. Emits
   * a single slotted-page record (instead of OBJECT_KEY + primitive child pair). Replaces the need
   * for two-step {@link #insertObjectRecordAsFirstChild(String, ObjectRecordValue)} calls on
   * primitives.
   *
   * @param key the field name
   * @param value the primitive value — must be {@link ObjectRecordValue} wrapping one of
   *        {@code BooleanValue}, {@code NumberValue}, {@code StringValue} or {@code NullValue}.
   *        Nested object / array values are rejected with {@link IllegalArgumentException}.
   */
  JsonNodeTrx insertObjectRecordWithPrimitiveAsFirstChild(String key, ObjectRecordValue<?> value);

  /**
   * Insert a fused {@code OBJECT_NAMED_*} record as the right sibling of the current node. See
   * {@link #insertObjectRecordWithPrimitiveAsFirstChild(String, ObjectRecordValue)}.
   */
  JsonNodeTrx insertObjectRecordWithPrimitiveAsRightSibling(String key, ObjectRecordValue<?> value);

  JsonNodeTrx insertArrayAsFirstChild();

  JsonNodeTrx insertArrayAsLastChild();

  JsonNodeTrx insertArrayAsLeftSibling();

  JsonNodeTrx insertArrayAsRightSibling();

  JsonNodeTrx replaceObjectRecordValue(ObjectRecordValue<?> value);

  JsonNodeTrx setObjectKeyName(String key);

  JsonNodeTrx setStringValue(String value);

  JsonNodeTrx setBooleanValue(boolean value);

  JsonNodeTrx setNumberValue(Number value);

  JsonNodeTrx remove();

  /**
   * Move a subtree rooted at {@code fromKey} to be the first child of the current node.
   *
   * @param fromKey root node key of the subtree to move
   * @return this transaction instance
   * @throws SirixException if an error occurs during the move
   * @throws IllegalArgumentException if the node to move doesn't exist or is invalid
   */
  JsonNodeTrx moveSubtreeToFirstChild(long fromKey);

  /**
   * Move a subtree rooted at {@code fromKey} to be the right sibling of the current node.
   *
   * @param fromKey root node key of the subtree to move
   * @return this transaction instance
   * @throws SirixException if an error occurs during the move
   * @throws IllegalArgumentException if the node to move doesn't exist or is invalid
   */
  JsonNodeTrx moveSubtreeToRightSibling(long fromKey);

  /**
   * Move a subtree rooted at {@code fromKey} to be the left sibling of the current node.
   *
   * <p>
   * If the subtree is already the immediate left sibling, no move is performed and the cursor stays
   * on the current node.
   *
   * @param fromKey root node key of the subtree to move
   * @return this transaction instance
   * @throws SirixException if an error occurs during the move
   * @throws IllegalArgumentException if the node to move doesn't exist or is invalid
   */
  JsonNodeTrx moveSubtreeToLeftSibling(long fromKey);

  JsonNodeTrx insertStringValueAsFirstChild(String value);

  JsonNodeTrx insertStringValueAsLastChild(String value);

  JsonNodeTrx insertStringValueAsLeftSibling(String value);

  JsonNodeTrx insertStringValueAsRightSibling(String value);

  JsonNodeTrx insertBooleanValueAsFirstChild(boolean value);

  JsonNodeTrx insertBooleanValueAsLastChild(boolean value);

  JsonNodeTrx insertBooleanValueAsLeftSibling(boolean value);

  JsonNodeTrx insertBooleanValueAsRightSibling(boolean value);

  JsonNodeTrx insertNumberValueAsFirstChild(Number value);

  JsonNodeTrx insertNumberValueAsLastChild(Number value);

  JsonNodeTrx insertNumberValueAsLeftSibling(Number value);

  JsonNodeTrx insertNumberValueAsRightSibling(Number value);

  JsonNodeTrx insertNullValueAsFirstChild();

  JsonNodeTrx insertNullValueAsLastChild();

  JsonNodeTrx insertNullValueAsLeftSibling();

  JsonNodeTrx insertNullValueAsRightSibling();

  // ==================== JsonReader Subtree Methods ====================

  JsonNodeTrx insertSubtreeAsFirstChild(JsonReader reader, Commit commit, CheckParentNode checkParentNode,
      SkipRootToken skipRootToken);

  default JsonNodeTrx insertSubtreeAsFirstChild(JsonReader reader) {
    return insertSubtreeAsFirstChild(reader, Commit.IMPLICIT, CheckParentNode.YES, SkipRootToken.NO);
  }

  default JsonNodeTrx insertSubtreeAsFirstChild(JsonReader reader, Commit commit) {
    return insertSubtreeAsFirstChild(reader, commit, CheckParentNode.YES, SkipRootToken.NO);
  }

  default JsonNodeTrx insertSubtreeAsFirstChild(JsonReader reader, Commit commit, CheckParentNode checkParentNode) {
    return insertSubtreeAsFirstChild(reader, commit, checkParentNode, SkipRootToken.NO);
  }

  JsonNodeTrx insertSubtreeAsLastChild(JsonReader reader, Commit commit, CheckParentNode checkParentNode,
      SkipRootToken skipRootToken);

  default JsonNodeTrx insertSubtreeAsLastChild(JsonReader reader) {
    return insertSubtreeAsLastChild(reader, Commit.IMPLICIT, CheckParentNode.YES, SkipRootToken.NO);
  }

  default JsonNodeTrx insertSubtreeAsLastChild(JsonReader reader, Commit commit) {
    return insertSubtreeAsLastChild(reader, commit, CheckParentNode.YES, SkipRootToken.NO);
  }

  default JsonNodeTrx insertSubtreeAsLastChild(JsonReader reader, Commit commit, CheckParentNode checkParentNode) {
    return insertSubtreeAsLastChild(reader, commit, checkParentNode, SkipRootToken.NO);
  }

  JsonNodeTrx insertSubtreeAsLeftSibling(JsonReader reader, Commit commit, CheckParentNode checkParentNode,
      SkipRootToken skipRootToken);

  default JsonNodeTrx insertSubtreeAsLeftSibling(JsonReader reader) {
    return insertSubtreeAsLeftSibling(reader, Commit.IMPLICIT, CheckParentNode.YES, SkipRootToken.NO);
  }

  default JsonNodeTrx insertSubtreeAsLeftSibling(JsonReader reader, Commit commit) {
    return insertSubtreeAsLeftSibling(reader, commit, CheckParentNode.YES, SkipRootToken.NO);
  }

  default JsonNodeTrx insertSubtreeAsLeftSibling(JsonReader reader, Commit commit, CheckParentNode checkParentNode) {
    return insertSubtreeAsLeftSibling(reader, commit, checkParentNode, SkipRootToken.NO);
  }

  JsonNodeTrx insertSubtreeAsRightSibling(JsonReader reader, Commit commit, CheckParentNode checkParentNode,
      SkipRootToken skipRootToken);

  default JsonNodeTrx insertSubtreeAsRightSibling(JsonReader reader) {
    return insertSubtreeAsRightSibling(reader, Commit.IMPLICIT, CheckParentNode.YES, SkipRootToken.NO);
  }

  default JsonNodeTrx insertSubtreeAsRightSibling(JsonReader reader, Commit commit) {
    return insertSubtreeAsRightSibling(reader, commit, CheckParentNode.YES, SkipRootToken.NO);
  }

  default JsonNodeTrx insertSubtreeAsRightSibling(JsonReader reader, Commit commit, CheckParentNode checkParentNode) {
    return insertSubtreeAsRightSibling(reader, commit, checkParentNode, SkipRootToken.NO);
  }

  // ==================== Item Subtree Methods ====================

  JsonNodeTrx insertSubtreeAsFirstChild(Item item, Commit commit, CheckParentNode checkParentNode,
      SkipRootToken skipRootToken);

  default JsonNodeTrx insertSubtreeAsFirstChild(Item item) {
    return insertSubtreeAsFirstChild(item, Commit.IMPLICIT, CheckParentNode.YES, SkipRootToken.NO);
  }

  default JsonNodeTrx insertSubtreeAsFirstChild(Item item, Commit commit) {
    return insertSubtreeAsFirstChild(item, commit, CheckParentNode.YES, SkipRootToken.NO);
  }

  default JsonNodeTrx insertSubtreeAsFirstChild(Item item, Commit commit, CheckParentNode checkParentNode) {
    return insertSubtreeAsFirstChild(item, commit, checkParentNode, SkipRootToken.NO);
  }

  JsonNodeTrx insertSubtreeAsLastChild(Item item, Commit commit, CheckParentNode checkParentNode,
      SkipRootToken skipRootToken);

  default JsonNodeTrx insertSubtreeAsLastChild(Item item) {
    return insertSubtreeAsLastChild(item, Commit.IMPLICIT, CheckParentNode.YES, SkipRootToken.NO);
  }

  default JsonNodeTrx insertSubtreeAsLastChild(Item item, Commit commit) {
    return insertSubtreeAsLastChild(item, commit, CheckParentNode.YES, SkipRootToken.NO);
  }

  default JsonNodeTrx insertSubtreeAsLastChild(Item item, Commit commit, CheckParentNode checkParentNode) {
    return insertSubtreeAsLastChild(item, commit, checkParentNode, SkipRootToken.NO);
  }

  JsonNodeTrx insertSubtreeAsLeftSibling(Item item, Commit commit, CheckParentNode checkParentNode,
      SkipRootToken skipRootToken);

  default JsonNodeTrx insertSubtreeAsLeftSibling(Item item) {
    return insertSubtreeAsLeftSibling(item, Commit.IMPLICIT, CheckParentNode.YES, SkipRootToken.NO);
  }

  default JsonNodeTrx insertSubtreeAsLeftSibling(Item item, Commit commit) {
    return insertSubtreeAsLeftSibling(item, commit, CheckParentNode.YES, SkipRootToken.NO);
  }

  default JsonNodeTrx insertSubtreeAsLeftSibling(Item item, Commit commit, CheckParentNode checkParentNode) {
    return insertSubtreeAsLeftSibling(item, commit, checkParentNode, SkipRootToken.NO);
  }

  JsonNodeTrx insertSubtreeAsRightSibling(Item item, Commit commit, CheckParentNode checkParentNode,
      SkipRootToken skipRootToken);

  default JsonNodeTrx insertSubtreeAsRightSibling(Item item) {
    return insertSubtreeAsRightSibling(item, Commit.IMPLICIT, CheckParentNode.YES, SkipRootToken.NO);
  }

  default JsonNodeTrx insertSubtreeAsRightSibling(Item item, Commit commit) {
    return insertSubtreeAsRightSibling(item, commit, CheckParentNode.YES, SkipRootToken.NO);
  }

  default JsonNodeTrx insertSubtreeAsRightSibling(Item item, Commit commit, CheckParentNode checkParentNode) {
    return insertSubtreeAsRightSibling(item, commit, checkParentNode, SkipRootToken.NO);
  }

  // ==================== LDJSON (Line-Delimited JSON) Methods ====================

  /**
   * Result of an LDJSON ingestion operation.
   *
   * @param documentCount the number of top-level documents ingested
   * @param arrayNodeKey the node key of the wrapper array that contains all documents
   */
  record LdjsonResult(long documentCount, long arrayNodeKey) {
  }

  /**
   * Ingest a stream of LDJSON (line-delimited JSON) documents, wrapping them in a single array
   * inserted as the first child of the current node.
   *
   * <p>
   * The current node must be a {@code JSON_DOCUMENT} or {@code ARRAY} node. Each top-level value in
   * the parser must be an object or array (scalars are rejected with
   * {@link io.sirix.exception.SirixUsageException}).
   *
   * @param parser the Jackson parser positioned before the first token
   * @param commit whether to commit implicitly after insertion
   * @return the ingestion result containing document count and wrapper array node key
   * @throws UnsupportedOperationException by default; override in implementations
   */
  default LdjsonResult insertLdjsonAsFirstChild(JsonParser parser, Commit commit) {
    throw new UnsupportedOperationException("LDJSON ingestion not supported by this implementation.");
  }

  /**
   * Ingest a stream of LDJSON (line-delimited JSON) documents, wrapping them in a single array
   * inserted as the last child of the current node.
   *
   * <p>
   * The current node must be a {@code JSON_DOCUMENT} or {@code ARRAY} node. Each top-level value in
   * the parser must be an object or array (scalars are rejected with
   * {@link io.sirix.exception.SirixUsageException}).
   *
   * @param parser the Jackson parser positioned before the first token
   * @param commit whether to commit implicitly after insertion
   * @return the ingestion result containing document count and wrapper array node key
   * @throws UnsupportedOperationException by default; override in implementations
   */
  default LdjsonResult insertLdjsonAsLastChild(JsonParser parser, Commit commit) {
    throw new UnsupportedOperationException("LDJSON ingestion not supported by this implementation.");
  }

  // ==================== Jackson JsonParser Methods ====================

  JsonNodeTrx insertSubtreeAsFirstChild(JsonParser parser, Commit commit, CheckParentNode checkParentNode,
      SkipRootToken skipRootToken);

  default JsonNodeTrx insertSubtreeAsFirstChild(JsonParser parser) {
    return insertSubtreeAsFirstChild(parser, Commit.IMPLICIT, CheckParentNode.YES, SkipRootToken.NO);
  }

  default JsonNodeTrx insertSubtreeAsFirstChild(JsonParser parser, Commit commit) {
    return insertSubtreeAsFirstChild(parser, commit, CheckParentNode.YES, SkipRootToken.NO);
  }

  default JsonNodeTrx insertSubtreeAsFirstChild(JsonParser parser, Commit commit, CheckParentNode checkParentNode) {
    return insertSubtreeAsFirstChild(parser, commit, checkParentNode, SkipRootToken.NO);
  }

  JsonNodeTrx insertSubtreeAsLastChild(JsonParser parser, Commit commit, CheckParentNode checkParentNode,
      SkipRootToken skipRootToken);

  default JsonNodeTrx insertSubtreeAsLastChild(JsonParser parser) {
    return insertSubtreeAsLastChild(parser, Commit.IMPLICIT, CheckParentNode.YES, SkipRootToken.NO);
  }

  default JsonNodeTrx insertSubtreeAsLastChild(JsonParser parser, Commit commit) {
    return insertSubtreeAsLastChild(parser, commit, CheckParentNode.YES, SkipRootToken.NO);
  }

  default JsonNodeTrx insertSubtreeAsLastChild(JsonParser parser, Commit commit, CheckParentNode checkParentNode) {
    return insertSubtreeAsLastChild(parser, commit, checkParentNode, SkipRootToken.NO);
  }

  JsonNodeTrx insertSubtreeAsLeftSibling(JsonParser parser, Commit commit, CheckParentNode checkParentNode,
      SkipRootToken skipRootToken);

  default JsonNodeTrx insertSubtreeAsLeftSibling(JsonParser parser) {
    return insertSubtreeAsLeftSibling(parser, Commit.IMPLICIT, CheckParentNode.YES, SkipRootToken.NO);
  }

  default JsonNodeTrx insertSubtreeAsLeftSibling(JsonParser parser, Commit commit) {
    return insertSubtreeAsLeftSibling(parser, commit, CheckParentNode.YES, SkipRootToken.NO);
  }

  default JsonNodeTrx insertSubtreeAsLeftSibling(JsonParser parser, Commit commit, CheckParentNode checkParentNode) {
    return insertSubtreeAsLeftSibling(parser, commit, checkParentNode, SkipRootToken.NO);
  }

  JsonNodeTrx insertSubtreeAsRightSibling(JsonParser parser, Commit commit, CheckParentNode checkParentNode,
      SkipRootToken skipRootToken);

  default JsonNodeTrx insertSubtreeAsRightSibling(JsonParser parser) {
    return insertSubtreeAsRightSibling(parser, Commit.IMPLICIT, CheckParentNode.YES, SkipRootToken.NO);
  }

  default JsonNodeTrx insertSubtreeAsRightSibling(JsonParser parser, Commit commit) {
    return insertSubtreeAsRightSibling(parser, commit, CheckParentNode.YES, SkipRootToken.NO);
  }

  default JsonNodeTrx insertSubtreeAsRightSibling(JsonParser parser, Commit commit, CheckParentNode checkParentNode) {
    return insertSubtreeAsRightSibling(parser, commit, checkParentNode, SkipRootToken.NO);
  }
}
