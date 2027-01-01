package io.sirix.access.trx.node.json;

import io.sirix.access.trx.node.json.objectvalue.ObjectRecordValue;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.service.json.replay.JsonIdentityDelta;
import io.sirix.service.json.replay.JsonRevisionStream;
import io.sirix.access.trx.node.InternalNodeTrx;

public interface InternalJsonNodeTrx extends InternalNodeTrx<JsonNodeTrx>, JsonNodeTrx {

  /** Atomically stage, link, finalize and publish one committed identity-replay epoch. */
  void importRevision(JsonIdentityDelta delta, JsonNodeReadOnlyTrx source);

  /**
   * Take over and commit the next revision of a history that comes from outside the store (FMT-703).
   * A revision that follows an empty document is read once and kept in no collection; the changes of
   * every other one are held until it is committed. When it fails, this transaction can hold a part
   * of the revision, and has to be aborted.
   *
   * @param revision the revision, before its first change was read
   * @throws IllegalArgumentException if it is not the revision this transaction commits next
   * @throws IllegalStateException if its changes do not continue the document as a tree
   */
  void importRevision(JsonRevisionStream revision);

  /**
   * {@link #insertObjectRecordAsLastChild} for a caller that has looked the name up in the object and
   * found no member, so that the transaction need not do it again (TXN-914).
   *
   * @param lookedUpIn the revision that the caller looked at; this transaction's own revision number
   *        if it looked through this transaction
   */
  JsonNodeTrx insertAbsentMemberAsLastChild(String key, ObjectRecordValue<?> value, int lookedUpIn);

  JsonNodeTrx insertStringValueAsFirstChild(byte[] utf8Value);

  JsonNodeTrx insertStringValueAsLastChild(byte[] utf8Value);

  JsonNodeTrx insertStringValueAsLeftSibling(byte[] utf8Value);

  JsonNodeTrx insertStringValueAsRightSibling(byte[] utf8Value);

  JsonNodeTrx insertStringValueAsFirstChild(byte[] buf, int off, int len);

  JsonNodeTrx insertStringValueAsLastChild(byte[] buf, int off, int len);

  JsonNodeTrx insertStringValueAsLeftSibling(byte[] buf, int off, int len);

  JsonNodeTrx insertStringValueAsRightSibling(byte[] buf, int off, int len);
}
