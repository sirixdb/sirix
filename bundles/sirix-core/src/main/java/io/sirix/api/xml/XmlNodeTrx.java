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

package io.sirix.api.xml;

import io.sirix.exception.SirixException;
import io.sirix.exception.SirixIOException;
import io.brackit.query.atomic.QNm;
import io.sirix.api.Movement;
import io.sirix.api.NodeTrx;
import io.sirix.api.PostCommitHook;
import io.sirix.api.PreCommitHook;
import io.sirix.service.xml.shredder.XmlShredder;

import org.jspecify.annotations.Nullable;
import javax.xml.stream.XMLEventReader;
import java.time.Instant;

/**
 * <h2>Description</h2>
 *
 * <p>
 * Interface to access nodes based on the Key/ParentKey/FirstChildKey/LeftSiblingKey
 * /RightSiblingKey/ChildCount/DescendantCount encoding. This encoding keeps the children ordered
 * but has no knowledge of the global node ordering. The underlying tree is accessed in a
 * cursor-like fashion.
 * </p>
 *
 * <h2>Convention</h2>
 *
 * <ol>
 * <li>Only a single thread accesses the single INodeWriteTransaction instance.</li>
 * <li><strong>Precondition</strong> before moving cursor:
 * <code>NodeWriteTrx.getNodeKey() == n</code>.</li>
 * <li><strong>Postcondition</strong> after modifying the cursor:
 * <code>(NodeWriteTrx.insertX() == m &amp;&amp;
 *       NodeWriteTrx.getNodeKey() == m)</code>.</li>
 * </ol>
 *
 * <h2>User Example</h2>
 *
 *
 * <pre>
 * // Without auto commit.
 * try (final XmlNodeTrx wtx = resManager.beginNodeWriteTrx()) {
 *   wtx.insertElementAsFirstChild(&quot;foo&quot;);
 *   wtx.commit();
 * }
 *
 * // With auto commit after every 10th modification.
 * try (final XmlNodeTrx wtx = resManager.beginNodeWriteTrx(10,
 * 		TimeUnit.MINUTES, 0)) {
 *   wtx.insertElementAsFirstChild(new QNm(&quot;foo&quot;));
 *   // 9 other modifications.
 *   // Auto commit.
 * }
 *
 * // With auto commit after every minute.
 * try (final XmlNodeTrx wtx = resManager.beginNodeWriteTrx(0,
 * 		TimeUnit.MINUTES, 1)) {
 *   wtx.insertElementAsFirstChild(new QName(&quot;foo&quot;));
 *   ...
 *   // Explicitly discard any modifications still pending before close.
 *   wtx.rollback();
 * }
 *
 * // With auto commit after every 10th modification and every second.
 * try (final XmlNodeTrx wtx = resManager.beginNodeWriteTrx(10,
 * 		TimeUnit.SECONDS, 1)) {
 *   wtx.insertElementAsFirstChild(new QNm(&quot;foo&quot;));
 *   ...
 *   wtx.rollback();
 * }
 * </pre>
 *
 *
 * <h2>Developer Example</h2>
 *
 *
 * <pre>
 *   public void someNodeWriteTrxMethod() {
 *     // This must be called to make sure the transaction is not closed.
 *     assertNotClosed();
 *     // This must be called to track the modifications.
 *     modificationCount++;
 *     ...
 *   }
 * </pre>
 *
 */
public interface XmlNodeTrx extends XmlNodeReadOnlyTrx, NodeTrx {

  /**
   * Begin a nestable publication scope, waiting for any earlier asynchronous commit to finish.
   * Count-based revision publication is suppressed and scheduled commits wait for the scope to end;
   * explicit commits are rejected. Private async-flush epochs may still rotate without publishing.
   *
   * <p>
   * Balance every successful call with {@link #endAtomicOperation()} on the same thread in a
   * {@code finally} block. A scope does not undo failed mutations: mark a failed operation
   * rollback-only with {@link #markRollbackOnly(Throwable)} before releasing the scope.
   * </p>
   */
  void beginAtomicOperation();

  /**
   * End a publication scope without committing. Auto-commit becomes eligible again after the
   * outermost scope ends.
   *
   * @throws IllegalStateException if there is no matching begin call on the current thread
   * @see #beginAtomicOperation()
   */
  void endAtomicOperation();

  enum Commit {
    Implicit,

    No
  }

  // --- Node Modifiers
  // --------------------------------------------------------

  /**
   * Copy subtree from another {@code database/resource/revision} (the subtree rooted at the provided
   * transaction) and insert as first child of the current node. The copy equals its source node by
   * node, including all white space; nothing is trimmed as it is by an import.
   * <p>
   * A source that stands on the document node of an empty document copies nothing: no node is
   * inserted and no error is raised. The cursor then stands on the current node's existing first
   * child, or on the current node itself when it has none, so the key it reports is not the key of a
   * copy.
   *
   * @param rtx read transaction reference which implements the {@link XmlNodeReadOnlyTrx} interface
   * @return the transaction instance
   * @throws SirixException if anything in sirix fails
   * @throws IllegalStateException if an element would be inserted beside the document node, or if the
   *         document would have two root elements (JAPI-304)
   * @throws NullPointerException if {@code rtx} is {@code null}
   */
  XmlNodeTrx copySubtreeAsFirstChild(XmlNodeReadOnlyTrx rtx);

  /**
   * Copy subtree from another {@code database/resource/revision} (the subtree rooted at the provided
   * transaction) and insert as left sibling of the current node. The copy equals its source node by
   * node, including all white space; nothing is trimmed as it is by an import.
   * <p>
   * A source that stands on the document node of an empty document copies nothing: no node is
   * inserted and no error is raised. The cursor then stands on the current node's existing left
   * sibling, or on the current node itself when it has none, so the key it reports is not the key of
   * a copy.
   *
   * @param rtx read transaction reference which implements the {@link XmlNodeReadOnlyTrx} interface
   * @return the transaction instance
   * @throws SirixException if anything in sirix fails
   * @throws IllegalStateException if an element would be inserted beside the document node, or if the
   *         document would have two root elements (JAPI-304)
   * @throws NullPointerException if {@code rtx} is {@code null}
   */
  XmlNodeTrx copySubtreeAsLeftSibling(XmlNodeReadOnlyTrx rtx);

  /**
   * Copy subtree from another {@code database/resource/revision} (the subtree rooted at the provided
   * transaction) and insert as right sibling of the current node. The copy equals its source node by
   * node, including all white space; nothing is trimmed as it is by an import.
   * <p>
   * A source that stands on the document node of an empty document copies nothing: no node is
   * inserted and no error is raised. The cursor then stands on the current node's existing right
   * sibling, or on the current node itself when it has none, so the key it reports is not the key of
   * a copy.
   *
   * @param rtx read transaction reference which implements the {@link XmlNodeReadOnlyTrx} interface
   * @return the transaction instance
   * @throws SirixException if anything in sirix fails
   * @throws IllegalStateException if an element would be inserted beside the document node, or if the
   *         document would have two root elements (JAPI-304)
   * @throws NullPointerException if {@code rtx} is {@code null}
   */
  XmlNodeTrx copySubtreeAsRightSibling(XmlNodeReadOnlyTrx rtx);

  /**
   * Replace a node with another node or subtree, depending on whether the replaced node is an
   * {@code element}- or a {@code text-}node.
   * <p>
   * The root element may be replaced by another element, whatever comments and processing
   * instructions stand beside it; they stay where they are.
   * <p>
   * The new content stands where the replaced node stood, in its own order, also when it has several
   * top-level nodes. If the call fails before it changed anything, the cursor stays on the node and
   * the transaction stays usable. If it fails later, for example because the content is not
   * well-formed, the transaction refuses every further change and the commit until it is rolled back.
   *
   * @param reader an XML reader
   * @return the transaction instance
   * @throws NullPointerException if {@code reader} is {@code null}
   * @throws SirixException if anything in Sirix fails
   * @throws IllegalStateException if the document would have two root elements, because a comment or
   *         a processing instruction beside the root element is replaced by an element (JAPI-304)
   */
  XmlNodeTrx replaceNode(XMLEventReader reader);

  /**
   * Replace a node with another node or subtree (the subtree rooted at the provided transaction),
   * depending on whether the replaced node is an {@code element}- or a {@code text-}node.
   * <p>
   * The root element may be replaced by another element, whatever comments and processing
   * instructions stand beside it; they stay where they are.
   * <p>
   * The new content stands where the replaced node stood, in its own order, also when it has several
   * top-level nodes. If the call fails before it changed anything, the cursor stays on the node and
   * the transaction stays usable. If it fails later, for example because the content is not
   * well-formed, the transaction refuses every further change and the commit until it is rolled back.
   *
   * @param rtx a read-only transaction, used to read from
   * @return the transaction instance
   * @throws SirixException if anything went wrong
   * @throws IllegalStateException if the document would have two root elements, because a comment or
   *         a processing instruction beside the root element is replaced by an element (JAPI-304)
   */
  XmlNodeTrx replaceNode(XmlNodeReadOnlyTrx rtx);

  /**
   * Move a subtree rooted at {@code fromKey} to the first child of the current node.
   *
   * @param fromKey root node key of the subtree to move
   * @return the transaction instance
   * @throws SirixException if move adaption fails
   * @throws IllegalArgumentException if {@code fromKey < 0}, {@code fromKey > maxNodeKey} or
   *         {@code fromKey == currentNodeKey}
   * @throws NullPointerException if {@code nodeToMove} does not exist, that is the node which is
   *         denoted by it's node key {@code fromKey}
   */
  XmlNodeTrx moveSubtreeToFirstChild(long fromKey);

  /**
   * Move a subtree rooted at {@code fromKey} to the right sibling of the current node. In case of the
   * moved node is a text-node the value of the current node is prepended to the moved node and
   * deleted afterwards. In this case the transaction is moved to the moved node.
   *
   * @param fromKey root node key of the subtree to move
   * @return the transaction instance
   * @throws SirixException if move adaption fails
   * @throws IllegalArgumentException if {@code fromKey < 0}, {@code fromKey > maxNodeKey} or
   *         {@code fromKey == currentNodeKey}
   * @throws NullPointerException if {@code nodeToMove} does not exist, that is the node which is
   *         denoted by it's node key {@code fromKey}
   */
  XmlNodeTrx moveSubtreeToRightSibling(long fromKey);

  /**
   * Move a subtree rooted at {@code fromKey} to the left sibling of the current node. In case of the
   * moved node is a text-node the value of the current node is prepended to the moved node and
   * deleted afterwards. In this case the transaction is moved to the moved node.
   *
   * <p>
   * If the subtree is already the immediate left sibling, no move is performed and the cursor stays
   * on the current node.
   *
   * @param fromKey root node key of the subtree to move
   * @return the transaction instance
   * @throws SirixException if move adaption fails
   * @throws IllegalArgumentException if {@code fromKey < 0}, {@code fromKey > maxNodeKey} or
   *         {@code fromKey == currentNodeKey}
   * @throws NullPointerException if {@code nodeToMove} does not exist, that is the node which is
   *         denoted by it's node key {@code fromKey}
   */
  XmlNodeTrx moveSubtreeToLeftSibling(long fromKey);

  /**
   * Insert new comment node as left sibling of currently selected node. The cursor is moved to the
   * inserted node.
   *
   * @param value value of node to insert
   * @throws SirixException if element node couldn't be inserted as first child
   * @throws NullPointerException if {@code value} is {@code null}
   * @return the transaction instance
   */
  XmlNodeTrx insertCommentAsLeftSibling(String value);

  /**
   * Insert new comment node as right sibling of currently selected node. The cursor is moved to the
   * inserted node.
   *
   * @param value value of node to insert
   * @throws SirixException if element node couldn't be inserted as first child
   * @throws NullPointerException if {@code value} is {@code null}
   * @return the transaction instance
   */
  XmlNodeTrx insertCommentAsRightSibling(String value);

  /**
   * Insert new comment node as first child of currently selected node. The cursor is moved to the
   * inserted node.
   *
   * @param value value of node to insert
   * @throws SirixException if element node couldn't be inserted as first child
   * @throws NullPointerException if {@code value} is {@code null}
   * @return the transaction instance
   */
  XmlNodeTrx insertCommentAsFirstChild(String value);

  /**
   * Insert new Processing Instruction node as left sibling of currently selected node. The cursor is
   * moved to the inserted node.
   *
   * @param target target of processing instruction
   * @param content content of processing instruction
   * @throws SirixException if the processing instruction couldn't be inserted as left sibling, for
   *         example because the cursor is on the document node
   * @throws NullPointerException if {@code content} or {@code target} is {@code null}
   * @return the transaction instance
   */
  XmlNodeTrx insertPIAsLeftSibling(String target, String content);

  /**
   * Insert new Processing Instruction node as right sibling of currently selected node. The cursor is
   * moved to the inserted node.
   *
   * @param target target of processing instruction
   * @param content content of processing instruction
   * @throws SirixException if the processing instruction couldn't be inserted as right sibling, for
   *         example because the cursor is on the document node
   * @throws NullPointerException if {@code content} or {@code target} is {@code null}
   * @return the transaction instance
   */
  XmlNodeTrx insertPIAsRightSibling(String target, String content);

  /**
   * Insert new Processing Instruction node as first child of currently selected node. The cursor is
   * moved to the inserted node.
   *
   * @param target target of processing instruction
   * @param content content of processing instruction
   * @throws SirixException if the processing instruction couldn't be inserted as first child
   * @throws NullPointerException if {@code content} or {@code target} is {@code null}
   * @return the transaction instance
   */
  XmlNodeTrx insertPIAsFirstChild(String target, String content);

  /**
   * Insert new element node as first child of currently selected node. The cursor is moved to the
   * inserted node.
   *
   * @param name {@link QNm} of node to insert
   * @throws SirixException if element node couldn't be inserted as first child
   * @throws NullPointerException if {@code name} is {@code null}
   * @return the transaction instance
   */
  XmlNodeTrx insertElementAsFirstChild(QNm name);

  /**
   * Insert new element node as left sibling of currently selected node. The cursor is moved to the
   * inserted node.
   *
   * @param name {@link QNm} of node to insert
   * @throws SirixException if element node couldn't be inserted as first child
   * @throws NullPointerException if {@code name} is {@code null}
   * @return the transaction instance
   */
  XmlNodeTrx insertElementAsLeftSibling(QNm name);

  /**
   * Insert new element node as right sibling of currently selected node. The transaction is moved to
   * the inserted node.
   *
   * @param name {@link QNm} of the new node
   * @throws SirixException if element node couldn't be inserted as right sibling
   * @throws NullPointerException if {@code name} is {@code null}
   * @return the transaction instance
   */
  XmlNodeTrx insertElementAsRightSibling(QNm name);

  /**
   * Insert text as first child of the currently selected node. Normally, adjacent text is
   * concatenated in document order without added whitespace, and the cursor moves to the resulting
   * text node. During Brackit pending-update application, text normalization is deferred until all
   * operations have run, so insertion creates a distinct text node.
   *
   * @param value value of node to insert
   * @throws SirixException if text node couldn't be inserted as first child
   * @throws NullPointerException if {@code value} is {@code null}
   * @return the transaction instance
   */
  XmlNodeTrx insertTextAsFirstChild(String value);

  /**
   * Insert text as left sibling of the currently selected node. Normalization and cursor positioning
   * follow {@link #insertTextAsFirstChild(String)}.
   *
   * @param value value of node to insert
   * @throws SirixException if text node couldn't be inserted as right sibling
   * @throws NullPointerException if {@code value} is {@code null}
   * @return the transaction instance
   */
  XmlNodeTrx insertTextAsLeftSibling(String value);

  /**
   * Insert text as right sibling of the currently selected node. Normalization and cursor positioning
   * follow {@link #insertTextAsFirstChild(String)}.
   *
   * @param value value of node to insert
   * @throws SirixException if text node couldn't be inserted as right sibling
   * @throws NullPointerException if {@code value} is {@code null}
   * @return the transaction instance
   */
  XmlNodeTrx insertTextAsRightSibling(String value);

  /**
   * Insert attribute in currently selected node. The cursor is moved to the inserted node.
   *
   * @param name {@link QNm} reference
   * @param value value of inserted node
   * @throws SirixException if attribute couldn't be inserted
   * @throws NullPointerException if {@code name} or {@code value} is null
   * @return the transaction instance
   */
  XmlNodeTrx insertAttribute(QNm name, String value);

  /**
   * Insert attribute in currently selected node. The cursor is moved depending on the value of
   * {@code pMove}.
   *
   * @param name {@link QNm} reference
   * @param value value of inserted node
   * @throws SirixException if attribute couldn't be inserted
   * @throws NullPointerException if {@code name} or {@code value} is null
   * @return the transaction instance
   */
  XmlNodeTrx insertAttribute(QNm name, String value, Movement move);

  /**
   * Insert namespace declaration in currently selected node. The cursor is moved to the inserted
   * node.
   *
   * @param name {@link QNm} reference
   * @throws SirixException if attribute couldn't be inserted
   * @throws NullPointerException if {@code name} is null
   * @return the current transaction
   */
  XmlNodeTrx insertNamespace(QNm name);

  /**
   * Insert namespace declaration in currently selected node. The cursor is moved depending on the
   * value of {@code pMove}.
   *
   * @param name {@link QNm} reference
   * @return the current transaction
   * @throws SirixException if attribute couldn't be inserted
   * @throws NullPointerException if {@code name} or {@code move} is null
   */
  XmlNodeTrx insertNamespace(QNm name, Movement move);

  /**
   * Insert a subtree as a first child. Comments and processing instructions before and behind its
   * element are inserted in their order at the same place. After a failure the transaction refuses
   * every further change and the commit until it is rolled back.
   *
   * @param reader {@link XMLEventReader} instance maybe derived from
   *        {@link XmlShredder#createStringReader(String)},
   *        {@link XmlShredder#createFileReader(java.io.FileInputStream)} or
   *        {@link XmlShredder#createQueueReader(java.util.Queue)}
   * @return the current transaction located at the root of the subtree which has been inserted
   * @throws SirixException if an I/O error occurs or another sirix internal error occurs
   * @throws IllegalStateException if the subtree would be inserted beside the document node, or if
   *         the document would have two root elements (JAPI-304)
   * @throws NullPointerException if {@code reader} or {@code insert} is {@code null}
   */
  XmlNodeTrx insertSubtreeAsFirstChild(XMLEventReader reader);

  /**
   * Insert a subtree as a first child. Comments and processing instructions before and behind its
   * element are inserted in their order at the same place. After a failure the transaction refuses
   * every further change and the commit until it is rolled back.
   *
   * @param reader {@link XMLEventReader} instance maybe derived from
   *        {@link XmlShredder#createStringReader(String)},
   *        {@link XmlShredder#createFileReader(java.io.FileInputStream)} or
   *        {@link XmlShredder#createQueueReader(java.util.Queue)}
   * @param commit determines if a commit should be done implicitly or not
   * @return the current transaction located at the root of the subtree which has been inserted
   * @throws SirixException if an I/O error occurs or another sirix internal error occurs
   * @throws IllegalStateException if the subtree would be inserted beside the document node, or if
   *         the document would have two root elements (JAPI-304)
   * @throws NullPointerException if {@code reader} or {@code insert} is {@code null}
   */
  XmlNodeTrx insertSubtreeAsFirstChild(XMLEventReader reader, Commit commit);

  /**
   * Insert a subtree as a right sibling. Comments and processing instructions before and behind its
   * element are inserted in their order at the same place. After a failure the transaction refuses
   * every further change and the commit until it is rolled back.
   *
   * @param reader {@link XMLEventReader} instance maybe derived from
   *        {@link XmlShredder#createStringReader(String)},
   *        {@link XmlShredder#createFileReader(java.io.FileInputStream)} or
   *        {@link XmlShredder#createQueueReader(java.util.Queue)}
   * @return the current transaction located at the root of the subtree which has been inserted
   * @throws SirixException if an I/O error occurs or another sirix internal error occurs
   * @throws IllegalStateException if the subtree would be inserted beside the document node, or if
   *         the document would have two root elements (JAPI-304)
   * @throws NullPointerException if {@code reader} or {@code insert} is {@code null}
   */
  XmlNodeTrx insertSubtreeAsRightSibling(XMLEventReader reader);

  /**
   * Insert a subtree as a right sibling. Comments and processing instructions before and behind its
   * element are inserted in their order at the same place. After a failure the transaction refuses
   * every further change and the commit until it is rolled back.
   *
   * @param reader {@link XMLEventReader} instance maybe derived from
   *        {@link XmlShredder#createStringReader(String)},
   *        {@link XmlShredder#createFileReader(java.io.FileInputStream)} or
   *        {@link XmlShredder#createQueueReader(java.util.Queue)}
   * @param commit determines if a commit should be done implicitly or not
   * @return the current transaction located at the root of the subtree which has been inserted
   * @throws SirixException if an I/O error occurs or another sirix internal error occurs
   * @throws IllegalStateException if the subtree would be inserted beside the document node, or if
   *         the document would have two root elements (JAPI-304)
   * @throws NullPointerException if {@code reader} or {@code insert} is {@code null}
   */
  XmlNodeTrx insertSubtreeAsRightSibling(XMLEventReader reader, Commit commit);

  /**
   * Insert a subtree as a left sibling. Comments and processing instructions before and behind its
   * element are inserted in their order at the same place. After a failure the transaction refuses
   * every further change and the commit until it is rolled back.
   *
   * @param reader {@link XMLEventReader} instance maybe derived from
   *        {@link XmlShredder#createStringReader(String)},
   *        {@link XmlShredder#createFileReader(java.io.FileInputStream)} or
   *        {@link XmlShredder#createQueueReader(java.util.Queue)}
   * @return the current transaction located at the root of the subtree which has been inserted
   * @throws SirixException if an I/O error occurs or another sirix internal error occurs
   * @throws IllegalStateException if the subtree would be inserted beside the document node, or if
   *         the document would have two root elements (JAPI-304)
   * @throws NullPointerException if {@code reader} or {@code insert} is {@code null}
   */
  XmlNodeTrx insertSubtreeAsLeftSibling(XMLEventReader reader);

  /**
   * Insert a subtree as a left sibling. Comments and processing instructions before and behind its
   * element are inserted in their order at the same place. After a failure the transaction refuses
   * every further change and the commit until it is rolled back.
   *
   * @param reader {@link XMLEventReader} instance maybe derived from
   *        {@link XmlShredder#createStringReader(String)},
   *        {@link XmlShredder#createFileReader(java.io.FileInputStream)} or
   *        {@link XmlShredder#createQueueReader(java.util.Queue)}
   * @param commit determines if a commit should be done implicitly or not
   * @return the current transaction located at the root of the subtree which has been inserted
   * @throws SirixException if an I/O error occurs or another sirix internal error occurs
   * @throws IllegalStateException if the subtree would be inserted beside the document node, or if
   *         the document would have two root elements (JAPI-304)
   * @throws NullPointerException if {@code reader} or {@code insert} is {@code null}
   */
  XmlNodeTrx insertSubtreeAsLeftSibling(XMLEventReader reader, Commit commit);

  /**
   * Remove the currently selected node and its descendants. Removing a non-text node normally merges
   * newly adjacent text siblings into the left sibling. During Brackit pending-update application,
   * this normalization is deferred until all operations have run.
   *
   * The cursor is located at the former right sibling. If there was no right sibling, it is located
   * at the former left sibling. If there was no left sibling, it is located at the former parent.
   *
   * @return the current transaction
   * @throws SirixException if node couldn't be removed
   */
  XmlNodeTrx remove();

  // --- Node Setters
  // -----------------------------------------------------------

  /**
   * Set QName of node.
   *
   * @param name new qualified name of node
   * @return the current transaction
   * @throws SirixIOException if can't set Name in node
   * @throws NullPointerException if {@code pName} is {@code null}
   */
  XmlNodeTrx setName(QNm name);

  /**
   * Set the value of a text, attribute, comment or processing-instruction node. An empty value
   * removes a text node immediately during ordinary writes; during Brackit pending-update
   * application, removal is deferred to final text normalization. Other supported node kinds retain
   * empty values.
   *
   * @param value new value of node
   * @return the current transaction
   * @throws SirixIOException if value couldn't be set
   * @throws NullPointerException if {@code value} is {@code null}
   */
  XmlNodeTrx setValue(String value);

  /**
   * Commit all modifications of the exclusive write transaction. Even commit if there are no
   * modification at all.
   *
   * @throws SirixException if this revision couldn't be commited
   */
  @Override
  default XmlNodeTrx commit() {
    return commit(null, null);
  }

  /**
   * Commit all modifications of the exclusive write transaction. Even commit if there are no
   * modification at all. The author assigns a commit message.
   *
   * @param commitMessage message of the commit
   * @throws SirixException if this revision couldn't be commited
   */
  @Override
  default XmlNodeTrx commit(@Nullable String commitMessage) {
    commit(commitMessage, null);
    return this;
  }

  /**
   * Commit all modifications of the exclusive write transaction. Even commit if there are no
   * modification at all. The author assigns a commit message.
   *
   * @param commitMessage message of the commit
   * @param commitTimestamp a commit timestamp
   * @throws SirixException if this revision couldn't be commited
   */
  @Override
  XmlNodeTrx commit(@Nullable String commitMessage, @Nullable Instant commitTimestamp);

  /**
   * Rollback all modifications of the exclusive write transaction.
   *
   * @throws SirixException if the changes in this revision couldn't be rollbacked
   */
  @Override
  XmlNodeTrx rollback();

  /**
   * Reverting all changes to the revision defined. This command has to be finalized with a commit. A
   * revert is always bound to a {@link XmlNodeReadOnlyTrx#moveToDocumentRoot()}.
   *
   * @param revision revert to the revision
   */
  @Override
  XmlNodeTrx revertTo(int revision);

  /**
   * See {@link NodeTrx#close()} for the write-transaction close contract.
   */
  @Override
  void close();

  /**
   * Add pre commit hook.
   *
   * @param hook pre commit hook
   */
  @Override
  XmlNodeTrx addPreCommitHook(PreCommitHook hook);

  /**
   * Add a post commit hook.
   *
   * @param hook post commit hook
   */
  @Override
  XmlNodeTrx addPostCommitHook(PostCommitHook hook);

  @Override
  XmlNodeTrx truncateTo(int revision);
}
