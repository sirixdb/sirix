package io.sirix.service.xml.shredder;

import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.access.trx.node.xml.InternalXmlNodeTrx;
import io.sirix.exception.SirixException;
import io.sirix.node.NodeKind;
import io.sirix.service.InsertPosition;
import io.sirix.settings.Fixed;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import io.brackit.query.atomic.QNm;

import static java.util.Objects.requireNonNull;

/**
 * Skeleton implementation of {@link Shredder} interface methods.
 * <p>
 * All methods throw {@link NullPointerException}s in case of {@code null} values for reference
 * parameters and check the arguments, whereas in case they are not valid a
 * {@link IllegalArgumentException} is thrown.
 *
 * @author Johannes Lichtenberger, University of Konstanz
 * @author Marc Kramis, Seabix GmbH
 *
 */
public abstract class AbstractShredder implements Shredder<String, QNm> {

  /** Sirix {@link XmlNodeTrx}. */
  private final XmlNodeTrx wtx;

  /** Keeps track of visited keys. */
  private final LongArrayList parents;

  /** Determines the import location of a new node. */
  private InsertPosition insertLocation;

  /**
   * Constructor.
   *
   * @throws NullPointerException if {@code wtx} is {@code null} or {@code insertLocation} is
   *         {@code null}
   */
  public AbstractShredder(final XmlNodeTrx wtx, final InsertPosition insertLocation) {
    this.wtx = requireNonNull(wtx);
    this.insertLocation = requireNonNull(insertLocation);
    parents = new LongArrayList();
    parents.push(Fixed.NULL_NODE_KEY.getStandardProperty());
  }

  protected final long beginContent() {
    return ((InternalXmlNodeTrx) wtx).beginContentInsertion(insertLocation);
  }

  protected final void endContent(final long previousBoundary, final long mutationSequence, final boolean success) {
    ((InternalXmlNodeTrx) wtx).endContentInsertion(previousBoundary, mutationSequence, success);
  }

  /**
   * Where the next node goes, relative to the cursor. The first node of the content takes the asked
   * position, of whatever kind it is (JAPI-315). Every later one stands beside the node inserted
   * before it, or is the first child of the element just opened.
   */
  private InsertPosition nextPosition() {
    if (parents.topLong() != Fixed.NULL_NODE_KEY.getStandardProperty()) {
      return InsertPosition.AS_RIGHT_SIBLING;
    }
    final InsertPosition position = insertLocation;
    if (position != InsertPosition.AS_FIRST_CHILD) {
      if (wtx.getKind() == NodeKind.XML_DOCUMENT) {
        throw new IllegalStateException("Subtree can not be inserted as sibling of document root!");
      }
      insertLocation = InsertPosition.AS_FIRST_CHILD;
    }
    return position;
  }

  /** Records the node the cursor stands on as the one inserted last. */
  private void inserted() {
    parents.popLong();
    parents.push(wtx.getNodeKey());
  }

  /**
   * A handler may be driven by its caller, without {@link #beginContent()}: a node that fails then
   * takes the nodes before it with it ({@code spec: TXN-315}).
   */
  private void contentFailed(final Throwable failure) {
    if (parents.getLong(0) != Fixed.NULL_NODE_KEY.getStandardProperty()) {
      wtx.markRollbackOnly(failure);
    }
  }

  // spec: JAPI-318 -- an empty comment is an item as well
  @Override
  public void processComment(final String commentValue) throws SirixException {
    final String value = requireNonNull(commentValue);
    try {
      switch (nextPosition()) {
        case AS_FIRST_CHILD -> wtx.insertCommentAsFirstChild(value);
        case AS_LEFT_SIBLING -> wtx.insertCommentAsLeftSibling(value);
        case AS_RIGHT_SIBLING -> wtx.insertCommentAsRightSibling(value);
        default -> throw new AssertionError();// Must not happen.
      }
    } catch (final RuntimeException | Error failure) {
      contentFailed(failure);
      throw failure;
    }
    inserted();
  }

  @Override
  public void processPI(final String processingContent, final String processingTarget) throws SirixException {
    final String content = requireNonNull(processingContent);
    final String target = requireNonNull(processingTarget);

    if (!target.isEmpty()) {
      try {
        switch (nextPosition()) {
          case AS_FIRST_CHILD -> wtx.insertPIAsFirstChild(target, content);
          case AS_LEFT_SIBLING -> wtx.insertPIAsLeftSibling(target, content);
          case AS_RIGHT_SIBLING -> wtx.insertPIAsRightSibling(target, content);
          default -> throw new AssertionError();// Must not happen.
        }
      } catch (final RuntimeException | Error failure) {
        contentFailed(failure);
        throw failure;
      }
      inserted();
    }
  }

  @Override
  public void processText(final String textValue) throws SirixException {
    final String text = requireNonNull(textValue);
    if (!text.isEmpty()) {
      try {
        switch (nextPosition()) {
          case AS_FIRST_CHILD -> wtx.insertTextAsFirstChild(text);
          case AS_LEFT_SIBLING -> wtx.insertTextAsLeftSibling(text);
          case AS_RIGHT_SIBLING -> wtx.insertTextAsRightSibling(text);
          default -> throw new AssertionError();// Must not happen.
        }
      } catch (final RuntimeException | Error failure) {
        contentFailed(failure);
        throw failure;
      }
      inserted();
    }
  }

  @Override
  public void processStartTag(final QNm elementName) throws SirixException {
    final QNm name = requireNonNull(elementName);
    try {
      switch (nextPosition()) {
        case AS_FIRST_CHILD -> wtx.insertElementAsFirstChild(name);
        case AS_LEFT_SIBLING -> wtx.insertElementAsLeftSibling(name);
        case AS_RIGHT_SIBLING -> wtx.insertElementAsRightSibling(name);
        default -> throw new AssertionError();// Must not happen.
      }
    } catch (final RuntimeException | Error failure) {
      contentFailed(failure);
      throw failure;
    }
    inserted();
    parents.push(Fixed.NULL_NODE_KEY.getStandardProperty());
  }

  @Override
  public void processEndTag(final QNm elementName) {
    parents.popLong();
    wtx.moveTo(parents.topLong());
  }

  @Override
  public void processEmptyElement(final QNm elementName) throws SirixException {
    processStartTag(elementName);
    processEndTag(elementName);
  }
}
