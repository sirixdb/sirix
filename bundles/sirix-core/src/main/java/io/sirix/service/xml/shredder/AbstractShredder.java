package io.sirix.service.xml.shredder;

import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.exception.SirixException;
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

  /** The node the caller removes after the import, which does not count as a root element. */
  private final long replacedNodeKey;

  /**
   * Constructor.
   *
   * @param wtx the transaction the nodes are inserted with
   * @param insertLocation where the first node is inserted, relative to the cursor
   * @throws NullPointerException if {@code wtx} is {@code null} or {@code insertLocation} is
   *         {@code null}
   */
  public AbstractShredder(final XmlNodeTrx wtx, final InsertPosition insertLocation) {
    this(wtx, insertLocation, RootElementRule.NO_REPLACED_NODE);
  }

  /**
   * Constructor for an import that replaces a node: the caller removes that node afterwards, so an
   * element may take the place of the root element (JAPI-304).
   *
   * @param wtx the transaction the nodes are inserted with
   * @param insertLocation where the first node is inserted, relative to the cursor
   * @param replacedNodeKey the key of the node the caller removes after the import, or
   *        {@link RootElementRule#NO_REPLACED_NODE}
   * @throws NullPointerException if {@code wtx} is {@code null} or {@code insertLocation} is
   *         {@code null}
   */
  protected AbstractShredder(final XmlNodeTrx wtx, final InsertPosition insertLocation, final long replacedNodeKey) {
    this.wtx = requireNonNull(wtx);
    this.insertLocation = requireNonNull(insertLocation);
    this.replacedNodeKey = replacedNodeKey;
    parents = new LongArrayList();
    parents.push(Fixed.NULL_NODE_KEY.getStandardProperty());
  }

  /**
   * Whether this shredder has inserted a node yet, so that a failure leaves a part of the content in
   * the document.
   */
  protected final boolean hasInserted() {
    return parents.size() > 1 || parents.topLong() != Fixed.NULL_NODE_KEY.getStandardProperty();
  }

  /**
   * Where the next node goes, relative to the cursor. The first node of the import takes the asked
   * position, of whatever kind it is. Every later one stands beside the node inserted before it, or
   * is the first child of the element just opened.
   */
  private InsertPosition nextPosition() {
    if (parents.topLong() != Fixed.NULL_NODE_KEY.getStandardProperty()) {
      return InsertPosition.AS_RIGHT_SIBLING;
    }
    final InsertPosition position = insertLocation;
    if (position != InsertPosition.AS_FIRST_CHILD) {
      RootElementRule.checkPlace(wtx, position);
      insertLocation = InsertPosition.AS_FIRST_CHILD;
    }
    return position;
  }

  /** Records the node the cursor stands on as the one inserted last. */
  private void inserted() {
    parents.popLong();
    parents.push(wtx.getNodeKey());
  }

  @Override
  public void processComment(final String commentValue) throws SirixException {
    final String value = requireNonNull(commentValue);
    if (!value.isEmpty()) {
      switch (nextPosition()) {
        case AS_FIRST_CHILD -> wtx.insertCommentAsFirstChild(value);
        case AS_LEFT_SIBLING -> wtx.insertCommentAsLeftSibling(value);
        case AS_RIGHT_SIBLING -> wtx.insertCommentAsRightSibling(value);
        default -> throw new AssertionError();// Must not happen.
      }
      inserted();
    }
  }

  @Override
  public void processPI(final String processingContent, final String processingTarget) throws SirixException {
    final String content = requireNonNull(processingContent);
    final String target = requireNonNull(processingTarget);

    if (!target.isEmpty()) {
      switch (nextPosition()) {
        case AS_FIRST_CHILD -> wtx.insertPIAsFirstChild(target, content);
        case AS_LEFT_SIBLING -> wtx.insertPIAsLeftSibling(target, content);
        case AS_RIGHT_SIBLING -> wtx.insertPIAsRightSibling(target, content);
        default -> throw new AssertionError();// Must not happen.
      }
      inserted();
    }
  }

  @Override
  public void processText(final String textValue) throws SirixException {
    final String text = requireNonNull(textValue);
    if (!text.isEmpty()) {
      switch (nextPosition()) {
        case AS_FIRST_CHILD -> wtx.insertTextAsFirstChild(text);
        case AS_LEFT_SIBLING -> wtx.insertTextAsLeftSibling(text);
        case AS_RIGHT_SIBLING -> wtx.insertTextAsRightSibling(text);
        default -> throw new AssertionError();// Must not happen.
      }
      inserted();
    }
  }

  @Override
  public void processStartTag(final QNm elementName) throws SirixException {
    final QNm name = requireNonNull(elementName);
    final InsertPosition position = nextPosition();
    // Only the import's own top level can lie below the document node; deeper elements ask nothing.
    if (parents.size() == 1) {
      checkRootElement(position);
    }
    switch (position) {
      case AS_FIRST_CHILD -> wtx.insertElementAsFirstChild(name);
      case AS_LEFT_SIBLING -> wtx.insertElementAsLeftSibling(name);
      case AS_RIGHT_SIBLING -> wtx.insertElementAsRightSibling(name);
      default -> throw new AssertionError();// Must not happen.
    }
    inserted();
    parents.push(Fixed.NULL_NODE_KEY.getStandardProperty());
  }

  /**
   * Asks for a top-level element whether the document has room for it. If nodes of the content are
   * inserted already, the refusal comes too late to leave the document as it was, so the transaction
   * has to be rolled back (JAPI-304).
   */
  private void checkRootElement(final InsertPosition position) {
    try {
      RootElementRule.checkInsert(wtx, position, replacedNodeKey);
    } catch (final IllegalStateException refusal) {
      if (hasInserted()) {
        wtx.markRollbackOnly(refusal);
      }
      throw refusal;
    }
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
