package io.sirix.service.xml.shredder;

import io.sirix.api.xml.XmlNodeTrx;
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

  /** Whether the content goes beside the node the transaction stood on, not below it. */
  private final boolean besideAnchor;

  /**
   * Constructor.
   *
   * @throws NullPointerException if {@code wtx} is {@code null} or {@code insertLocation} is
   *         {@code null}
   */
  public AbstractShredder(final XmlNodeTrx wtx, final InsertPosition insertLocation) {
    this.wtx = requireNonNull(wtx);
    this.insertLocation = requireNonNull(insertLocation);
    besideAnchor = insertLocation != InsertPosition.AS_FIRST_CHILD;
    parents = new LongArrayList();
    parents.push(Fixed.NULL_NODE_KEY.getStandardProperty());
  }

  /**
   * Where the next item goes: beside the item before it, or, as the first of its level, below its
   * parent. Only the first item of all goes where the caller wants the content to be.
   */
  private InsertPosition nextPosition() {
    if (parents.topLong() != Fixed.NULL_NODE_KEY.getStandardProperty()) {
      return InsertPosition.AS_RIGHT_SIBLING;
    }
    final InsertPosition position = insertLocation;
    insertLocation = InsertPosition.AS_FIRST_CHILD;
    return position;
  }

  private void replaceTop(final long key) {
    parents.popLong();
    parents.push(key);
  }

  // spec: JAPI-318 -- an empty comment is an item as well
  @Override
  public void processComment(final String commentValue) throws SirixException {
    final String value = requireNonNull(commentValue);
    replaceTop(switch (nextPosition()) {
      case AS_FIRST_CHILD -> wtx.insertCommentAsFirstChild(value).getNodeKey();
      case AS_RIGHT_SIBLING -> wtx.insertCommentAsRightSibling(value).getNodeKey();
      case AS_LEFT_SIBLING -> wtx.insertCommentAsLeftSibling(value).getNodeKey();
      default -> throw new AssertionError();
    });
  }

  @Override
  public void processPI(final String processingContent, final String processingTarget) throws SirixException {
    final String content = requireNonNull(processingContent);
    final String target = requireNonNull(processingTarget);

    if (!target.isEmpty()) {
      replaceTop(switch (nextPosition()) {
        case AS_FIRST_CHILD -> wtx.insertPIAsFirstChild(target, content).getNodeKey();
        case AS_RIGHT_SIBLING -> wtx.insertPIAsRightSibling(target, content).getNodeKey();
        case AS_LEFT_SIBLING -> wtx.insertPIAsLeftSibling(target, content).getNodeKey();
        default -> throw new AssertionError();
      });
    }
  }

  @Override
  public void processText(final String textValue) throws SirixException {
    final String text = requireNonNull(textValue);
    if (!text.isEmpty()) {
      replaceTop(switch (nextPosition()) {
        case AS_FIRST_CHILD -> wtx.insertTextAsFirstChild(text).getNodeKey();
        case AS_RIGHT_SIBLING -> wtx.insertTextAsRightSibling(text).getNodeKey();
        case AS_LEFT_SIBLING -> wtx.insertTextAsLeftSibling(text).getNodeKey();
        default -> throw new AssertionError();
      });
    }
  }

  @Override
  public void processStartTag(final QNm elementName) throws SirixException {
    final QNm name = requireNonNull(elementName);
    // The items before the element may have taken the caller's position already, so the level decides.
    if (besideAnchor && parents.size() == 1 && (wtx.getKind() == NodeKind.XML_DOCUMENT
        || wtx.getParentKey() == Fixed.DOCUMENT_NODE_KEY.getStandardProperty())) {
      throw new IllegalStateException("Subtree can not be inserted as sibling of document root or the root-element!");
    }
    replaceTop(switch (nextPosition()) {
      case AS_FIRST_CHILD -> wtx.insertElementAsFirstChild(name).getNodeKey();
      case AS_RIGHT_SIBLING -> wtx.insertElementAsRightSibling(name).getNodeKey();
      case AS_LEFT_SIBLING -> wtx.insertElementAsLeftSibling(name).getNodeKey();
      default -> throw new AssertionError();
    });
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
