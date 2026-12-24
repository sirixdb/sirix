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

  @Override
  public void processComment(final String commentValue) throws SirixException {
    final String value = requireNonNull(commentValue);
    if (!value.isEmpty()) {
      final long key;

      if (parents.topLong() == Fixed.NULL_NODE_KEY.getStandardProperty()) {
        key = wtx.insertCommentAsFirstChild(value).getNodeKey();
      } else {
        key = wtx.insertCommentAsRightSibling(value).getNodeKey();
      }

      parents.popLong();
      parents.push(key);
    }
  }

  @Override
  public void processPI(final String processingContent, final String processingTarget) throws SirixException {
    final String content = requireNonNull(processingContent);
    final String target = requireNonNull(processingTarget);

    if (!target.isEmpty()) {
      final long key;

      if (parents.topLong() == Fixed.NULL_NODE_KEY.getStandardProperty()) {
        key = wtx.insertPIAsFirstChild(target, content).getNodeKey();
      } else {
        key = wtx.insertPIAsRightSibling(target, content).getNodeKey();
      }

      parents.popLong();
      parents.push(key);
    }
  }

  @Override
  public void processText(final String textValue) throws SirixException {
    final String text = requireNonNull(textValue);
    if (!text.isEmpty()) {
      final long key;

      if (parents.topLong() == Fixed.NULL_NODE_KEY.getStandardProperty()) {
        key = wtx.insertTextAsFirstChild(text).getNodeKey();
      } else {
        key = wtx.insertTextAsRightSibling(text).getNodeKey();
      }

      parents.popLong();
      parents.push(key);
    }
  }

  @Override
  public void processStartTag(final QNm elementName) throws SirixException {
    final QNm name = requireNonNull(elementName);
    // Only the import's own top level can lie below the document node; deeper elements ask nothing.
    if (parents.size() == 1) {
      final boolean besideCursor = insertLocation == InsertPosition.AS_FIRST_CHILD
          && parents.topLong() != Fixed.NULL_NODE_KEY.getStandardProperty();
      RootElementRule.checkInsert(wtx, besideCursor
          ? InsertPosition.AS_RIGHT_SIBLING
          : insertLocation, replacedNodeKey);
    }
    long key;
    switch (insertLocation) {
      case AS_FIRST_CHILD -> {
        if (parents.topLong() == Fixed.NULL_NODE_KEY.getStandardProperty()) {
          key = wtx.insertElementAsFirstChild(name).getNodeKey();
        } else {
          key = wtx.insertElementAsRightSibling(name).getNodeKey();
        }
      }
      case AS_RIGHT_SIBLING -> {
        key = wtx.insertElementAsRightSibling(name).getNodeKey();
        insertLocation = InsertPosition.AS_FIRST_CHILD;
      }
      case AS_LEFT_SIBLING -> {
        key = wtx.insertElementAsLeftSibling(name).getNodeKey();
        insertLocation = InsertPosition.AS_FIRST_CHILD;
      }
      default -> throw new AssertionError();// Must not happen.
    }

    parents.popLong();
    parents.push(key);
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
