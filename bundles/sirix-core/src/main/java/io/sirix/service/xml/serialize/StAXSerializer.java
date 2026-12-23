/**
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

package io.sirix.service.xml.serialize;

import io.sirix.api.Axis;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.axis.DescendantAxis;
import io.sirix.axis.IncludeSelf;
import io.sirix.node.NodeKind;
import io.brackit.query.atomic.QNm;
import io.sirix.axis.filter.FilterAxis;
import io.sirix.axis.filter.xml.TextFilter;

import javax.xml.namespace.NamespaceContext;
import javax.xml.namespace.QName;
import javax.xml.stream.Location;
import javax.xml.stream.XMLEventFactory;
import javax.xml.stream.XMLEventReader;
import javax.xml.stream.XMLStreamConstants;
import javax.xml.stream.XMLStreamException;
import javax.xml.stream.events.Attribute;
import javax.xml.stream.events.Characters;
import javax.xml.stream.events.EndElement;
import javax.xml.stream.events.Namespace;
import javax.xml.stream.events.StartElement;
import javax.xml.stream.events.XMLEvent;
import java.io.IOException;
import java.io.Writer;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;

import static java.util.Objects.requireNonNull;

/**
 *
 * <p>
 * Provides a StAX implementation (event API) for retrieving a sirix database.
 * </p>
 *
 * @author Johannes Lichtenberger, University of Konstanz
 *
 */
public final class StAXSerializer implements XMLEventReader {

  /**
   * Determines if start tags have to be closed, thus if end tags have to be emitted.
   */
  private boolean mCloseElements;

  /** {@link XMLEvent}. */
  private XMLEvent mEvent;

  /** {@link XMLEventFactory} to create events. */
  private final XMLEventFactory mFac = XMLEventFactory.newFactory();

  /** Current node key. */
  private long mKey;

  /** Determines if all end tags have been emitted. */
  private boolean mCloseElementsEmitted;

  /** Determines if nextTag() method has been called. */
  private boolean mNextTag;

  /** {@link Axis} for iteration. */
  private final Axis mAxis;

  /** Stack for reading end element. */
  private final Deque<Long> mStack;

  /**
   * Determines if the cursor has to move back after empty elements or go up in the tree (used in
   * getElementText().
   */
  private boolean mToLastKey;

  /**
   * Last emitted key (start tags, text... except end tags; used in getElementText()).
   */
  private long mLastKey;

  /** Determines if {@link XmlNodeReadOnlyTrx} should be closed afterwards. */
  private final boolean mCloseRtx;

  /** First call. */
  private boolean mFirst;

  /** Determines if end document event should be emitted or not. */
  private boolean mEmitEndDocument;

  /**
   * Determines if the serializer must emit a new element in the next call to nextEvent.
   */
  private boolean mHasNext;

  /** Right sibling key of start node. */
  private final long mStartRightSibling;

  /** Parent key of start node. */
  private final long mStartParent;

  /** Determines if {@code hasNext()} has been called. */
  private boolean mCalledHasNext;

  /**
   * Initialize XMLStreamReader implementation with transaction. The cursor points to the node the
   * XMLStreamReader starts to read. Do not serialize the tank ids.
   *
   * @param rtx {@link XmlNodeReadOnlyTrx} which is used to iterate over and generate StAX events
   */
  public StAXSerializer(final XmlNodeReadOnlyTrx rtx) {
    this(rtx, true);
  }

  /**
   * Initialize XMLStreamReader implementation with transaction. The cursor points to the node the
   * XMLStreamReader starts to read. Do not serialize the tank ids.
   *
   * @param pRtx {@link XmlNodeReadOnlyTrx} which is used to iterate over and generate StAX events
   * @param pCloseRtx Determines if rtx should be closed afterwards.
   */
  public StAXSerializer(final XmlNodeReadOnlyTrx pRtx, final boolean pCloseRtx) {
    mNextTag = false;
    mAxis = new DescendantAxis(requireNonNull(pRtx), IncludeSelf.YES);
    mCloseRtx = pCloseRtx;
    mStack = new ArrayDeque<>();
    mFirst = true;
    mEmitEndDocument = true;
    mHasNext = true;
    mStartParent = pRtx.getParentKey();
    mStartRightSibling = pRtx.getRightSiblingKey();
  }

  /**
   * Emit end tag.
   *
   * @param rtx Sirix reading transaction {@link XmlNodeReadOnlyTrx}
   */
  private void emitEndTag(final XmlNodeReadOnlyTrx rtx) {
    final long nodeKey = rtx.getNodeKey();
    final QNm qName = rtx.getName();
    mEvent = mFac.createEndElement(new QName(qName.getNamespaceURI(), qName.getLocalName(), qName.getPrefix()),
        new NamespaceIterator(rtx));
    rtx.moveTo(nodeKey);
  }

  /**
   * Emit a node.
   *
   * @param rtx Sirix reading transaction {@link XmlNodeReadOnlyTrx}
   */
  private void emitNode(final XmlNodeReadOnlyTrx rtx) {
    switch (rtx.getKind()) {
      case XML_DOCUMENT:
        mEvent = mFac.createStartDocument();
        break;
      case ELEMENT:
        final long key = rtx.getNodeKey();
        final QNm qName = rtx.getName();
        // Attributes are kept in document order: the JDK start element stores them in a hash map.
        mEvent = new OrderedStartElement(new QName(qName.getNamespaceURI(), qName.getLocalName(), qName.getPrefix()),
            drain(new AttributeIterator(rtx)), drain(new NamespaceIterator(rtx)));
        rtx.moveTo(key);
        break;
      case TEXT:
        // Text content is emitted VERBATIM: the StAX contract is that Characters#getData()
        // carries UNESCAPED character data (XMLEventWriters escape on serialization).
        // Escaping here double-escaped external consumers and silently CORRUPTED subtree
        // copies: XmlNodeTrxImpl#copy pipes these events into XmlShredder, which stores
        // getData() as-is — 'fish & chips' was persisted as 'fish &amp; chips' in the copy.
        mEvent = mFac.createCharacters(rtx.getValue());
        break;
      case COMMENT:
        // Comment content is emitted VERBATIM: parsers do NOT expand character references
        // inside comments, so escaping here corrupted round-trips ('&' in a stored comment
        // came back as the literal text "&amp;"). XML-illegal characters and the forbidden
        // "--" sequence are rejected on insert (XmlNodeTrxImpl#comment).
        mEvent = mFac.createComment(rtx.getValue());
        break;
      case PROCESSING_INSTRUCTION:
        mEvent = mFac.createProcessingInstruction(rtx.getName().getLocalName(), rtx.getValue());
        break;
      // $CASES-OMITTED$
      default:
        throw new IllegalStateException("Kind not known!");
    }
  }

  @Override
  public void close() throws XMLStreamException {
    if (mCloseRtx) {
      mAxis.asXmlNodeReadTrx().close();
    }
  }

  @Override
  public String getElementText() throws XMLStreamException {
    final XmlNodeReadOnlyTrx rtx = mAxis.asXmlNodeReadTrx();
    final long nodeKey = rtx.getNodeKey();

    /*
     * The cursor has to move back (once) after determining, that a closing tag would be the next event
     * (precond: closeElement and either goBack or goUp is true).
     */
    if (mCloseElements && mToLastKey) {
      rtx.moveTo(mLastKey);
    }

    if (mEvent.getEventType() != XMLStreamConstants.START_ELEMENT) {
      rtx.moveTo(nodeKey);
      throw new XMLStreamException("getElementText() only can be called on a start element");
    }
    final var textFilterAxis = new FilterAxis<>(new DescendantAxis(rtx), new TextFilter(rtx));
    final StringBuilder strBuilder = new StringBuilder();

    while (textFilterAxis.hasNext()) {
      textFilterAxis.next();
      strBuilder.append(rtx.getValue());
    }

    rtx.moveTo(nodeKey);
    // Like Characters#getData(), getElementText() returns UNESCAPED character data per the
    // StAX contract — escaping is the writer's job on serialization.
    return strBuilder.toString();
  }

  @Override
  public Object getProperty(final String name) throws IllegalArgumentException {
    throw new UnsupportedOperationException();
  }

  @Override
  public boolean hasNext() {
    boolean retVal = false;

    if (!mStack.isEmpty() && (mCloseElements || mCloseElementsEmitted)) {
      /*
       * mAxis.hasNext() can't be used in this case, because it would iterate to the next node but at
       * first all end-tags have to be emitted.
       */
      retVal = true;
    } else {
      retVal = mAxis.hasNext();
    }

    if (!retVal && mEmitEndDocument) {
      mHasNext = false;
      retVal = !retVal;
    }

    return retVal;
  }

  @Override
  public XMLEvent nextEvent() throws XMLStreamException {
    if (!mCalledHasNext) {
      if (!hasNext()) {
        throw new NoSuchElementException();
      }
    }
    try {
      if (mHasNext && !mCloseElements && !mCloseElementsEmitted) {
        mKey = mAxis.next();

        if (mNextTag) {
          if (mAxis.asXmlNodeReadTrx().getKind() != NodeKind.ELEMENT) {
            throw new XMLStreamException("The next tag isn't a start- or end-tag!");
          }
          mNextTag = false;
        }
      }
      if (!mHasNext && mEmitEndDocument) {
        mEmitEndDocument = false;
        mEvent = mFac.createEndDocument();
      } else {
        emit(mAxis.asXmlNodeReadTrx());
      }
    } catch (final IOException e) {
      throw new IllegalStateException(e);
    }

    mFirst = false;
    return mEvent;
  }

  @Override
  public XMLEvent nextTag() throws XMLStreamException {
    mNextTag = true;
    return nextEvent();
  }

  @Override
  public XMLEvent peek() throws XMLStreamException {
    final long currNodeKey = mAxis.asXmlNodeReadTrx().getNodeKey();
    final XmlNodeReadOnlyTrx rtx = mAxis.asXmlNodeReadTrx();

    if (!mHasNext && mEmitEndDocument) {
      mEvent = mFac.createEndDocument();
    } else if (!mHasNext) {
      return null;
    } else {
      if (mCloseElements && !mCloseElementsEmitted && !mStack.isEmpty()) {
        rtx.moveTo(mStack.peek());
        emitEndTag(rtx);
      } else {
        if (mFirst && mAxis.includeSelf() == IncludeSelf.YES) {
          emitNode(rtx);
        } else {
          if (rtx.hasFirstChild()) {
            rtx.moveToFirstChild();
            emitNode(rtx);
          } else if (rtx.hasRightSibling()) {
            if (rtx.getRightSiblingKey() == mStartRightSibling) {
              mEvent = mFac.createEndDocument();
            } else {
              rtx.moveToRightSibling();
              final NodeKind nodeKind = rtx.getKind();
              processNode(nodeKind);
            }
          } else if (rtx.hasParent()) {
            if (rtx.getParentKey() == mStartParent) {
              mEvent = mFac.createEndDocument();
            } else {
              rtx.moveToParent();
              emitEndTag(rtx);
            }
          }
        }
      }
    }

    rtx.moveTo(currNodeKey);
    mFirst = false;
    return mEvent;
  }

  /**
   * Just calls {@link #nextEvent()}.
   *
   * @return next event
   */
  @Override
  public Object next() {
    try {
      mEvent = nextEvent();
    } catch (final XMLStreamException e) {
      throw new IllegalStateException(e);
    }

    return mEvent;
  }

  @Override
  public void remove() {
    throw new UnsupportedOperationException("Not supported!");
  }

  /**
   * Determines if a node or an end element has to be emitted.
   *
   * @param nodeKind the node kind
   */
  private void processNode(final NodeKind nodeKind) {
    assert nodeKind != null;
    switch (nodeKind) {
      case ELEMENT:
        emitEndTag(mAxis.asXmlNodeReadTrx());
        break;
      case PROCESSING_INSTRUCTION:
      case COMMENT:
      case TEXT:
        emitNode(mAxis.asXmlNodeReadTrx());
        break;
      // $CASES-OMITTED$
      default:
        // Do nothing.
    }
  }

  /**
   * Move to node and emit it.
   *
   * @param rtx Read Transaction.
   * @throws IOException if any I/O error occurred
   */
  private void emit(final XmlNodeReadOnlyTrx rtx) throws IOException {
    assert rtx != null;
    // Emit pending end elements.
    if (mCloseElements) {
      if (!mStack.isEmpty() && mStack.peek() != rtx.getLeftSiblingKey()) {
        rtx.moveTo(mStack.pop());
        emitEndTag(rtx);
        rtx.moveTo(mKey);
      } else if (!mStack.isEmpty()) {
        rtx.moveTo(mStack.pop());
        emitEndTag(rtx);
        rtx.moveTo(mKey);
        mCloseElementsEmitted = true;
        mCloseElements = false;
      }
    } else {
      mCloseElementsEmitted = false;

      // Emit node.
      emitNode(rtx);

      mLastKey = rtx.getNodeKey();

      // Push end element to stack if we are a start element.
      if (rtx.getKind() == NodeKind.ELEMENT) {
        mStack.push(mLastKey);
      }

      // Remember to emit all pending end elements from stack if
      // required.
      if ((!rtx.hasFirstChild() && !rtx.hasRightSibling())
          || (rtx.getKind() == NodeKind.ELEMENT && !rtx.hasFirstChild())) {
        moveToNextNode();
      }
    }
  }

  /**
   * Move to next node in tree either in case of a right sibling of an empty element or if no further
   * child and no right sibling can be found, so that the next node is in the following axis.
   */
  private void moveToNextNode() {
    mToLastKey = true;
    if (mAxis.hasNext()) {
      mKey = mAxis.next();
    }
    mCloseElements = true;
  }

  /**
   * Copies the remaining items of an iterator into a list that keeps their order.
   *
   * @param iterator the iterator to drain
   * @return the items in iteration order
   */
  private static <T> List<T> drain(final Iterator<T> iterator) {
    final List<T> items = new ArrayList<>();
    while (iterator.hasNext()) {
      items.add(iterator.next());
    }
    return items;
  }

  /**
   * Start element that reports its attributes and namespaces in document order. The JDK start
   * element keeps attributes in a hash map, so a subtree copy built from it would reorder them.
   */
  private static final class OrderedStartElement implements StartElement {

    /** Element name. */
    private final QName mName;

    /** Attributes in document order. */
    private final List<Attribute> mAttributes;

    /** Namespaces in document order. */
    private final List<Namespace> mNamespaces;

    /**
     * Constructor.
     *
     * @param name element name
     * @param attributes attributes in document order
     * @param namespaces namespaces in document order
     */
    OrderedStartElement(final QName name, final List<Attribute> attributes, final List<Namespace> namespaces) {
      mName = requireNonNull(name);
      mAttributes = requireNonNull(attributes);
      mNamespaces = requireNonNull(namespaces);
    }

    @Override
    public QName getName() {
      return mName;
    }

    @Override
    public Attribute getAttributeByName(final QName name) {
      for (final Attribute attribute : mAttributes) {
        if (attribute.getName().equals(name)) {
          return attribute;
        }
      }
      return null;
    }

    @Override
    public Iterator<Attribute> getAttributes() {
      return mAttributes.iterator();
    }

    @Override
    public Iterator<Namespace> getNamespaces() {
      return mNamespaces.iterator();
    }

    @Override
    public String getNamespaceURI(final String prefix) {
      for (final Namespace namespace : mNamespaces) {
        if (namespace.getPrefix().equals(prefix)) {
          return namespace.getNamespaceURI();
        }
      }
      return null;
    }

    @Override
    public NamespaceContext getNamespaceContext() {
      return null;
    }

    @Override
    public int getEventType() {
      return XMLStreamConstants.START_ELEMENT;
    }

    @Override
    public Location getLocation() {
      return null;
    }

    @Override
    public boolean isStartElement() {
      return true;
    }

    @Override
    public boolean isAttribute() {
      return false;
    }

    @Override
    public boolean isNamespace() {
      return false;
    }

    @Override
    public boolean isEndElement() {
      return false;
    }

    @Override
    public boolean isEntityReference() {
      return false;
    }

    @Override
    public boolean isProcessingInstruction() {
      return false;
    }

    @Override
    public boolean isCharacters() {
      return false;
    }

    @Override
    public boolean isStartDocument() {
      return false;
    }

    @Override
    public boolean isEndDocument() {
      return false;
    }

    @Override
    public StartElement asStartElement() {
      return this;
    }

    @Override
    public EndElement asEndElement() {
      throw new ClassCastException("Not an end element");
    }

    @Override
    public Characters asCharacters() {
      throw new ClassCastException("Not characters");
    }

    @Override
    public QName getSchemaType() {
      return null;
    }

    @Override
    public void writeAsEncodedUnicode(final Writer writer) throws XMLStreamException {
      try {
        writer.write('<');
        writer.write(mName.getPrefix().isEmpty() ? mName.getLocalPart() : mName.getPrefix() + ":" + mName.getLocalPart());
        for (final Namespace namespace : mNamespaces) {
          writer.write(" xmlns" + (namespace.getPrefix().isEmpty() ? "" : ":" + namespace.getPrefix()) + "=\""
              + escapeAttribute(namespace.getNamespaceURI()) + "\"");
        }
        for (final Attribute attribute : mAttributes) {
          final QName attName = attribute.getName();
          writer.write(" " + (attName.getPrefix().isEmpty() ? attName.getLocalPart()
              : attName.getPrefix() + ":" + attName.getLocalPart()) + "=\"" + escapeAttribute(attribute.getValue()) + "\"");
        }
        writer.write('>');
      } catch (final IOException e) {
        throw new XMLStreamException(e);
      }
    }

    /**
     * Escapes the characters that are not allowed in a double-quoted attribute value.
     *
     * @param value unescaped value
     * @return escaped value
     */
    private static String escapeAttribute(final String value) {
      return value.replace("&", "&amp;").replace("<", "&lt;").replace("\"", "&quot;");
    }
  }

  /**
   * Implementation of an attribute-iterator.
   */
  private static final class AttributeIterator implements Iterator<Attribute> {

    /**
     * {@link XmlNodeReadOnlyTrx} implementation.
     */
    private final XmlNodeReadOnlyTrx mRtx;

    /** Number of attribute nodes. */
    private final int mAttCount;

    /** Index of attribute node. */
    private int mIndex;

    /** Node key. */
    private final long mNodeKey;

    /** Factory to create nodes {@link XMLEventFactory}. */
    private final XMLEventFactory mFac = XMLEventFactory.newFactory();

    /**
     * Constructor.
     *
     * @param rtx reference implementing the {@link XmlNodeReadOnlyTrx} interface
     */
    public AttributeIterator(final XmlNodeReadOnlyTrx rtx) {
      mRtx = requireNonNull(rtx);
      mNodeKey = mRtx.getNodeKey();
      mIndex = 0;

      if (mRtx.getKind() == NodeKind.ELEMENT) {
        mAttCount = mRtx.getAttributeCount();
      } else {
        mAttCount = 0;
      }
    }

    @Override
    public boolean hasNext() {
      boolean retVal = false;

      if (mIndex < mAttCount) {
        retVal = true;
      }

      return retVal;
    }

    @Override
    public Attribute next() {
      mRtx.moveTo(mNodeKey);
      mRtx.moveToAttribute(mIndex++);
      assert mRtx.getKind() == NodeKind.ATTRIBUTE;
      final QNm qName = mRtx.getName();
      // Attribute values are emitted VERBATIM: the StAX contract is that Attribute#getValue()
      // carries the UNESCAPED (normalized) value — XMLEventWriters escape on serialization.
      // Escaping here corrupted subtree copies (XmlShredder stores getValue() as-is).
      final String value = mRtx.getValue();
      mRtx.moveTo(mNodeKey);
      return mFac.createAttribute(new QName(qName.getNamespaceURI(), qName.getLocalName(), qName.getPrefix()), value);
    }

    @Override
    public void remove() {
      throw new UnsupportedOperationException("Not supported!");
    }
  }

  /**
   * Implementation of a namespace iterator.
   */
  private static final class NamespaceIterator implements Iterator<Namespace> {

    /**
     * Sirix {@link XmlNodeReadOnlyTrx}.
     */
    private final XmlNodeReadOnlyTrx mRtx;

    /** Number of namespace nodes. */
    private final int mNamespCount;

    /** Index of namespace node. */
    private int mIndex;

    /** Node key. */
    private final long mNodeKey;

    /** Factory to create nodes {@link XMLEventFactory}. */
    private final XMLEventFactory mFac = XMLEventFactory.newInstance();

    /**
     * Constructor.
     *
     * @param rtx reference implementing the {@link XmlNodeReadOnlyTrx} interface
     */
    public NamespaceIterator(final XmlNodeReadOnlyTrx rtx) {
      mRtx = requireNonNull(rtx);
      mNodeKey = mRtx.getNodeKey();
      mIndex = 0;

      if (mRtx.getKind() == NodeKind.ELEMENT) {
        mNamespCount = mRtx.getNamespaceCount();
      } else {
        mNamespCount = 0;
      }
    }

    @Override
    public boolean hasNext() {
      boolean retVal = false;

      if (mIndex < mNamespCount) {
        retVal = true;
      }

      return retVal;
    }

    @Override
    public Namespace next() {
      mRtx.moveTo(mNodeKey);
      mRtx.moveToNamespace(mIndex++);
      assert mRtx.getKind() == NodeKind.NAMESPACE;
      final QNm qName = mRtx.getName();
      mRtx.moveTo(mNodeKey);
      return mFac.createNamespace(qName.getPrefix(), qName.getNamespaceURI());
    }

    @Override
    public void remove() {
      throw new UnsupportedOperationException("Not supported!");
    }
  }
}
