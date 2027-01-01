package io.sirix.service.xml.shredder;

import it.unimi.dsi.fastutil.booleans.BooleanArrayList;
import org.jspecify.annotations.Nullable;

import javax.xml.XMLConstants;
import javax.xml.namespace.QName;
import javax.xml.stream.XMLEventReader;
import javax.xml.stream.XMLStreamConstants;
import javax.xml.stream.XMLStreamException;
import javax.xml.stream.events.Attribute;
import javax.xml.stream.events.StartElement;
import javax.xml.stream.events.XMLEvent;
import java.util.ArrayDeque;
import java.util.NoSuchElementException;

/**
 * Leaves out the texts of a document that consist only of white space (JAPI-318). A parser may
 * divide a text, so the parts of a text are held back until one of them holds something else, and
 * are then handed out unchanged.
 */
public final class WhitespaceOnlyTextFilter implements XMLEventReader {

  private static final QName SPACE = new QName(XMLConstants.XML_NS_URI, "space", XMLConstants.XML_NS_PREFIX);

  private final XMLEventReader source;

  /** Events that were read and not handed out yet. */
  private final ArrayDeque<XMLEvent> held = new ArrayDeque<>();

  /** Per open element: whether {@code xml:space="preserve"} is in force. */
  private final BooleanArrayList preserved = new BooleanArrayList();

  /** Whether the text the source stands in is kept. */
  private boolean textIsKept;

  /** A failure of the source while {@link #hasNext()} looked ahead. */
  private @Nullable XMLStreamException failure;

  WhitespaceOnlyTextFilter(final XMLEventReader source) {
    this.source = source;
  }

  /** Whether the text has no character but the white space of XML 1.0, production 3. */
  public static boolean isWhitespace(final String text) {
    for (int i = 0, length = text.length(); i < length; i++) {
      if (!isWhitespace(text.charAt(i))) {
        return false;
      }
    }
    return true;
  }

  /** Whether the character is white space of XML 1.0, production 3. */
  static boolean isWhitespace(final int character) {
    return character == ' ' || character == '\n' || character == '\t' || character == '\r';
  }

  /**
   * Whether the white space of an element is kept.
   *
   * @param space the value of its attribute {@code xml:space}, or {@code null}
   * @param inherited whether the white space of the element around it is kept
   */
  public static boolean isPreserved(final @Nullable String space, final boolean inherited) {
    return "preserve".equals(space) || (inherited && !"default".equals(space));
  }

  /** Makes sure that an event is held, unless the source has none that is handed out. */
  private void fill() throws XMLStreamException {
    if (failure != null) {
      throw failure;
    }
    if (!held.isEmpty()) {
      return;
    }
    while (source.hasNext()) {
      final XMLEvent event = source.nextEvent();
      final int type = event.getEventType();
      if (type == XMLStreamConstants.CHARACTERS || type == XMLStreamConstants.CDATA) {
        held.add(event);
        if (textIsKept || isPreserved() || !isWhitespace(event.asCharacters().getData())) {
          textIsKept = true;
          return;
        }
      } else {
        held.clear();
        held.add(event);
        textIsKept = false;
        if (type == XMLStreamConstants.START_ELEMENT) {
          preserved.add(isPreservedIn(event.asStartElement()));
        } else if (type == XMLStreamConstants.END_ELEMENT && !preserved.isEmpty()) {
          preserved.removeBoolean(preserved.size() - 1);
        }
        return;
      }
    }
    held.clear();
  }

  private boolean isPreserved() {
    return !preserved.isEmpty() && preserved.getBoolean(preserved.size() - 1);
  }

  private boolean isPreservedIn(final StartElement element) {
    final Attribute space = element.getAttributeByName(SPACE);
    return isPreserved(space == null
        ? null
        : space.getValue(), isPreserved());
  }

  @Override
  public boolean hasNext() {
    try {
      fill();
    } catch (final XMLStreamException failed) {
      failure = failed;
      return true; // nextEvent() reports it
    }
    return !held.isEmpty();
  }

  @Override
  public XMLEvent nextEvent() throws XMLStreamException {
    fill();
    if (held.isEmpty()) {
      throw new NoSuchElementException();
    }
    return held.remove();
  }

  @Override
  public @Nullable XMLEvent peek() throws XMLStreamException {
    fill();
    return held.peek();
  }

  @Override
  public Object next() {
    try {
      return nextEvent();
    } catch (final XMLStreamException failed) {
      final NoSuchElementException none = new NoSuchElementException(failed.getMessage());
      none.initCause(failed);
      throw none;
    }
  }

  @Override
  public String getElementText() throws XMLStreamException {
    final StringBuilder text = new StringBuilder();
    for (XMLEvent event = nextEvent(); !event.isEndElement(); event = nextEvent()) {
      if (event.isCharacters()) {
        text.append(event.asCharacters().getData());
      } else if (event.isStartElement()) {
        throw new XMLStreamException("The element has more than text", event.getLocation());
      }
    }
    return text.toString();
  }

  @Override
  public XMLEvent nextTag() throws XMLStreamException {
    XMLEvent event = nextEvent();
    while (!event.isStartElement() && !event.isEndElement()) {
      if (event.isCharacters() && !isWhitespace(event.asCharacters().getData())) {
        throw new XMLStreamException("Text where a tag was expected", event.getLocation());
      }
      event = nextEvent();
    }
    return event;
  }

  @Override
  public Object getProperty(final String name) {
    return source.getProperty(name);
  }

  @Override
  public void close() throws XMLStreamException {
    source.close();
  }
}
