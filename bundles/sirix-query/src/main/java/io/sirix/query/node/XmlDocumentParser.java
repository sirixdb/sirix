package io.sirix.query.node;

import io.brackit.query.atomic.QNm;
import io.brackit.query.atomic.Str;
import io.brackit.query.atomic.Una;
import io.brackit.query.jdm.DocumentException;
import io.brackit.query.node.parser.DocumentParser;
import io.brackit.query.node.parser.NodeSubtreeHandler;
import io.brackit.query.node.parser.NodeSubtreeParser;
import io.sirix.service.xml.shredder.WhitespaceOnlyTextFilter;
import it.unimi.dsi.fastutil.booleans.BooleanArrayList;
import org.xml.sax.Attributes;
import org.xml.sax.InputSource;
import org.xml.sax.SAXException;
import org.xml.sax.SAXParseException;
import org.xml.sax.XMLReader;
import org.xml.sax.ext.DefaultHandler2;

import javax.xml.XMLConstants;
import javax.xml.parsers.ParserConfigurationException;
import javax.xml.parsers.SAXParserFactory;
import java.io.IOException;
import java.io.InputStream;
import java.io.StringReader;

import static java.util.Objects.requireNonNull;

/**
 * Parses a whole XML document for a store and reports its content as JAPI-313 defines it: every
 * text with each of its characters, and the comments and processing instructions around the root
 * element too. What the internal subset of a document type declares is applied, as an XML processor
 * that does not validate must: entities are replaced and default attributes are added. White space
 * in an element the document type gives element content is not reported.
 */
public final class XmlDocumentParser implements NodeSubtreeParser {

  private final InputSource source;

  private final boolean dropWhitespaceOnlyText;

  /**
   * A parser of the document {@code xml} that keeps every text.
   *
   * @param xml the document
   */
  public XmlDocumentParser(final String xml) {
    this(xml, false);
  }

  /**
   * A parser of the document {@code xml}.
   *
   * @param xml the document
   * @param dropWhitespaceOnlyText whether texts of white space only are left out (JAPI-313)
   */
  public XmlDocumentParser(final String xml, final boolean dropWhitespaceOnlyText) {
    this(new InputSource(new StringReader(withoutByteOrderMark(requireNonNull(xml)))), dropWhitespaceOnlyText);
  }

  private static String withoutByteOrderMark(final String xml) {
    return xml.startsWith("\uFEFF")
        ? xml.substring(1)
        : xml;
  }

  /**
   * A parser of the document in {@code input}. The caller closes the stream.
   *
   * @param input the bytes of the document
   * @param dropWhitespaceOnlyText whether texts of white space only are left out (JAPI-313)
   */
  public XmlDocumentParser(final InputStream input, final boolean dropWhitespaceOnlyText) {
    this(new InputSource(requireNonNull(input)), dropWhitespaceOnlyText);
  }

  private XmlDocumentParser(final InputSource source, final boolean dropWhitespaceOnlyText) {
    this.source = source;
    this.dropWhitespaceOnlyText = dropWhitespaceOnlyText;
  }

  /**
   * Makes a parser a store was given keep the white space of its document. The parser of the query
   * library trims every text unless it is told otherwise.
   *
   * @param parser the parser
   * @return {@code parser}
   */
  static NodeSubtreeParser keepingWhitespace(final NodeSubtreeParser parser) {
    if (parser instanceof final DocumentParser documentParser) {
      documentParser.setRetainWhitespace(true);
    }
    return parser;
  }

  @Override
  public void parse(final NodeSubtreeHandler handler) {
    final ContentReader reader = new ContentReader(requireNonNull(handler), dropWhitespaceOnlyText);
    try {
      final XMLReader parser = SAXParserFactory.newDefaultNSInstance().newSAXParser().getXMLReader();
      parser.setContentHandler(reader);
      parser.setErrorHandler(reader);
      parser.setProperty("http://xml.org/sax/properties/lexical-handler", reader);
      parser.parse(source);
    } catch (final SAXException | IOException | ParserConfigurationException failure) {
      handler.fail();
      throw new DocumentException(failure, "Error parsing document.");
    }
  }

  /** Turns the events of the parser into those of the store, one text event for each run of text. */
  private static final class ContentReader extends DefaultHandler2 {

    private final NodeSubtreeHandler handler;

    private final StringBuilder run = new StringBuilder();

    /** For each open element whether its white space is kept, or {@code null} if all of it is. */
    private final BooleanArrayList preserved;

    private boolean inDocumentType;

    private ContentReader(final NodeSubtreeHandler handler, final boolean dropWhitespaceOnlyText) {
      this.handler = handler;
      preserved = dropWhitespaceOnlyText
          ? new BooleanArrayList()
          : null;
    }

    private void endRun() {
      if (run.isEmpty()) {
        return;
      }
      final String text = run.toString();
      run.setLength(0);
      if (preserved == null || preserved.topBoolean() || !WhitespaceOnlyTextFilter.isWhitespace(text)) {
        handler.text(new Una(text));
      }
    }

    @Override
    public void startDocument() {
      handler.begin();
      handler.beginFragment();
      handler.startDocument();
    }

    @Override
    public void endDocument() {
      handler.endDocument();
      handler.endFragment();
      handler.end();
    }

    @Override
    public void startPrefixMapping(final String prefix, final String uri) {
      handler.startMapping(prefix, uri);
    }

    @Override
    public void endPrefixMapping(final String prefix) {
      handler.endMapping(prefix);
    }

    @Override
    public void startElement(final String uri, final String localName, final String name, final Attributes attributes) {
      endRun();
      handler.startElement(name(uri, localName, name));
      for (int i = 0, length = attributes.getLength(); i < length; i++) {
        handler.attribute(name(attributes.getURI(i), attributes.getLocalName(i), attributes.getQName(i)),
            new Una(attributes.getValue(i)));
      }
      if (preserved != null) {
        final String space = attributes.getValue(XMLConstants.XML_NS_URI, "space");
        preserved.push(WhitespaceOnlyTextFilter.isPreserved(space, !preserved.isEmpty() && preserved.topBoolean()));
      }
    }

    @Override
    public void endElement(final String uri, final String localName, final String name) {
      endRun();
      if (preserved != null) {
        preserved.popBoolean();
      }
      handler.endElement(name(uri, localName, name));
    }

    private static QNm name(final String uri, final String localName, final String name) {
      final int colon = name.indexOf(':');
      return new QNm(uri, colon == -1
          ? null
          : name.substring(0, colon), localName);
    }

    @Override
    public void characters(final char[] characters, final int start, final int length) {
      run.append(characters, start, length);
    }

    @Override
    public void comment(final char[] characters, final int start, final int length) {
      if (!inDocumentType) {
        endRun();
        handler.comment(new Str(new String(characters, start, length)));
      }
    }

    @Override
    public void processingInstruction(final String target, final String data) {
      if (!inDocumentType) {
        endRun();
        handler.processingInstruction(new QNm(target), new Una(data));
      }
    }

    @Override
    public void startDTD(final String name, final String publicId, final String systemId) {
      inDocumentType = true;
    }

    @Override
    public void endDTD() {
      inDocumentType = false;
    }

    @Override
    public void skippedEntity(final String name) throws SAXException {
      if (name.startsWith("%") || "[dtd]".equals(name)) {
        // Declarations, not text.
        return;
      }
      throw new SAXException(
          "The parser did not replace the reference to the entity '" + name + "', so its text cannot be stored.");
    }

    @Override
    public void fatalError(final SAXParseException failure) throws SAXException {
      throw failure;
    }
  }
}
