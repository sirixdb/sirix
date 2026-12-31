package io.sirix.query.node;

import io.brackit.query.atomic.QNm;
import io.brackit.query.atomic.Str;
import io.brackit.query.atomic.Una;
import io.brackit.query.jdm.DocumentException;
import io.brackit.query.node.parser.DocumentParser;
import io.brackit.query.node.parser.NodeSubtreeHandler;
import io.brackit.query.node.parser.NodeSubtreeParser;
import io.sirix.service.xml.shredder.WhitespaceOnlyTextFilter;
import io.sirix.service.xml.shredder.XmlDocumentReaders;
import io.sirix.service.xml.shredder.XmlLoadOptions;
import it.unimi.dsi.fastutil.booleans.BooleanArrayList;
import org.jspecify.annotations.Nullable;
import org.xml.sax.InputSource;

import javax.xml.XMLConstants;
import javax.xml.stream.XMLStreamConstants;
import javax.xml.stream.XMLStreamException;
import javax.xml.stream.XMLStreamReader;
import java.io.InputStream;
import java.io.StringReader;

import static java.util.Objects.requireNonNull;
import static java.util.Objects.requireNonNullElse;

/**
 * Parses a whole XML document for a store and reports its content as JAPI-318 defines it: every
 * text with each of its characters, and the comments and processing instructions around the root
 * element too. {@link XmlDocumentReaders} opens the document, as for every other way in, so a
 * document type definition has the same meaning here (JAPI-320).
 */
public final class XmlDocumentParser implements NodeSubtreeParser {

  private final InputSource source;

  private final XmlLoadOptions options;

  /**
   * A parser of the document {@code xml} that keeps every text.
   *
   * @param xml the document
   */
  public XmlDocumentParser(final String xml) {
    this(xml, XmlLoadOptions.DEFAULT);
  }

  /**
   * A parser of the document {@code xml}.
   *
   * @param xml the document
   * @param options what the caller chooses for the load
   */
  public XmlDocumentParser(final String xml, final XmlLoadOptions options) {
    this(new InputSource(new StringReader(requireNonNull(xml))), options);
  }

  /**
   * A parser of the document in {@code input}. The caller closes the stream.
   *
   * @param input the bytes of the document
   * @param options what the caller chooses for the load
   */
  public XmlDocumentParser(final InputStream input, final XmlLoadOptions options) {
    this(new InputSource(requireNonNull(input)), options);
  }

  private XmlDocumentParser(final InputSource source, final XmlLoadOptions options) {
    this.source = source;
    this.options = requireNonNull(options);
  }

  /**
   * Gives a parser of the query library way to this one. That parser opens what a document names,
   * expands entities without the bounds of JAPI-320, and trims every text.
   *
   * @param parser a parser that a store or a query was given
   * @return a parser of the same document, or {@code parser} if it is no document parser of the query
   *         library
   */
  static NodeSubtreeParser of(final NodeSubtreeParser parser) {
    return of(parser, XmlLoadOptions.DEFAULT);
  }

  /**
   * As {@link #of(NodeSubtreeParser)}, with what the caller of a store chose. A parser that is no
   * parser of the query library has options of its own.
   */
  static NodeSubtreeParser of(final NodeSubtreeParser parser, final XmlLoadOptions options) {
    return parser instanceof final DocumentParser documentParser
        ? new XmlDocumentParser(documentParser.getSource(), options)
        : parser;
  }

  @Override
  public void parse(final NodeSubtreeHandler handler) {
    requireNonNull(handler);
    try {
      final XMLStreamReader document = XmlDocumentReaders.open(source, options.ignoreExternalDefinitions());
      try {
        new Content(document, handler, options.dropWhitespaceOnlyText()).report();
      } finally {
        document.close();
      }
    } catch (final XMLStreamException failure) {
      handler.fail();
      throw new DocumentException(failure, "Error parsing document: %s", failure.getMessage());
    }
  }

  /** Turns the events of the parser into those of the store, one text event for each run of text. */
  private static final class Content {

    private final XMLStreamReader document;

    private final NodeSubtreeHandler handler;

    /** For each open element whether its white space is kept, or {@code null} if all of it is. */
    private final @Nullable BooleanArrayList preserved;

    /** The first part of the run of text the parser is in. */
    private String text = "";

    /** The whole run where the parser divides it. */
    private final StringBuilder run = new StringBuilder();

    private Content(final XMLStreamReader document, final NodeSubtreeHandler handler,
        final boolean dropWhitespaceOnlyText) {
      this.document = document;
      this.handler = handler;
      preserved = dropWhitespaceOnlyText
          ? new BooleanArrayList()
          : null;
    }

    private void report() throws XMLStreamException {
      handler.begin();
      handler.beginFragment();
      handler.startDocument();
      while (document.hasNext()) {
        switch (document.next()) {
          case XMLStreamConstants.START_ELEMENT -> {
            endRun();
            startElement();
          }
          case XMLStreamConstants.END_ELEMENT -> {
            endRun();
            endElement();
          }
          case XMLStreamConstants.CHARACTERS, XMLStreamConstants.CDATA -> addText();
          case XMLStreamConstants.COMMENT -> {
            endRun();
            handler.comment(new Str(document.getText()));
          }
          case XMLStreamConstants.PROCESSING_INSTRUCTION -> {
            endRun();
            handler.processingInstruction(new QNm(document.getPITarget()),
                new Una(requireNonNullElse(document.getPIData(), "")));
          }
          case XMLStreamConstants.ENTITY_REFERENCE -> throw new XMLStreamException(
              "The parser did not replace the reference to the entity '" + document.getLocalName() + "'.");
          default -> {
            // The document type declaration and the end of the document.
          }
        }
      }
      handler.endDocument();
      handler.endFragment();
      handler.end();
    }

    private void addText() {
      final String part = document.getText();
      if (text.isEmpty()) {
        text = part;
      } else {
        if (run.isEmpty()) {
          run.append(text);
        }
        run.append(part);
      }
    }

    private void endRun() {
      if (text.isEmpty()) {
        return;
      }
      if (!run.isEmpty()) {
        text = run.toString();
        run.setLength(0);
      }
      if (preserved == null || preserved.topBoolean() || !WhitespaceOnlyTextFilter.isWhitespace(text)) {
        handler.text(new Una(text));
      }
      text = "";
    }

    private void startElement() {
      for (int i = 0, count = document.getNamespaceCount(); i < count; i++) {
        handler.startMapping(requireNonNullElse(document.getNamespacePrefix(i), ""),
            requireNonNullElse(document.getNamespaceURI(i), ""));
      }
      handler.startElement(elementName());
      for (int i = 0, count = document.getAttributeCount(); i < count; i++) {
        handler.attribute(
            name(document.getAttributeNamespace(i), document.getAttributePrefix(i), document.getAttributeLocalName(i)),
            new Una(document.getAttributeValue(i)));
      }
      if (preserved != null) {
        final String space = document.getAttributeValue(XMLConstants.XML_NS_URI, "space");
        preserved.push(WhitespaceOnlyTextFilter.isPreserved(space, !preserved.isEmpty() && preserved.topBoolean()));
      }
    }

    private void endElement() {
      if (preserved != null) {
        preserved.popBoolean();
      }
      handler.endElement(elementName());
      for (int i = document.getNamespaceCount() - 1; i >= 0; i--) {
        handler.endMapping(requireNonNullElse(document.getNamespacePrefix(i), ""));
      }
    }

    private QNm elementName() {
      return name(document.getNamespaceURI(), document.getPrefix(), document.getLocalName());
    }

    private static QNm name(final @Nullable String uri, final @Nullable String prefix, final String localName) {
      return new QNm(requireNonNullElse(uri, ""), prefix == null || prefix.isEmpty()
          ? null
          : prefix, localName);
    }
  }
}
