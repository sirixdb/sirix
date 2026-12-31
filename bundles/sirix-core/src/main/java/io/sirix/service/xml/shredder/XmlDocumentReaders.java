package io.sirix.service.xml.shredder;

import org.jspecify.annotations.Nullable;
import org.xml.sax.InputSource;

import javax.xml.XMLConstants;
import javax.xml.stream.XMLEventReader;
import javax.xml.stream.XMLInputFactory;
import javax.xml.stream.XMLResolver;
import javax.xml.stream.XMLStreamException;
import javax.xml.stream.XMLStreamReader;
import java.io.BufferedInputStream;
import java.io.ByteArrayInputStream;
import java.io.FilterInputStream;
import java.io.FilterReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.Reader;
import java.io.StringReader;
import java.util.Map;

import static java.util.Objects.requireNonNull;

/**
 * Opens an XML document for a load. Every way in reads its documents through this class, so the
 * same text has the same content everywhere (JAPI-320): the internal subset of a document type
 * definition is applied, nothing outside the document is read, what is not supported is refused by
 * name, and the expansion of entities and declared attributes is bounded.
 */
public final class XmlDocumentReaders {

  private static final char BYTE_ORDER_MARK = '\uFEFF';

  /** Enough for the characters before the root element; the buffers grow as they are needed. */
  private static final int WHOLE_PROLOG = Integer.MAX_VALUE - 8;

  /** What decides most documents. A larger read of the parser goes past a buffer of this size. */
  private static final int BUFFER_SIZE = 512;

  private XmlDocumentReaders() {}

  /**
   * Opens a document whose characters are given. An encoding it declares does not change them, and a
   * byte order mark at its start is skipped.
   *
   * @param document the document
   * @return a reader at the start of the document
   * @throws XMLStreamException if the document is not well-formed before its root element, or has a
   *         document type definition that is refused
   */
  public static XMLStreamReader open(final String document) throws XMLStreamException {
    return open(new StringReader(requireNonNull(document)));
  }

  /**
   * Opens a document whose bytes are given. They are decoded as the document declares.
   *
   * @param document the bytes; the caller closes them
   * @return a reader at the start of the document
   * @throws XMLStreamException if the document is not well-formed before its root element, or has a
   *         document type definition that is refused
   */
  public static XMLStreamReader open(final InputStream document) throws XMLStreamException {
    return open(requireNonNull(document), null);
  }

  /**
   * Opens a document that another parser was to read.
   *
   * @param document the characters or the bytes of the document; the caller closes them
   * @return a reader at the start of the document
   * @throws XMLStreamException if the source has neither characters nor bytes, the document is not
   *         well-formed before its root element, or it has a document type definition that is refused
   */
  public static XMLStreamReader open(final InputSource document) throws XMLStreamException {
    if (document.getCharacterStream() != null) {
      return open(document.getCharacterStream());
    }
    if (document.getByteStream() != null) {
      return open(document.getByteStream(), document.getEncoding());
    }
    throw new XMLStreamException("The source of the document has neither characters nor bytes.");
  }

  private static XMLStreamReader open(final Reader document) throws XMLStreamException {
    // The mark of another reader may allocate its whole limit at once.
    final Reader characters = document instanceof StringReader
        ? document
        : new PrologReader(document);
    try {
      characters.mark(WHOLE_PROLOG);
      final boolean marked = characters.read() == BYTE_ORDER_MARK;
      characters.reset();
      if (marked) {
        characters.read();
        characters.mark(WHOLE_PROLOG);
      }
      final boolean declared = new PrologScan(null, characters).mayHaveDeclarations();
      characters.reset();
      final DocumentTypeDeclarations declarations = declared
          ? DocumentTypeDeclarations.read(new InputSource(new OpenReader(characters)))
          : null;
      if (declared) {
        characters.reset();
      }
      characters.mark(0);
      return declarations == null
          ? plainFactory().createXMLStreamReader(characters)
          : new DeclaredContentReader(factory(declarations).createXMLStreamReader(characters), declarations);
    } catch (final IOException failure) {
      throw new XMLStreamException(failure.getMessage(), failure);
    }
  }

  private static XMLStreamReader open(final InputStream document, final @Nullable String encoding)
      throws XMLStreamException {
    final InputStream bytes = document instanceof ByteArrayInputStream
        ? document
        : new BufferedInputStream(document, BUFFER_SIZE);
    try {
      bytes.mark(WHOLE_PROLOG);
      final boolean declared = encoding != null || new PrologScan(bytes, null).mayHaveDeclarations();
      bytes.reset();
      DocumentTypeDeclarations declarations = null;
      if (declared) {
        final InputSource source = new InputSource(new OpenStream(bytes));
        source.setEncoding(encoding);
        declarations = DocumentTypeDeclarations.read(source);
        bytes.reset();
      }
      bytes.mark(0);
      return declarations == null
          ? plainFactory().createXMLStreamReader(bytes, encoding)
          : new DeclaredContentReader(factory(declarations).createXMLStreamReader(bytes, encoding), declarations);
    } catch (final IOException failure) {
      throw new XMLStreamException(failure.getMessage(), failure);
    }
  }

  /**
   * The events of a document.
   *
   * @param document a reader at the start of the document
   * @return its events
   * @throws XMLStreamException if the first event cannot be read
   */
  static XMLEventReader events(final XMLStreamReader document) throws XMLStreamException {
    return XMLInputFactory.newDefaultFactory().createXMLEventReader(document);
  }

  private static XMLInputFactory plainFactory() {
    final XMLInputFactory factory = XMLInputFactory.newDefaultFactory();
    factory.setProperty(XMLInputFactory.SUPPORT_DTD, false);
    factory.setProperty(XMLInputFactory.IS_SUPPORTING_EXTERNAL_ENTITIES, false);
    factory.setProperty(XMLInputFactory.IS_REPLACING_ENTITY_REFERENCES, true);
    return factory;
  }

  private static XMLInputFactory factory(final DocumentTypeDeclarations declarations) {
    final XMLInputFactory factory = XMLInputFactory.newDefaultFactory();
    factory.setProperty(XMLInputFactory.SUPPORT_DTD, true);
    factory.setProperty(XMLInputFactory.IS_REPLACING_ENTITY_REFERENCES, true);
    // Without support for external entities the parser leaves a reference to one out in silence. With
    // it the parser asks for the entity, and the answer is a refusal.
    factory.setProperty(XMLInputFactory.IS_SUPPORTING_EXTERNAL_ENTITIES, true);
    final XMLResolver refusal = (publicId, systemId, baseUri, namespace) -> {
      throw new XMLStreamException(declarations.refusal(systemId));
    };
    factory.setXMLResolver(refusal);
    factory.setProperty(XMLConstants.ACCESS_EXTERNAL_DTD, "");
    factory.setProperty("http://java.sun.com/xml/stream/properties/ignore-external-dtd", true);
    // White space in a CDATA section is content also where a declaration makes other white space none.
    factory.setProperty("http://java.sun.com/xml/stream/properties/report-cdata-event", true);
    for (final Map.Entry<String, Object> bound : DocumentTypeDeclarations.PARSER_BOUNDS.entrySet()) {
      factory.setProperty(bound.getKey(), bound.getValue());
    }
    return factory;
  }

  /** The bytes of a document that is read twice: the first parser closes what it is given. */
  private static final class OpenStream extends FilterInputStream {

    private OpenStream(final InputStream bytes) {
      super(bytes);
    }

    @Override
    public void close() {
      // The second parser reads on.
    }
  }

  /** The characters of a document that is read twice. */
  private static final class OpenReader extends FilterReader {

    private OpenReader(final Reader characters) {
      super(characters);
    }

    @Override
    public void close() {
      // The second parser reads on.
    }
  }

  /**
   * Looks for a document type declaration before the root element. Bytes are taken for characters of
   * ASCII, or for UTF-16 behind its byte order mark. What cannot be a document in these encodings
   * leaves the question to the parser: EBCDIC, for one, has another byte for {@code <}, and the
   * encoding can change behind the XML declaration.
   */
  private static final class PrologScan {

    private static final int END = -1;

    private final @Nullable InputStream bytes;

    private final @Nullable Reader characters;

    private boolean wide;

    private boolean littleEndian;

    private PrologScan(final @Nullable InputStream bytes, final @Nullable Reader characters) {
      this.bytes = bytes;
      this.characters = characters;
    }

    private boolean mayHaveDeclarations() throws IOException {
      int character = first();
      while (true) {
        while (WhitespaceOnlyTextFilter.isWhitespace(character)) {
          character = read();
        }
        if (character != '<') {
          return (bytes != null && character != END) || isUndecided(character);
        }
        character = read();
        if (character == '!') {
          final int firstHyphen = read();
          final int secondHyphen = read();
          if (firstHyphen != '-' || secondHyphen != '-') {
            return true;
          }
          character = skipTo('-', 2);
        } else if (character == '?') {
          character = skipTo('?', 1);
        } else {
          return isUndecided(character);
        }
        if (character != '>') {
          return isUndecided(character);
        }
        character = read();
      }
    }

    private int first() throws IOException {
      final int first = read();
      if (bytes == null) {
        return first;
      }
      if (first == 0xEF) {
        return read() == 0xBB && read() == 0xBF
            ? read()
            : 0;
      }
      if (first == 0xFE || first == 0xFF) {
        littleEndian = first == 0xFF;
        wide = read() == (littleEndian
            ? 0xFE
            : 0xFF);
        return wide
            ? read()
            : 0;
      }
      return first;
    }

    /**
     * Reads behind the end of a comment or a processing instruction.
     *
     * @return the {@code >} that ends it, or the character that leaves the question open
     */
    private int skipTo(final char mark, final int count) throws IOException {
      int marks = 0;
      for (int character = read();; character = read()) {
        if ((character == '>' && marks >= count) || character == END || isUndecided(character)) {
          return character;
        }
        marks = character == mark
            ? marks + 1
            : 0;
      }
    }

    /** A control character: the bytes are no ASCII, or the document is not well-formed. */
    private static boolean isUndecided(final int character) {
      return character >= 0 && character < ' ' && !WhitespaceOnlyTextFilter.isWhitespace(character);
    }

    private int read() throws IOException {
      if (bytes == null) {
        return requireNonNull(characters).read();
      }
      final int first = bytes.read();
      if (!wide || first == END) {
        return first;
      }
      final int second = bytes.read();
      if (second == END) {
        return END;
      }
      return littleEndian
          ? (second << 8) | first
          : (first << 8) | second;
    }
  }
}
