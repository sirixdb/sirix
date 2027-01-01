package io.sirix.service.xml.content;

import com.sun.management.ThreadMXBean;
import io.sirix.service.xml.shredder.XmlDocumentReaders;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.xml.sax.InputSource;

import javax.xml.namespace.QName;
import javax.xml.stream.XMLEventReader;
import javax.xml.stream.XMLInputFactory;
import javax.xml.stream.XMLStreamConstants;
import javax.xml.stream.XMLStreamException;
import javax.xml.stream.XMLStreamReader;
import java.io.BufferedInputStream;
import java.io.BufferedReader;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.FilterInputStream;
import java.io.FilterReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.PrintStream;
import java.io.Reader;
import java.io.StringReader;
import java.lang.management.ManagementFactory;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** JAPI-320 for a program that reads a document itself, and what a document costs its source. */
@Verifies("JAPI-320")
final class XmlDocumentReadersTest {

  /** What a parser of the JDK asks a source for at once. */
  private static final int PARSER_BUFFER = 8_192;

  private static final XMLInputFactory PLAIN = XMLInputFactory.newDefaultFactory();

  // ---------------------------------------------------------------- every question has one answer

  /**
   * A definition changes what a document says, not how a reader answers: a document with one is
   * described like the document that writes the same content out.
   */
  @Test
  void aReaderAnswersLikeThatOfTheDocumentWrittenOut() throws XMLStreamException {
    for (int written = 0; written <= 20; written++) {
      final StringBuilder attributes = new StringBuilder();
      for (int i = 0; i < written; i++) {
        attributes.append(" w").append(i).append("=' ").append(i).append(" '");
      }
      final String declarations = "<!DOCTYPE q:p [<!ELEMENT q:p (b|c)*><!ELEMENT b ANY>"
          + "<!ENTITY % late '<!ATTLIST b q:z CDATA \"zz\" n NMTOKENS #IMPLIED w0 NMTOKEN #IMPLIED>'>%late;"
          + "<!ATTLIST b d CDATA ' x ' q:e CDATA 'y' xml:lang CDATA 'de' xmlns:q CDATA 'u'>"
          + "<!ATTLIST q:p xmlns:q CDATA #IMPLIED><!ENTITY t 'one<c/>two'>]>";
      final String declared = declarations + "<q:p xmlns:q='u'" + attributes + ">\n <b" + attributes
          + " n='  x   y '>&t;</b> z\n<c a='  1  2 '/><?i  data ?><!-- c --> <b xmlns='v' q:e='own'/>\tlast word </q:p>";
      final String supplied = " q:z='zz' d=' x ' q:e='y' xml:lang='de'";
      final String same =
          "<q:p xmlns:q='u'" + attributes + ">\n <b" + attributes.toString().replace("w0=' 0 '", "w0='0'") + " n='x y'"
              + supplied + ">one<c/>two</b> z\n<c a='  1  2 '/><?i  data ?><!-- c --> <b xmlns='v' q:e='own'"
              + " q:z='zz' d=' x ' xml:lang='de'/>\tlast word </q:p>";
      assertEquals(described(XmlDocumentReaders.open(same, false)),
          described(XmlDocumentReaders.open(declared, false)));
    }
  }

  private static List<String> described(final XMLStreamReader reader) throws XMLStreamException {
    final List<String> described = new ArrayList<>();
    final StringBuilder text = new StringBuilder();
    while (reader.hasNext()) {
      final int event = reader.next();
      assertEquals(event, reader.getEventType());
      if (event == XMLStreamConstants.CHARACTERS) {
        text.append(textOf(reader));
        continue;
      }
      if (event == XMLStreamConstants.DTD) {
        continue;
      }
      if (!text.isEmpty()) {
        described.add("text " + text);
        text.setLength(0);
      }
      described.add(event + " start " + reader.isStartElement() + " end " + reader.isEndElement() + " characters "
          + reader.isCharacters() + " blank " + reader.isWhiteSpace() + " name " + reader.hasName() + " text "
          + reader.hasText() + " " + content(reader, event));
    }
    return described;
  }

  private static String content(final XMLStreamReader reader, final int event) {
    return switch (event) {
      case XMLStreamConstants.START_ELEMENT -> reader.getName() + " " + namespaces(reader) + attributes(reader);
      case XMLStreamConstants.END_ELEMENT -> reader.getName() + " " + namespaces(reader);
      case XMLStreamConstants.PROCESSING_INSTRUCTION -> reader.getPITarget() + " " + reader.getPIData();
      case XMLStreamConstants.COMMENT -> reader.getText();
      default -> "";
    };
  }

  private static List<String> namespaces(final XMLStreamReader reader) {
    final List<String> namespaces = new ArrayList<>();
    final int count = reader.getNamespaceCount();
    assertTrue(count >= 0, "namespaces: " + count);
    for (int i = 0; i < count; i++) {
      namespaces.add(reader.getNamespacePrefix(i) + "=" + reader.getNamespaceURI(i));
    }
    return namespaces;
  }

  private static TreeSet<String> attributes(final XMLStreamReader reader) {
    final TreeSet<String> attributes = new TreeSet<>();
    for (int i = 0; i < reader.getAttributeCount(); i++) {
      final QName name = reader.getAttributeName(i);
      final String local = reader.getAttributeLocalName(i);
      final String value = reader.getAttributeValue(i);
      assertEquals(local, name.getLocalPart());
      assertEquals(value, reader.getAttributeValue(name.getNamespaceURI(), local));
      assertEquals(value, reader.getAttributeValue(null, local));
      assertTrue(attributes.add(reader.getAttributePrefix(i) + ":" + local + " {" + reader.getAttributeNamespace(i)
          + "} " + name + " " + name.getPrefix() + " '" + value + "'"));
    }
    assertNull(reader.getAttributeValue(null, "none"));
    assertNull(reader.getAttributeValue("none", "d"));
    return attributes;
  }

  /** The text of the event, which each of the ways to ask for it must give. */
  private static String textOf(final XMLStreamReader reader) throws XMLStreamException {
    final String text = reader.getText();
    assertTrue(reader.hasText() && reader.isCharacters());
    assertFalse(reader.hasName() || reader.isStartElement() || reader.isEndElement());
    assertEquals(text.isBlank(), reader.isWhiteSpace(), text);
    assertEquals(text.length(), reader.getTextLength());
    assertEquals(text, new String(reader.getTextCharacters(), reader.getTextStart(), reader.getTextLength()));
    final StringBuilder pieces = new StringBuilder();
    final char[] piece = new char[4];
    for (int start = 0; start < text.length(); start += 3) {
      final int copied = reader.getTextCharacters(start, piece, 1, 3);
      assertEquals(Math.min(3, text.length() - start), copied);
      pieces.append(piece, 1, copied);
    }
    assertEquals(text, pieces.toString());
    return text;
  }

  /** The declared types are those of the definition, for written and for supplied attributes. */
  @Test
  void theTypesOfAttributesAreTheDeclaredOnes() throws XMLStreamException {
    final XMLStreamReader reader = XmlDocumentReaders.open(
        "<!DOCTYPE p [<!ATTLIST p i ID #IMPLIED k (x|y) 'x' t NMTOKENS 'a' c CDATA 'd'>]><p i='1' u='2'><u i=' 1 '/></p>",
        false);
    while (reader.next() != XMLStreamConstants.START_ELEMENT) {
    }
    final TreeSet<String> types = new TreeSet<>();
    for (int i = 0; i < reader.getAttributeCount(); i++) {
      types.add(
          reader.getAttributeLocalName(i) + " " + reader.getAttributeType(i) + " " + reader.isAttributeSpecified(i));
    }
    assertEquals(
        new TreeSet<>(List.of("i ID true", "u CDATA true", "k (x|y) false", "t NMTOKENS false", "c CDATA false")),
        types);
    // What one element declares does not hold for the next.
    assertEquals(XMLStreamConstants.START_ELEMENT, reader.next());
    assertEquals("CDATA", reader.getAttributeType(0));
    assertEquals(" 1 ", reader.getAttributeValue(0));
  }

  @Test
  void aDefinitionBindsNoPrefixOfItsOwn() throws XMLStreamException {
    assertEquals(0, read("<!DOCTYPE p [<!ATTLIST p a CDATA 'd'>]><p/>").getNamespaceCount());
    assertEquals(1, read("<!DOCTYPE p [<!ATTLIST p xmlns CDATA 'u'>]><p xmlns='u'/>").getNamespaceCount());
  }

  @Test
  void theNextTagIsFoundBehindWhatIsNoContent() throws XMLStreamException {
    for (final String declarations : List.of("", "<!DOCTYPE p [<!ELEMENT p (b)*>]>",
        "<!DOCTYPE p [<!ELEMENT p ANY>]>")) {
      final XMLStreamReader reader =
          XmlDocumentReaders.open(declarations + "<p> <!-- --> <?a b?><b/> \n<b/>x<b/></p>", false);
      while (reader.next() != XMLStreamConstants.START_ELEMENT) {
      }
      assertEquals(XMLStreamConstants.START_ELEMENT, reader.nextTag());
      assertEquals("b", reader.getLocalName());
      assertEquals(XMLStreamConstants.END_ELEMENT, reader.nextTag());
      assertEquals(XMLStreamConstants.START_ELEMENT, reader.nextTag());
      assertEquals(XMLStreamConstants.END_ELEMENT, reader.nextTag());
      assertThrows(XMLStreamException.class, reader::nextTag, "text is no tag");
    }
  }

  @Test
  void theTextOfAnElementIsReadFromItsStartTag() throws XMLStreamException {
    for (final String declarations : List.of("", "<!DOCTYPE p [<!ELEMENT p (b)*>]>")) {
      final XMLStreamReader reader =
          XmlDocumentReaders.open(declarations + "<p><b> a<!-- -->b<?c d?>&lt;</b><b>a<c/></b></p>", false);
      while (reader.next() != XMLStreamConstants.START_ELEMENT) {
      }
      assertEquals(XMLStreamConstants.START_ELEMENT, reader.next());
      assertEquals(" ab<", reader.getElementText());
      assertEquals(XMLStreamConstants.END_ELEMENT, reader.getEventType());
      assertThrows(XMLStreamException.class, reader::getElementText, "at an end tag");
      assertEquals(XMLStreamConstants.START_ELEMENT, reader.next());
      assertThrows(XMLStreamException.class, reader::getElementText, "an element inside");
    }
  }

  // ---------------------------------------------------------------- what is refused, and how it is
  // named

  /** A binding whose declared type would change it (JAPI-320, not supported 4). */
  @Test
  void aNamespaceDeclarationThatItsTypeChangesIsRefused() throws XMLStreamException {
    final String declared = "<!DOCTYPE x:p [<!ATTLIST x:p xmlns:x NMTOKENS #IMPLIED xmlns NMTOKENS #IMPLIED>]>";
    assertRefused(declared + "<x:p xmlns:x=' u '/>", "'xmlns:x'", "'x:p'", "NMTOKENS", "\" u \"");
    assertRefused(declared + "<x:p xmlns:x='u '/>", "\"u \"");
    assertRefused(declared + "<x:p xmlns:x='u' xmlns='a  b'/>", "'xmlns'", "'x:p'", "NMTOKENS", "\"a  b\"");
    assertEquals("a b", read(declared + "<x:p xmlns:x='a b' xmlns=''/>").getNamespaceURI("x"));
    assertEquals(" u ",
        read("<!DOCTYPE p [<!ATTLIST p xmlns:x CDATA #IMPLIED>]><p xmlns:x=' u ' xmlns:y=' v '/>").getNamespaceURI(
            "x"));
  }

  /** Two attributes with one expanded name (JAPI-320, not supported 5). */
  @Test
  void aSuppliedAttributeThatTheElementHasAlreadyIsRefused() throws XMLStreamException {
    final String one = "<!DOCTYPE p [<!ATTLIST p x:a CDATA 'd'>]>";
    assertRefused(one + "<p xmlns:x='u' xmlns:y='u' y:a='w'/>", "'p'", "'x:a'", "another prefix");
    assertRefused("<!DOCTYPE p [<!ATTLIST p b CDATA 'd' x:a CDATA 'd' y:a CDATA 'e'>]><p xmlns:x='u' xmlns:y='u'/>",
        "'p'", "'y:a'", "another prefix");
    assertEquals(3, read(one + "<p xmlns:x='u' xmlns:y='v' y:a='w' a='w'/>").getAttributeCount());
    assertEquals(2, read(one + "<p xmlns:x='u' xmlns:y='u' y:b='w'/>").getAttributeCount());
    assertRefused(one.replace("DOCTYPE p", "DOCTYPE z:p").replace("ATTLIST p", "ATTLIST z:p") + "<z:p xmlns:z='u'/>",
        "'z:p'", "'x:a'", "not bound");
  }

  /** The identifier as the document writes it: a resolved one would show where the program runs. */
  @Test
  void anExternalEntityIsNamedAsItIsWritten() {
    final String refused = refusal("<!DOCTYPE p [<!ENTITY chapter SYSTEM 'texts/one.xml'>]><p>&chapter;</p>");
    assertTrue(refused.contains("'chapter'") && refused.contains("(\"texts/one.xml\")"), refused);
    assertFalse(refused.contains("file:"), refused);
    final String parameter = refusal("<!DOCTYPE p [<!ENTITY % more SYSTEM 'texts/more.dtd'>%more;]><p/>");
    assertTrue(parameter.contains("more'") && parameter.contains("(\"texts/more.dtd\")"), parameter);
    assertFalse(parameter.contains("file:"), parameter);
  }

  @Test
  void theCountsInARefusalAreThoseOfTheDocument() throws XMLStreamException {
    assertRefused("<!DOCTYPE p [<!ENTITY e '<bc" + " ".repeat(1_081) + "/>'>]><p>&e;</p>", "'e'",
        " 1081 characters of white space among only 5 others");
    // 16 + 1,000 + 98,984 characters: ten of them for the document, and one more for each 200 elements
    final String supplied = "<!DOCTYPE p [<!ATTLIST b " + "n".repeat(1_000) + " CDATA '" + "x".repeat(98_984) + "'>]>";
    read(supplied + "<p>" + "<c/>".repeat(188) + "<b/>".repeat(11) + "</p>");
    assertRefused(supplied + "<p>" + "<c/>".repeat(187) + "<b/>".repeat(11) + "</p>", "supplies");
  }

  /** JAPI-116: a refused document is told to the caller, not to the console. */
  @Test
  void aRefusedDocumentWritesNothingToTheConsole() {
    final PrintStream console = System.err;
    final ByteArrayOutputStream written = new ByteArrayOutputStream();
    System.setErr(new PrintStream(written, true, StandardCharsets.UTF_8));
    try {
      assertRefused("<!DOCTYPE p [<!ATTLIST p a CDATA>]><p/>");
    } finally {
      System.setErr(console);
    }
    assertEquals("", written.toString(StandardCharsets.UTF_8));
  }

  private static void assertRefused(final String document, final String... named) {
    final String refused = refusal(document);
    for (final String name : named) {
      assertTrue(refused.contains(name), name + " is not in: " + refused);
    }
  }

  private static String refusal(final String document) {
    return messageOf(assertThrows(XMLStreamException.class, () -> read(document), document));
  }

  private static String messageOf(final XMLStreamException refusal) {
    return Objects.requireNonNull(refusal.getMessage());
  }

  /** Reads a document to its end. Returns a reader at its root element. */
  private static XMLStreamReader read(final String document) throws XMLStreamException {
    final XMLStreamReader whole = XmlDocumentReaders.open(document, false);
    while (whole.hasNext()) {
      whole.next();
    }
    final XMLStreamReader reader = XmlDocumentReaders.open(document, false);
    while (reader.next() != XMLStreamConstants.START_ELEMENT) {
    }
    return reader;
  }

  // ---------------------------------------------------------------- the source of a document

  @Test
  void aSourceGivesCharactersOrBytesInTheEncodingItNames() throws XMLStreamException {
    final String document = "<!DOCTYPE p [<!ATTLIST p a CDATA '\u00E9'>]><p>\u00E9</p>";
    assertEquals("\u00E9\u00E9", contentOf(new InputSource(new StringReader(document))));
    assertEquals("\u00E9\u00E9",
        contentOf(new InputSource(new ByteArrayInputStream(document.getBytes(StandardCharsets.UTF_8)))));
    for (final Charset charset : List.of(StandardCharsets.ISO_8859_1, StandardCharsets.UTF_16BE,
        Charset.forName("IBM037"))) {
      final InputSource source = new InputSource(new ByteArrayInputStream(document.getBytes(charset)));
      source.setEncoding(charset.name());
      assertEquals("\u00E9\u00E9", contentOf(source), charset.name());
    }
    final InputSource nothing = new InputSource("file:///no/such.xml");
    assertTrue(
        messageOf(assertThrows(XMLStreamException.class, () -> XmlDocumentReaders.open(nothing, false))).contains(
            "neither"));
  }

  private static String contentOf(final InputSource source) throws XMLStreamException {
    final XMLStreamReader reader = XmlDocumentReaders.open(source, false);
    while (reader.next() != XMLStreamConstants.START_ELEMENT) {
    }
    return reader.getAttributeValue(null, "a") + reader.getElementText();
  }

  /** A caller may have read what stands before the document. */
  @Test
  void aDocumentStartsWhereItsSourceStands() throws IOException, XMLStreamException {
    for (final String type : List.of("", "<!DOCTYPE p [<!ATTLIST p a CDATA 'd'>]>", "\uFEFF")) {
      final String sent = "<ahead>" + type + "<p a='d'>x</p>";
      final byte[] bytes = sent.getBytes(StandardCharsets.UTF_8);
      for (final Reader reader : List.of(new StringReader(sent), new BufferedReader(new StringReader(sent)))) {
        assertEquals(7, reader.read(new char[7]));
        assertEquals("dx", contentOf(new InputSource(reader)));
      }
      for (final InputStream stream : List.of(new ByteArrayInputStream(bytes),
          new BufferedInputStream(new ByteArrayInputStream(bytes)))) {
        assertEquals(7, stream.read(new byte[7]));
        assertEquals("dx", contentOf(new InputSource(stream)));
      }
    }
  }

  // ---------------------------------------------------------------- what a document costs its source

  /** Counts what is taken, and what is asked for at once. */
  private static final class Use {

    private long taken;

    private int largest;

    private int counted(final int asked, final int count) {
      largest = Math.max(largest, asked);
      taken += Math.max(count, 0);
      return count;
    }
  }

  private static InputStream marking(final byte[] document, final Use use) {
    return new ByteArrayInputStream(document) {
      @Override
      public synchronized int read() {
        use.taken++;
        return super.read();
      }

      @Override
      public synchronized int read(final byte[] target, final int offset, final int length) {
        return use.counted(length, super.read(target, offset, length));
      }
    };
  }

  private static Reader marking(final String document, final Use use) {
    return new StringReader(document) {
      @Override
      public int read() throws IOException {
        use.taken++;
        return super.read();
      }

      @Override
      public int read(final char[] target, final int offset, final int length) throws IOException {
        return use.counted(length, super.read(target, offset, length));
      }
    };
  }

  private static InputStream plain(final byte[] document, final Use use) {
    return new FilterInputStream(marking(document, use)) {
      @Override
      public boolean markSupported() {
        return false;
      }
    };
  }

  private static Reader plain(final String document, final Use use) {
    return new FilterReader(marking(document, use)) {
      @Override
      public boolean markSupported() {
        return false;
      }
    };
  }

  /** A document without a definition is read once, behind one look at what precedes its root. */
  @Test
  void aDocumentWithoutADefinitionIsReadOnce() throws XMLStreamException {
    final String content = "<p>" + "x".repeat(50_000) + "</p>";
    for (final String before : List.of("", "\n\t ", "<!---->", "<!-- - > -->\n", "<?a ?b> > ?>",
        "<?xml version='1.0'?>\r\n<!--\u2D3E\u3E2D\u3F00-->")) {
      for (final String mark : List.of("", "\uFEFF")) {
        final String document = mark + before + content;
        final Use characters = new Use();
        drain(new InputSource(marking(document, characters)));
        assertReadOnce(document.length(), before.length(), characters.taken, "characters " + before);
        for (final Charset charset : List.of(StandardCharsets.UTF_8, StandardCharsets.UTF_16LE,
            StandardCharsets.UTF_16BE)) {
          if (mark.isEmpty() && charset != StandardCharsets.UTF_8) {
            continue;
          }
          final Use bytes = new Use();
          drain(new InputSource(marking(document.getBytes(charset), bytes)));
          assertReadOnce(document.getBytes(charset).length, before.getBytes(charset).length, bytes.taken,
              charset + " " + before);
        }
      }
    }
  }

  private static void assertReadOnce(final int length, final int before, final long taken, final String shown) {
    assertTrue(taken <= length + before + 16L,
        shown + ": " + taken + " taken of " + length + ", " + before + " before the root element");
  }

  /**
   * What ends before it has a root element has no definition: it is refused as the parser of the JDK
   * refuses it, with the place, and without a second look for declarations.
   */
  @Test
  void aDocumentThatEndsEarlyIsRefusedAfterOneLook() {
    final String filling = " ".repeat(5_000);
    for (final String document : List.of("", filling, "<!--" + filling, "<?a " + filling, "\uFEFF" + filling)) {
      final Use characters = new Use();
      final XMLStreamException expected = assertThrows(XMLStreamException.class,
          () -> drain(PLAIN.createXMLStreamReader(new StringReader(document.replace("\uFEFF", "")))), document);
      assertSameRefusal(expected, () -> drain(new InputSource(marking(document, characters))));
      assertTrue(characters.taken <= 2L * document.length() + 16, "characters taken: " + characters.taken);
      final byte[] encoded = document.getBytes(StandardCharsets.UTF_8);
      final Use bytes = new Use();
      assertSameRefusal(expected, () -> drain(new InputSource(marking(encoded, bytes))));
      assertTrue(bytes.taken <= 2L * encoded.length + 16, "bytes taken: " + bytes.taken);
    }
    // half a character at the end
    final byte[] half = ("\uFEFF" + filling + "<").getBytes(StandardCharsets.UTF_16BE);
    final byte[] damaged = Arrays.copyOf(half, half.length - 1);
    final Use bytes = new Use();
    final XMLStreamException expected = assertThrows(XMLStreamException.class,
        () -> drain(PLAIN.createXMLStreamReader(new ByteArrayInputStream(damaged))));
    assertSameRefusal(expected, () -> drain(new InputSource(marking(damaged, bytes))));
    assertTrue(bytes.taken <= 2L * damaged.length + 16, "bytes taken: " + bytes.taken);
  }

  private static void assertSameRefusal(final XMLStreamException expected, final Executable load) {
    final XMLStreamException actual = assertThrows(XMLStreamException.class, load);
    assertEquals(expected.getMessage(), actual.getMessage());
    assertEquals(expected.getLocation().getCharacterOffset(), actual.getLocation().getCharacterOffset());
  }

  /** Where the bytes leave it open whether there are declarations, the look ends at the root. */
  @Test
  void anUndecidedDocumentIsNotReadTwice() throws XMLStreamException {
    final byte[] document =
        ("<?xml version='1.0'?><p>" + "x".repeat(100_000) + "</p>").getBytes(StandardCharsets.UTF_16LE);
    final Use bytes = new Use();
    drain(new InputSource(marking(document, bytes)));
    assertTrue(bytes.taken <= document.length + 3L * PARSER_BUFFER, "bytes taken: " + bytes.taken);
  }

  /**
   * Nothing of the content is kept, and no memory is reserved for the longest prolog there could be:
   * a source is asked for what a parser takes, or for as much again as the definition was, whatever
   * kind of source it is.
   */
  @ParameterizedTest
  @ValueSource(strings = {"", "<!DOCTYPE p [<!ATTLIST p a CDATA 'd'>]>"})
  void aSourceIsAskedForLittleAtOnce(final String type) throws XMLStreamException {
    final String document = type + "<p>" + "x".repeat(500_000) + "</p>";
    final byte[] bytes = document.getBytes(StandardCharsets.UTF_8);
    final Use use = new Use();
    drain(new InputSource(plain(document, use)));
    drain(new InputSource(new BufferedReader(plain(document, use))));
    drain(new InputSource(plain(bytes, use)));
    drain(new InputSource(new BufferedInputStream(plain(bytes, use))));
    assertTrue(use.largest <= 2 * PARSER_BUFFER, "asked for at once: " + use.largest);
  }

  /** The characters before the root element are kept however many they are. */
  @Test
  void aLongPrologIsReadAgain() throws XMLStreamException {
    final String document = "<!--" + "c".repeat(100_000) + "--><!DOCTYPE p [<!ATTLIST p a CDATA 'd'><!--"
        + "c".repeat(100_000) + "-->]><p>x</p>";
    assertEquals("dx", contentOf(new InputSource(plain(document, new Use()))));
    assertEquals("dx", contentOf(new InputSource(plain(document.getBytes(StandardCharsets.UTF_8), new Use()))));
  }

  private static void drain(final InputSource source) throws XMLStreamException {
    drain(XmlDocumentReaders.open(source, false));
  }

  private static void drain(final XMLStreamReader reader) throws XMLStreamException {
    while (reader.hasNext()) {
      reader.next();
    }
  }

  /**
   * JAPI-320, <em>Work</em>. A standalone document may name an external subset, which the load does
   * not read. The parser must not get ready to read it either: that took 17 to 22 KB for a document.
   */
  @Test
  @Verifies("JAPI-320")
  void anExternalSubsetThatIsNotReadIsNotPreparedFor() throws XMLStreamException {
    final String head = "<?xml version='1.0' standalone='yes'?><!DOCTYPE r ";
    final String tail = "[<!ENTITY e 'v'>]><r>&e;</r>";
    final long without = leastAllocated(head + tail);
    final long named = leastAllocated(head + "SYSTEM 'x.dtd' " + tail);
    assertTrue(named - without < 4_096, named + " bytes instead of " + without);
  }

  private static long leastAllocated(final String document) throws XMLStreamException {
    final ThreadMXBean counter = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    long least = Long.MAX_VALUE;
    for (int i = 0; i < 100; i++) {
      final long before = counter.getCurrentThreadAllocatedBytes();
      final XMLEventReader reader = XmlShredder.createStringReader(document);
      while (reader.hasNext()) {
        reader.nextEvent();
      }
      reader.close();
      least = Math.min(least, counter.getCurrentThreadAllocatedBytes() - before);
    }
    return least;
  }
}
