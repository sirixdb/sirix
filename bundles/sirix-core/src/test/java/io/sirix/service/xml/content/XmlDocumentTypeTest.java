package io.sirix.service.xml.content;

import com.sun.net.httpserver.HttpServer;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.diff.service.FMSEImport;
import io.sirix.service.xml.content.XmlContent.Refused;
import io.sirix.service.xml.shredder.XmlLoadOptions;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import javax.xml.stream.XMLEventReader;
import javax.xml.stream.XMLStreamConstants;
import javax.xml.stream.XMLStreamException;
import javax.xml.stream.events.Attribute;
import javax.xml.stream.events.StartElement;
import javax.xml.stream.events.XMLEvent;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** JAPI-320: what a document type definition decides, for every way into the library. */
@Verifies("JAPI-320")
final class XmlDocumentTypeTest {

  private static final String RESOURCE = "shredded";

  private static final String STANDALONE = "<?xml version='1.0' standalone='yes'?>";

  private static final XmlLoadOptions WITHOUT_WHITE_SPACE = XmlLoadOptions.DEFAULT.withDropWhitespaceOnlyText(true);

  private static final XmlLoadOptions WITHOUT_DEFINITIONS = XmlLoadOptions.DEFAULT.withIgnoreExternalDefinitions(true);

  @TempDir
  Path directory;

  private int databases;

  /** The ways a document comes into the library. */
  enum Way {
    STRING, STREAM, FILE, IMPORT, PROGRAM
  }

  private List<String> stored(final Way way, final String document) throws IOException, XMLStreamException {
    return stored(way, document, XmlLoadOptions.DEFAULT);
  }

  /** The program has no options. */
  private List<String> stored(final Way way, final String document, final XmlLoadOptions options)
      throws IOException, XMLStreamException {
    final Path target = directory.resolve("database" + databases++);
    if (way == Way.PROGRAM) {
      XmlShredder.main(file(document).toString(), target.toString());
    } else if (way == Way.IMPORT) {
      importInto(target, file(document), options);
    } else {
      load(way, document, target, options);
    }
    return stored(target);
  }

  private static List<String> stored(final Path target) {
    try (final var database = Databases.openXmlDatabase(target);
        final XmlResourceSession session = database.beginResourceSession(RESOURCE)) {
      return XmlContent.of(session);
    }
  }

  private static void importInto(final Path target, final Path document, final XmlLoadOptions options)
      throws IOException {
    Databases.createXmlDatabase(new DatabaseConfiguration(target));
    try (final var database = Databases.openXmlDatabase(target)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE).build());
      try (final XmlResourceSession session = database.beginResourceSession(RESOURCE)) {
        try (final XmlNodeTrx writer = session.beginNodeTrx()) {
          writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader("<other/>"));
        }
        final FMSEImport load = new FMSEImport();
        assertEquals(2, load.importNewVersion(session, document, null, options), "the revision of the document");
        if (options.equals(XmlLoadOptions.DEFAULT)) {
          assertEquals(3, load.importNewVersion(session, document, null), "without options");
        }
      }
    }
  }

  private void load(final Way way, final String document, final Path target, final XmlLoadOptions options)
      throws IOException {
    Databases.createXmlDatabase(new DatabaseConfiguration(target));
    try (final var database = Databases.openXmlDatabase(target)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE).build());
      try (final XmlResourceSession session = database.beginResourceSession(RESOURCE);
          final XmlNodeTrx writer = session.beginNodeTrx();
          final FileInputStream input = new FileInputStream(file(document).toFile())) {
        writer.insertSubtreeAsFirstChild(switch (way) {
          case STRING -> XmlShredder.createStringReader(document, options);
          case STREAM -> XmlShredder.createStreamReader(
              new ByteArrayInputStream(document.getBytes(StandardCharsets.UTF_8)), options);
          default -> XmlShredder.createFileReader(input, options);
        });
      }
    }
  }

  private Path file(final String document) throws IOException {
    return Files.writeString(directory.resolve("source.xml"), document);
  }

  @ParameterizedTest
  @EnumSource(Way.class)
  void theInternalSubsetDecidesTheContent(final Way way) throws IOException, XMLStreamException {
    assertEquals(XmlContent.DECLARED_ITEMS, stored(way, XmlContent.DECLARED));
  }

  /** Neither the file nor the server is asked, and the file's content is in no message. */
  @ParameterizedTest
  @EnumSource(Way.class)
  void whatIsNotSupportedIsRefusedByName(final Way way) throws IOException, XMLStreamException {
    final Path secret = Files.writeString(directory.resolve("secret"), "<!ENTITY stolen 'treasure'>");
    final AtomicInteger requests = new AtomicInteger();
    final HttpServer server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
    server.createContext("/", exchange -> {
      requests.incrementAndGet();
      exchange.sendResponseHeaders(200, -1);
      exchange.close();
    });
    server.start();
    try {
      for (final String outside : List.of(secret.toUri().toString(),
          "http://127.0.0.1:" + server.getAddress().getPort() + "/secret")) {
        for (final Refused refused : XmlContent.refusedDocuments(outside)) {
          refuses(way, refused.document(), refused.named(), XmlLoadOptions.DEFAULT);
          final String loadable = refused.withoutDefinitions();
          if (way == Way.PROGRAM) {
            continue;
          }
          if (loadable == null) {
            refuses(way, refused.document(), refused.stillNamed(), WITHOUT_DEFINITIONS);
          } else {
            assertEquals(XmlContent.of(loadable), stored(way, refused.document(), WITHOUT_DEFINITIONS));
          }
        }
      }
      assertEquals(0, requests.get(), "the documents were read with connections");
    } finally {
      server.stop(0);
    }
  }

  private void refuses(final Way way, final String document, final String named, final XmlLoadOptions options) {
    final String shown = options + " " + document.substring(0, Math.min(300, document.length()));
    final String messages = messages(assertThrows(RuntimeException.class, () -> {
      final String content = stored(way, document, options).toString();
      throw new AssertionError(shown + " was stored: " + content.substring(0, Math.min(200, content.length())));
    }, shown));
    assertTrue(messages.contains(named), shown + "\n" + messages);
    assertFalse(messages.contains("treasure"), messages);
  }

  /** A document that names nothing outside itself has one outcome, with the option and without it. */
  @ParameterizedTest
  @MethodSource("io.sirix.service.xml.content.XmlContent#documents")
  void theOptionChangesNothingElse(final String document) throws IOException, XMLStreamException {
    for (final Way way : List.of(Way.STRING, Way.STREAM)) {
      assertEquals(XmlContent.of(document), stored(way, document, WITHOUT_DEFINITIONS));
    }
  }

  @Test
  void theOptionsGoTogether() throws IOException, XMLStreamException {
    assertEquals(XmlContent.DECLARED_ITEMS_WITHOUT_WHITE_SPACE, stored(Way.STRING,
        XmlContent.DECLARED.replace("<!DOCTYPE law [", "<!DOCTYPE law SYSTEM 'no' ["), new XmlLoadOptions(true, true)));
  }

  /**
   * Whatever stands around the external identifier and in it, and however the bytes are encoded; ~ is
   * a line end.
   */
  @ParameterizedTest
  @CsvSource(delimiter = '^', ignoreLeadingAndTrailingWhitespace = false,
      value = {"<!DOCTYPE p SYSTEM 'no'>^@", "<!DOCTYPE~~p~SYSTEM~\"no'~\"~>^@",
          "<!-- <!DOCTYPE q SYSTEM 'q'> --><?i <!DOCTYPE q?>~<!DOCTYPE p SYSTEM \"[<!ENTITY e 'n'>]>\" >"
              + "^<!-- <!DOCTYPE q SYSTEM 'q'> --><?i <!DOCTYPE q?>@",
          "<!DOCTYPE SYSTEM SYSTEM 'SYSTEM'>^@", "<!DOCTYPE PUBLIC PUBLIC 'PUBLIC' \"PUBLIC\">^@",
          "<!DOCTYPE p PUBLIC \"it's\" 'no'><!-- <!DOCTYPE q SYSTEM 'q'> -->^<!-- <!DOCTYPE q SYSTEM 'q'> -->@",
          "<!DOCTYPE p PUBLIC '' ''[<!ENTITY f SYSTEM 'f'><!ATTLIST b a CDATA 'd'>]>^@d"})
  void theExternalIdentifierIsLeftOutWhereItStands(final String given, final String expected)
      throws IOException, XMLStreamException {
    final String type = given.replace('~', '\n');
    final String content = "<p>\u00a7 a<b> </b></p>";
    final String same = expected.replace("@d", "<p>\u00a7 a<b a='d'> </b></p>").replace("@", content);
    for (final String encoding : List.of("UTF-8", "UTF-16", "UTF-16LE", "ISO-8859-1", "IBM037")) {
      final String document = "<?xml version='1.0' encoding='" + encoding + "'?>" + type + content;
      final List<byte[]> encoded = new ArrayList<>(List.of(document.getBytes(Charset.forName(encoding))));
      if (encoding.equals("UTF-8")) {
        encoded.add(("\uFEFF" + document).getBytes(StandardCharsets.UTF_8));
        assertEquals(XmlContent.of(same), stored(Way.STRING, "\uFEFF" + document, WITHOUT_DEFINITIONS));
      }
      for (final byte[] bytes : encoded) {
        final Path target = directory.resolve("database" + databases++);
        load(new ByteArrayInputStream(bytes), target);
        assertEquals(XmlContent.of(same), stored(target), encoding);
      }
    }
  }

  private static void load(final InputStream document, final Path target) {
    Databases.createXmlDatabase(new DatabaseConfiguration(target));
    try (final var database = Databases.openXmlDatabase(target)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE).build());
      try (final XmlResourceSession session = database.beginResourceSession(RESOURCE);
          final XmlNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(XmlShredder.createStreamReader(document, WITHOUT_DEFINITIONS));
      }
    }
  }

  /** What is wrong behind the declaration is found, and where it is. */
  @Test
  void aMistakeIsFoundBehindTheExternalIdentifier() {
    final String type = "<!DOCTYPE p PUBLIC '-//p'\n\n 'no\n' >\n";
    for (final String wrong : List.of("<p><b></p>", "<p/><p/>", "<p>")) {
      refuses(Way.STRING, type + wrong, "[row,col]:[5,", WITHOUT_DEFINITIONS);
      refuses(Way.STREAM, type + wrong, "[row,col]:[5,", WITHOUT_DEFINITIONS);
    }
    for (final String wrong : List.of("<!DOCTYPE p SYSTEM><p/>", "<!DOCTYPE p PUBLIC 'p'><p/>",
        "<!DOCTYPE p SYSTEM 'no", "<!DOCTYPE p PUBLIC '\u00e4' 'no'><p/>")) {
      refuses(Way.STRING, wrong, "", WITHOUT_DEFINITIONS);
      refuses(Way.STREAM, wrong, "", WITHOUT_DEFINITIONS);
    }
    final byte[] bytes = (type + "<p>\u00e4</p>").getBytes(StandardCharsets.ISO_8859_1);
    assertThrows(RuntimeException.class,
        () -> load(new ByteArrayInputStream(bytes), directory.resolve("database" + databases++)));
  }

  private static String messages(final Throwable failure) {
    final StringBuilder messages = new StringBuilder();
    for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
      messages.append(cause.getMessage()).append('\n');
    }
    return messages.toString();
  }

  /** The content of the first document is that of the second, which has no declarations. */
  @ParameterizedTest
  @CsvSource(delimiterString = "=>", quoteCharacter = '`', value = {
      // attributes: written ones stay, the first declaration counts, both kinds of default
      "<!ATTLIST p a CDATA 'd' b CDATA #FIXED 'f' c CDATA #IMPLIED>=><p a='w'><p/></p>=><p a='w' b='f'><p a='d' b='f'/></p>",
      "<!ATTLIST p a CDATA 'first'><!ATTLIST p a CDATA 'second'>=><p/>=><p a='first'/>",
      "<!ATTLIST p a CDATA #IMPLIED><!ATTLIST p a CDATA 'second'>=><p/>=><p/>",
      "<!ATTLIST p a CDATA 'd'>=><q><p/><p b='1'/><p>t</p></q>=><q><p a='d'/><p a='d' b='1'/><p a='d'>t</p></q>",
      // the value of a default is a value: entities, references, white space
      "<!ENTITY e 'x&#38;#38;y'><!ATTLIST p a CDATA ' &e;&#10;\\tz '>=><p/>=><p a=' x&amp;y&#10; z '/>",
      // names with prefixes: of elements and of attributes, by the declarations in scope
      "<!ATTLIST x:p a CDATA 'd'><!ATTLIST y:p a CDATA 'e'>=><x:p xmlns:x='u' xmlns:y='u'><y:p/><p/></x:p>"
          + "=><x:p a='d' xmlns:x='u' xmlns:y='u'><y:p a='e'/><p/></x:p>",
      "<!ATTLIST p x:a CDATA 'd' a CDATA 'e'>=><q xmlns:x='u'><p/><p xmlns:x='v' x:a='w'/></q>"
          + "=><q xmlns:x='u'><p x:a='d' a='e'/><p xmlns:x='v' x:a='w' a='e'/></q>",
      "<!ATTLIST p xml:lang NMTOKEN 'de' xml:id ID #IMPLIED>=><p xml:id=' i '/>=><p xml:lang='de' xml:id='i'/>",
      // a namespace declaration that is written, or in scope already, is no default any more
      "<!ATTLIST p xmlns CDATA #FIXED 'u'>=><p xmlns='u'><p/></p>=><p xmlns='u'><p/></p>",
      "<!ATTLIST p xmlns:x CDATA 'u'>=><p xmlns:x='v' x:a='1'/>=><p xmlns:x='v' x:a='1'/>",
      // normalization by the declared type; a character reference to a line break stays
      "<!ATTLIST p a NMTOKENS #IMPLIED b CDATA #IMPLIED>=><p a='  x\\ty   z ' b='  x\\ty   z '/>=><p a='x y z' b='  x y   z '/>",
      "<!ATTLIST p a NMTOKENS #IMPLIED>=><p a=' &#10; x&#32;&#32;y'/>=><p a='&#10; x y'/>",
      "<!ATTLIST p a IDREFS ' x  y ' b (x|y) ' x '>=><p a='   '/>=><p a='' b='x'/>",
      // entities: markup, the first declaration, inside others, inside attributes, empty
      "<!ENTITY e 'a<b>c</b>'><!ENTITY f '&e;d&e;'>=><p>&f;</p>=><p>a<b>c</b>da<b>c</b></p>",
      "<!ENTITY e ''>=><p>a&e;b<q>&e;</q></p>=><p>ab<q/></p>",
      "<!ENTITY lt '&#38;#60;'><!ENTITY e '<![CDATA[<]]>'>=><p a='&lt;'>&lt;&e;</p>=><p a='&lt;'>&lt;&lt;</p>",
      "<!ATTLIST b a CDATA 'd'><!ENTITY e '<b/>'>=><p>&e;</p>=><p><b a='d'/></p>",
      // declarations that a parameter entity holds, also inside another
      "<!ENTITY % i '<!ATTLIST p a CDATA \"d\">'><!ENTITY % o '&#37;i;<!ENTITY e \"x\">'>%o;=><p>&e;</p>=><p a='d'>x</p>",
      // declarations nobody uses
      "<!ENTITY e SYSTEM 'no'><!ENTITY % f SYSTEM 'no'><!NOTATION n PUBLIC 'n'><!ENTITY g SYSTEM 'no' NDATA n>=><p/>=><p/>",
      "<!ENTITY a '&b;'><!ENTITY b '&a;'><!ATTLIST p s ENTITY #IMPLIED>=><p/>=><p/>"})
  void declarationsAreApplied(final String declarations, final String content, final String same)
      throws IOException, XMLStreamException {
    final String document = "<!DOCTYPE p [" + declarations + "]>" + content;
    assertEquals(XmlContent.of(same), stored(Way.STRING, document.replace("\\n", "\n").replace("\\t", "\t")));
  }

  /**
   * White space is content whatever the declarations say about the element, with xml:space or without
   * it, and only the option leaves it out (JAPI-318).
   */
  @ParameterizedTest
  @CsvSource(delimiter = '|', ignoreLeadingAndTrailingWhitespace = false,
      value = {"<!ELEMENT p (b?,c*)>|<p> <b> </b>\\n<!-- --> <c/>&#32;</p>|<p><b/><!-- --><c/></p>",
          "<!ELEMENT p (b)+>|<p> <b/> x <b/> y&#32;</p>|<p><b/> x <b/> y </p>",
          "<!ELEMENT p (b)><!ENTITY e ' '>|<p>&e;<b/> <![CDATA[ ]]> </p>|<p><b/></p>",
          "<!ELEMENT p (b)><!ENTITY e '\\t<b> </b> '>|<p>&e;</p>|<p><b/></p>",
          "<!ELEMENT p (b)>|<p xml:space='default'> <b/> </p>|<p xml:space='default'><b/></p>",
          "<!ELEMENT p (b)>|<p xml:space='preserve'> <b/> </p>|<p xml:space='preserve'> <b/> </p>",
          "<!ELEMENT p (b)><!ATTLIST p xml:space (default\\u007Cpreserve) 'preserve'>|<p>\\n<b> </b></p>"
              + "|<p xml:space='preserve'>\\n<b> </b></p>",
          "<!ELEMENT p ANY><!ELEMENT q (#PCDATA\\u007Cb)*><!ELEMENT r EMPTY>"
              + "|<p> <q> <b/> </q> <r> </r> <s> </s></p>|<p><q><b/></q><r/><s/></p>",
          "<!ELEMENT x:p (b)>|<p xmlns:x='u'> <x:p> <p> </p> </x:p> </p>|<p xmlns:x='u'><x:p><p/></x:p></p>"})
  void whiteSpaceInDeclaredElementContentIsContent(final String declarations, final String content,
      final String dropped) throws IOException, XMLStreamException {
    final String given = lines("<!DOCTYPE p [" + declarations + "]>" + content);
    // The same elements, with the attribute the declaration supplies and without the declarations.
    final String same = lines((declarations.contains("ATTLIST")
        ? content.replace("<p>", "<p xml:space='preserve'>")
        : content).replace("&e;", declarations.contains("<b>")
            ? "\\t<b> </b> "
            : " "));
    for (final Way way : Way.values()) {
      assertEquals(XmlContent.of(same), stored(way, given), way.name());
      if (way != Way.PROGRAM) {
        assertEquals(XmlContent.of(lines(dropped)), stored(way, given, WITHOUT_WHITE_SPACE), way.name());
      }
    }
    assertEquals(XmlContent.of(same), XmlContent.of(given), "the model");
  }

  private static String lines(final String text) {
    return text.replace("\\n", "\n").replace("\\t", "\t").replace("\\u007C", "|");
  }

  @ParameterizedTest
  @EnumSource(value = Way.class, names = "PROGRAM", mode = EnumSource.Mode.EXCLUDE)
  void theOptionCoversWhiteSpaceInDeclaredElementContent(final Way way) throws IOException, XMLStreamException {
    assertEquals(XmlContent.DECLARED_ITEMS_WITHOUT_WHITE_SPACE, stored(way, XmlContent.DECLARED, WITHOUT_WHITE_SPACE));
  }

  /** With {@code standalone="yes"} the document says that the subset changes nothing (2.9). */
  @Test
  void anExternalSubsetOfAStandaloneDocumentIsLeftAside() throws IOException, XMLStreamException {
    final String type = "<!DOCTYPE p SYSTEM 'file:///no/such.dtd' [<!ATTLIST p a CDATA 'd'>]>";
    for (final Way way : Way.values()) {
      assertEquals(XmlContent.of("<p a='d'/>"), stored(way, STANDALONE + type + "<p/>"));
    }
    final String messages = messages(assertThrows(RuntimeException.class,
        () -> stored(Way.STRING, STANDALONE.replace("yes", "no") + type + "<p/>")));
    assertTrue(messages.contains("file:///no/such.dtd") && messages.contains("standalone"), messages);
  }

  /** What stands before the declaration does not hide it, however the bytes are encoded. */
  @ParameterizedTest
  @ValueSource(strings = {"UTF-8", "UTF-16", "UTF-16LE", "UTF-16BE", "ISO-8859-1", "IBM037", "ISO-2022-JP"})
  void theDeclarationIsFoundInEveryEncoding(final String encoding) throws IOException {
    final Charset charset = Charset.forName(encoding);
    for (final String before : List.of("", "\n\t<!-- - <p> -->", "<?a <p ?b> ?>\r\n", "<!---->",
        "<!--" + "x".repeat(2_000) + "-->", "<?a?><!--\u65E5\u672C-->")) {
      if (!charset.newEncoder().canEncode(before)) {
        continue;
      }
      final String declaration = "<?xml version='1.0' encoding='" + encoding + "'?>" + before;
      for (final String type : List.of("<!DOCTYPE p [<!ATTLIST p a CDATA 'd'>]>", "")) {
        final byte[] document = (declaration + type + "<p>x</p>").getBytes(charset);
        final XMLEventReader reader = XmlShredder.createStreamReader(new ByteArrayInputStream(document));
        assertEquals(type.isEmpty()
            ? null
            : "d", value(rootOf(reader), "a"), encoding + " " + before + type);
      }
    }
    // The parser changes to the declared encoding behind the declaration.
    final ByteArrayOutputStream changing = new ByteArrayOutputStream();
    changing.write(("<?xml version='1.0' encoding='" + encoding + "'?>").getBytes(StandardCharsets.US_ASCII));
    changing.write("<!DOCTYPE p [<!ATTLIST p a CDATA 'd'>]><p/>".getBytes(charset));
    final XMLEventReader reader = XmlShredder.createStreamReader(new ByteArrayInputStream(changing.toByteArray()));
    assertEquals("d", value(rootOf(reader), "a"), encoding);
  }

  @Test
  void aByteOrderMarkDoesNotHideTheDeclaration() {
    final String document = "\uFEFF<!DOCTYPE p [<!ATTLIST p a CDATA 'd'>]><p/>";
    assertEquals("d", value(rootOf(XmlShredder.createStringReader(document)), "a"));
    for (final Charset charset : List.of(StandardCharsets.UTF_8, StandardCharsets.UTF_16LE,
        StandardCharsets.UTF_16BE)) {
      assertEquals("d",
          value(rootOf(XmlShredder.createStreamReader(new ByteArrayInputStream(document.getBytes(charset)))), "a"));
    }
  }

  private static StartElement rootOf(final XMLEventReader reader) {
    try {
      while (true) {
        final XMLEvent event = reader.nextEvent();
        if (event.isStartElement()) {
          return event.asStartElement();
        }
      }
    } catch (final XMLStreamException failure) {
      throw new AssertionError(failure);
    }
  }

  private static @Nullable String value(final StartElement element, final String name) {
    final var attributes = element.getAttributes();
    while (attributes.hasNext()) {
      final Attribute attribute = attributes.next();
      if (attribute.getName().getLocalPart().equals(name)) {
        return attribute.getValue();
      }
    }
    return null;
  }

  /** Exactly as much as JAPI-320 names is expanded, and nothing more. */
  @Test
  void theBoundsAreThoseOfTheRequirement() throws XMLStreamException {
    accepted("<!ENTITY e ''>", "<p>" + "&e;".repeat(64_000) + "</p>");
    refused("<!ENTITY e ''>", "<p>" + "&e;".repeat(64_001) + "</p>", "entity expansions");
    accepted("", "<p>" + "&amp;".repeat(64_001) + "</p>");

    final String text = "x".repeat(100_000);
    accepted("<!ENTITY e '" + text + "'>", "<p>" + "&e;".repeat(10) + "</p>");
    refused("<!ENTITY e '" + text + "'>", "<p>" + "&e;".repeat(10) + "&e;</p>", "size of entities");
    accepted("<!ENTITY % e '" + text.replace('x', ' ') + "'>" + "%e;".repeat(10), "<p/>");
    refused("<!ENTITY % e '" + text.replace('x', ' ') + "'>" + "%e;".repeat(10) + "<!ENTITY % f ' '>%f;", "<p/>",
        "parameter entities");

    accepted(attributes(1_000, "#IMPLIED"), "<p/>");
    refused(attributes(1_001, "#IMPLIED"), "<p/>", "more than 1000 attributes");
    accepted(attributes(200, "'d'"), "<p/>");
    refused(attributes(201, "'d'"), "<p/>", "more than 200 attributes");

    // 16 + 1 + 99,983 characters: ten of them for the document, and one more for each 200 elements
    final String supplied = "<!ATTLIST b a CDATA '" + "x".repeat(99_983) + "'>";
    accepted(supplied, "<p>" + "<b/>".repeat(10) + "</p>");
    refused(supplied, "<p>" + "<b/>".repeat(11) + "</p>", "supplies");
    accepted(supplied, "<p>" + "<c/>".repeat(188) + "<b/>".repeat(11) + "</p>");
    refused(supplied, "<p>" + "<c/>".repeat(187) + "<b/>".repeat(11) + "</p>", "supplies");

    // white space that the parser does not count: 1,000 and 16 for each of the 5 other characters
    accepted("<!ENTITY e '<bc" + " ".repeat(1_080) + "/>'>", "<p>&e;</p>");
    refused("<!ENTITY e '<bc" + " ".repeat(1_081) + "/>'>", "<p>&e;</p>", "'e' holds markup");
    accepted("<!ENTITY e '" + " ".repeat(2_000) + "'>", "<p>&e;</p>");
  }

  private static String attributes(final int count, final String value) {
    final StringBuilder declaration = new StringBuilder("<!ATTLIST p");
    for (int i = 0; i < count; i++) {
      declaration.append(" a").append(i).append(" CDATA ").append(value);
    }
    return declaration.append('>').toString();
  }

  private static void accepted(final String declarations, final String content) throws XMLStreamException {
    final XMLEventReader reader = XmlShredder.createStringReader("<!DOCTYPE p [" + declarations + "]>" + content);
    while (reader.hasNext()) {
      reader.nextEvent();
    }
  }

  private static void refused(final String declarations, final String content, final String named) {
    final String messages =
        messages(assertThrows(Exception.class, () -> accepted(declarations, content), "not refused: " + named));
    assertTrue(messages.contains(named), messages);
  }

  /** The bounds and the refusals hold whatever the JVM is told. */
  @Test
  void theConfigurationOfTheJvmDoesNotMoveTheBounds() throws XMLStreamException {
    final List<String> names = List.of("jdk.xml.entityExpansionLimit", "jdk.xml.totalEntitySizeLimit",
        "javax.xml.accessExternalDTD", "jdk.xml.dtd.support");
    final List<String> before = names.stream().map(System::getProperty).toList();
    try {
      System.setProperty(names.get(0), "0");
      System.setProperty(names.get(1), "0");
      System.setProperty(names.get(2), "all");
      System.setProperty(names.get(3), "ignore");
      accepted("<!ENTITY e 'x'>", "<p>&e;</p>");
      assertEquals("d",
          value(rootOf(XmlShredder.createStringReader("<!DOCTYPE p [<!ATTLIST p a CDATA 'd'>]><p/>")), "a"));
      refused("<!ENTITY e ''>", "<p>" + "&e;".repeat(64_001) + "</p>", "entity expansions");
      refused("<!ENTITY e SYSTEM 'file:///no'>", "<p>&e;</p>", "'e'");
    } finally {
      for (int i = 0; i < names.size(); i++) {
        if (before.get(i) == null) {
          System.clearProperty(names.get(i));
        } else {
          System.setProperty(names.get(i), before.get(i));
        }
      }
    }
  }

  /** White space that a declaration supplies for is kept by the option (JAPI-318). */
  @Test
  void aSuppliedXmlSpaceKeepsWhiteSpace() throws XMLStreamException {
    final XMLEventReader reader = XmlShredder.dropWhitespaceOnlyText(XmlShredder.createStringReader(
        "<!DOCTYPE p [<!ATTLIST pre xml:space (default|preserve) 'preserve'>]><p> <pre> </pre> </p>"));
    final List<String> texts = new ArrayList<>();
    while (reader.hasNext()) {
      final XMLEvent event = reader.nextEvent();
      if (event.isCharacters()) {
        texts.add(event.asCharacters().getData());
      }
    }
    assertEquals(List.of(" "), texts);
  }

  /** A program that reads the events itself is told the same as a load. */
  @Test
  void theEventsShowWhatIsSupplied() throws XMLStreamException {
    final XMLEventReader reader = XmlShredder.createStringReader(
        "<!DOCTYPE p [<!ELEMENT p (b)*><!ATTLIST p a CDATA 'd' n NMTOKEN #IMPLIED>]><p n=' x ' c=''> <b>a<!---->b</b> y </p>");
    final StartElement root = rootOf(reader);
    int count = 0;
    for (final var attributes = root.getAttributes(); attributes.hasNext(); count++) {
      final Attribute attribute = attributes.next();
      final String name = attribute.getName().getLocalPart();
      assertEquals(!"a".equals(name), attribute.isSpecified(), name);
      assertEquals("n".equals(name)
          ? "NMTOKEN"
          : "CDATA", attribute.getDTDType(), name);
    }
    assertEquals(3, count);
    assertEquals("b", reader.nextTag().asStartElement().getName().getLocalPart());
    assertEquals("ab", reader.getElementText());
    assertEquals(" y ", reader.nextEvent().asCharacters().getData());
    assertTrue(reader.nextEvent().isEndElement());
    assertEquals(XMLStreamConstants.END_DOCUMENT, assertNotNullEvent(reader.nextEvent()).getEventType());
    assertFalse(reader.hasNext());
    assertNull(reader.peek());
  }

  private static XMLEvent assertNotNullEvent(final XMLEvent event) {
    assertNotNull(event);
    return event;
  }
}
