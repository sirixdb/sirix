package io.sirix.query.function.xml.io;

import io.brackit.query.Query;
import io.brackit.query.QueryException;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.node.parser.DocumentParser;
import io.sirix.access.Databases;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.SirixStringSerializer;
import io.sirix.query.XmlDBSerializer;
import io.sirix.query.node.BasicXmlDBStore;
import io.sirix.query.node.XmlDocumentParser;
import io.sirix.service.xml.content.XmlContent;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.PrintStream;
import java.io.PrintWriter;
import java.io.ByteArrayOutputStream;
import java.io.StringWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** JAPI-313 and JAPI-314 for the functions, the store and the output of the query module. */
final class XmlQueryContentTest {

  private static final String OTHER = "xn:store('db','other',<o/>)";

  @TempDir
  Path directory;

  static Stream<String> documents() {
    return XmlContent.documents();
  }

  @ParameterizedTest
  @MethodSource("documents")
  @Verifies("JAPI-313")
  void aLoadedDocumentKeepsItsContent(final String document) throws IOException {
    final String source = source(document);
    final List<String> content = XmlContent.of(document);
    run("xn:load('new','r','" + source + "')");
    assertEquals(content, stored("new", "r"), "into a new database");
    run(OTHER);
    run("xn:load('db','r','" + source + "')");
    assertEquals(content, stored("db", "r"), "into an existing database");
    run("xn:load('many',(),('" + source + "','" + source + "'))");
    assertEquals(content, stored("many", "resource1"));
    assertEquals(content, stored("many", "resource2"));
    run("xn:replace-resource-from('db','other','" + source + "')");
    assertEquals(content, stored("db", "other"), "in place of another document");
  }

  @ParameterizedTest
  @MethodSource("documents")
  @Verifies("JAPI-313")
  void aCopiedDocumentKeepsItsContent(final String document) throws IOException {
    final List<String> content = XmlContent.of(document);
    run("xn:load('db','r','" + source(document) + "')");
    run("xn:store('db','existing',xn:doc('db','r'))");
    assertEquals(content, stored("db", "existing"));
    run("xn:store('new','r',xn:doc('db','r'))");
    assertEquals(content, stored("new", "r"));
    run(OTHER);
    run("xn:replace-resource('db','other',xn:doc('db','r'))");
    assertEquals(content, stored("db", "other"));
  }

  /**
   * A program may give the store the parser of the query library, which trims unless told otherwise.
   */
  @ParameterizedTest
  @ValueSource(strings = {XmlContent.LAW, "<p> a <b> </b>\n</p>", "<!--a--><p> <!-- b --> </p><?c d?>"})
  @Verifies("JAPI-313")
  void aStoreKeepsTheContentOfAnyParser(final String document) {
    try (final BasicXmlDBStore store = store()) {
      store.create("db", "r", new DocumentParser(document));
      store.lookup("db").add("added", new DocumentParser(document));
      store.create("own", "r", new XmlDocumentParser(document));
    }
    assertEquals(XmlContent.of(document), stored("db", "r"));
    assertEquals(XmlContent.of(document), stored("db", "added"));
    assertEquals(XmlContent.of(document), stored("own", "r"));
  }

  /** What the internal subset declares is part of the document, its own comments are not. */
  @ParameterizedTest
  @ValueSource(strings = {
      "<!DOCTYPE p [<!-- not content --><?not content?><!ENTITY e ' x '><!ATTLIST p a CDATA 'd'>]><p> a&e;b</p>",
      "<!DOCTYPE p [<!ELEMENT p (b)*><!ELEMENT b (#PCDATA)>]><p>\n <b> </b>\n</p>"})
  @Verifies("JAPI-313")
  void theInternalSubsetIsApplied(final String document) throws IOException {
    run("xn:load('db','r','" + source(document) + "')");
    final List<String> content = stored("db", "r");
    assertEquals(XmlContent.of(document), content);
    assertFalse(content.toString().contains("not content"));
  }

  @Test
  @Verifies("JAPI-313")
  void aDocumentThatIsNotWellFormedIsRefusedWithItsReason() throws IOException {
    run(OTHER);
    final String source = source("<p> a <!--c--></p><!--");
    final QueryException refused = assertThrows(QueryException.class, () -> run("xn:load('db','r','" + source + "')"));
    assertTrue(String.valueOf(refused.getMessage()).contains("Error parsing document"), refused.getMessage());
  }

  @ParameterizedTest
  @CsvSource(delimiter = '|', ignoreLeadingAndTrailingWhitespace = false,
      value = {"<p>\\n  <b> a </b>\\n</p>|<p><b> a </b></p>", "<p> <![CDATA[ ]]>&#32;<b/>x </p>|<p><b/>x </p>",
          "<p> <q xml:space='preserve'> <r/> </q> </p>|<p><q xml:space='preserve'> <r/> </q></p>",
          "<p xml:space='preserve'> <q xml:space='default'> <r/> </q> </p>"
              + "|<p xml:space='preserve'> <q xml:space='default'><r/></q> </p>",
          "<!-- --><p> <!-- --> </p>|<!-- --><p><!-- --></p>"})
  @Verifies("JAPI-313")
  void theOptionLeavesOutTextOfWhiteSpaceOnly(final String given, final String expected) throws IOException {
    final String source = source(given.replace("\\n", "\n"));
    final List<String> content = XmlContent.of(expected);
    for (final String option : List.of("{'dropWhitespaceOnlyText':true()}", "{'dropWhitespaceOnlyText':false()}",
        "{}")) {
      final List<String> wanted = option.contains("true")
          ? content
          : XmlContent.of(given.replace("\\n", "\n"));
      final String database = "db" + option.length();
      run("xn:load('" + database + "','r','" + source + "'," + option + ")");
      assertEquals(wanted, stored(database, "r"));
      run("xn:load('" + database + "','added','" + source + "'," + option + ")");
      assertEquals(wanted, stored(database, "added"));
      run("xn:replace-resource-from('" + database + "','added','" + source + "'," + option + ")");
      assertEquals(wanted, stored(database, "added"));
    }
  }

  /** The text of a query is decoded already; an encoding declared in it says nothing about it. */
  @ParameterizedTest
  @ValueSource(strings = {"<?xml version=\"1.0\" encoding=\"ISO-8859-1\"?>", "\uFEFF"})
  @Verifies("JAPI-313")
  void aDocumentInAStringIsReadByItsCharacters(final String declaration) {
    final String document = "<p>\u00A7 5 f\u00FCr <b>\u00E4</b> </p>";
    if (declaration.startsWith("<")) { // an argument that starts otherwise names a file
      run("xn:store('db','r',<p/>)");
      run("xn:import('db','r','" + declaration + document + "')");
      assertEquals(XmlContent.of(document), stored("db", "r"));
    }
    try (final BasicXmlDBStore store = BasicXmlDBStore.newBuilder().location(directory.resolve("parsed")).build()) {
      store.create("db", "r", new XmlDocumentParser(declaration + document));
    }
    try (final var database = Databases.openXmlDatabase(directory.resolve("parsed").resolve("db"));
        final var session = database.beginResourceSession("r")) {
      assertEquals(XmlContent.of(document), XmlContent.of(session));
    }
  }

  @Test
  @Verifies("JAPI-313")
  void anImportHasTheSameOption() throws IOException {
    final String document = "<o> <b> a </b> </o>";
    final Path file = Files.writeString(directory.resolve("import.xml"), document);
    for (final String source : List.of(document, file.toString())) {
      for (final String option : List.of(",{'dropWhitespaceOnlyText':true()}", ",{'dropWhitespaceOnlyText':false()}",
          ",{}", ",()", "")) {
        run("xn:store('db','r',<o/>)");
        run("xn:import('db','r','" + source + "'" + option + ")");
        assertEquals(XmlContent.of(option.contains("true")
            ? "<o><b> a </b></o>"
            : document), stored("db", "r"), option);
        run("xn:drop-resource('db','r')");
      }
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {
      // a value that is no boolean
      "xn:load('db','r','$',{'dropWhitespaceOnlyText':'true'})", "xn:load('db','r','$',{'dropWhitespaceOnlyText':()})",
      "xn:replace-resource-from('db','other','$',{'dropWhitespaceOnlyText':1})",
      "xn:import('db','other','$',{'dropWhitespaceOnlyText':'false'})",
      // a member the function does not have
      "xn:store('db','r',<a/>,{'dropWhitespaceOnlyText':true()})",
      "xn:replace-resource-from('db','other','$',{'hashType':'NONE'})",
      "xn:import('db','other','$',{'commitMessage':'m'})",
      // another kind of argument
      "xn:import('db','other','$','dropWhitespaceOnlyText')", "xn:replace-resource-from('db','other','$',true())",
      "xn:replace-resource-from('db','other','$',{},xs:dateTime('2024-01-01T00:00:00Z'))"})
  @Verifies("JAPI-313")
  void anInvalidOptionIsRefusedBeforeAnythingIsTouched(final String query) {
    run(OTHER);
    // The source does not exist, so a call that had opened it would fail for that reason.
    final QueryException refused =
        assertThrows(QueryException.class, () -> run(query.replace("$", directory.resolve("absent").toString())));
    assertTrue(Stream.of("dropWhitespaceOnlyText", "hashType", "commitMessage", "argument")
                     .anyMatch(String.valueOf(refused.getMessage())::contains),
        refused.getMessage());
    assertEquals(XmlContent.of("<o/>"), stored("db", "other"));
    try (final var database = Databases.openXmlDatabase(directory.resolve("stores").resolve("db"))) {
      assertFalse(database.existsResource("r"));
    }
  }

  /** The commit members of the options object stand for the two arguments. */
  @Test
  void aReplacementTakesItsCommitMetadataFromTheOptions() throws IOException {
    final String source = source("<p/>");
    for (final String arguments : List.of("'why',xs:dateTime('2024-01-01T00:00:00Z')",
        "{'commitMessage':'why','commitTimestamp':xs:dateTime('2024-01-01T00:00:00Z')}")) {
      run(OTHER);
      run("xn:replace-resource-from('db','other','" + source + "'," + arguments + ")");
      try (final var database = Databases.openXmlDatabase(directory.resolve("stores").resolve("db"));
          final XmlResourceSession session = database.beginResourceSession("other")) {
        final var commit = session.getHistory().getFirst();
        assertEquals("why", commit.getCommitMessage().orElseThrow());
        assertEquals("2024-01-01T00:00:00Z", commit.getRevisionTimestamp().toString());
      }
      run("xn:drop-resource('db','other')");
    }
  }

  @ParameterizedTest
  @MethodSource("documents")
  @Verifies("JAPI-314")
  void aDocumentIsWrittenWithItsContent(final String document) throws IOException {
    run("xn:load('db','r','" + source(document) + "')");
    assertEquals(XmlContent.of(document), XmlContent.of(result("xn:doc('db','r')", false)));
    assertEquals(XmlContent.of(document), XmlContent.of(serialized("xn:doc('db','r')")));
  }

  @ParameterizedTest
  @CsvSource(delimiter = '|', ignoreLeadingAndTrailingWhitespace = false,
      value = {"<p>see <b>x</b> of</p>|<p>see <b>x</b> of</p>\\n", "<p><b/><i/>a</p>|<p><b/><i/>a</p>\\n",
          "<p><!--a--><q>a<b><c/></b></q><q/><q><b/></q></p>"
              + "|<p>\\n  <!--a-->\\n  <q>a<b><c/></b></q>\\n  <q/>\\n  <q>\\n    <b/>\\n  </q>\\n</p>\\n",
          "<!--a--><p>a</p><?b c?>|<!--a-->\\n<p>a</p>\\n<?b c?>\\n"})
  @Verifies("JAPI-314")
  void prettyPrintingAddsNothingToASentence(final String document, final String expected) throws IOException {
    run("xn:load('db','r','" + source(document) + "')");
    assertEquals(expected.replace("\\n", "\n"), result("xn:doc('db','r')", true));
  }

  /** Nodes among other items, in both forms of the output. */
  @ParameterizedTest
  @CsvSource(delimiter = '|',
      value = {"1, 2, <a><!-- b --></a>, 3, <c/>, <d/>, 'e'|1 2<a><!-- b --></a>3<c/><d/>e",
          "<a/>, 'b', {'c':1}, <d/>|<a/>b {\"c\":1}<d/>", "()|''", "1|1",
          "<a b='&lt;&quot;'>&amp;</a>|<a b=\"&lt;&quot;\">&amp;</a>"})
  @Verifies("JAPI-314")
  void aSequenceOfNodesAndValuesIsWrittenInItsOrder(final String items, final String expected) {
    assertEquals(expected, result("(" + items + ")", false));
    assertEquals(expected.replaceAll("\\s", ""), result("(" + items + ")", true).replaceAll("\\s", ""));
  }

  @Test
  void anAttributeHasNoTextOfItsOwn() {
    assertThrows(QueryException.class, () -> result("<a b='c'/>/@b", false));
    assertThrows(QueryException.class, () -> result("(1, <a b='c'/>/@b)", false));
  }

  private String source(final String document) throws IOException {
    return Files.write(Files.createTempFile(directory, "source", ".xml"), document.getBytes(StandardCharsets.UTF_8))
                .toUri()
                .toString();
  }

  private BasicXmlDBStore store() {
    return BasicXmlDBStore.newBuilder().location(directory.resolve("stores")).build();
  }

  private List<String> stored(final String databaseName, final String resource) {
    try (final var database = Databases.openXmlDatabase(directory.resolve("stores").resolve(databaseName));
        final XmlResourceSession session = database.beginResourceSession(resource)) {
      return XmlContent.of(session);
    }
  }

  private void run(final String query) {
    result(query, false);
  }

  private String result(final String query, final boolean pretty) {
    try (final BasicXmlDBStore store = store();
        final SirixQueryContext context = SirixQueryContext.createWithNodeStore(store);
        final SirixCompileChain chain = SirixCompileChain.createWithNodeStore(store)) {
      final Sequence result = new Query(chain, query).evaluate(context);
      final StringWriter text = new StringWriter();
      final SirixStringSerializer serializer = new SirixStringSerializer(new PrintWriter(text));
      serializer.setFormat(pretty);
      serializer.serialize(result);
      return text.toString();
    }
  }

  private String serialized(final String query) {
    final ByteArrayOutputStream text = new ByteArrayOutputStream();
    try (final BasicXmlDBStore store = store();
        final SirixQueryContext context = SirixQueryContext.createWithNodeStore(store);
        final SirixCompileChain chain = SirixCompileChain.createWithNodeStore(store);
        final XmlDBSerializer serializer =
            new XmlDBSerializer(new PrintStream(text, true, StandardCharsets.UTF_8), false, false)) {
      serializer.serialize(new Query(chain, query).evaluate(context));
    }
    return text.toString(StandardCharsets.UTF_8);
  }
}
