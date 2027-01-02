package io.sirix.query.function.xml.io;

import io.brackit.query.atomic.Int32;
import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.DocumentException;
import io.brackit.query.node.parser.NodeSubtreeHandler;
import io.brackit.query.node.parser.NodeSubtreeParser;
import io.brackit.query.util.serialize.StringSerializer;
import io.sirix.query.node.XmlDBCollection;
import io.sirix.query.node.XmlDBNode;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import io.brackit.query.Query;
import io.brackit.query.QueryException;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.node.parser.DocumentParser;
import io.sirix.access.Databases;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.ColumnarRecordSequence;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.SirixStringSerializer;
import io.sirix.query.XmlDBSerializer;
import io.sirix.query.node.BasicXmlDBStore;
import io.sirix.query.node.XmlDocumentParser;
import io.sirix.service.xml.content.XmlContent;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;

import java.io.BufferedWriter;
import java.io.IOException;
import java.io.PrintStream;
import java.io.PrintWriter;
import java.io.ByteArrayOutputStream;
import java.io.StringWriter;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import javax.xml.stream.XMLEventReader;
import javax.xml.stream.XMLStreamException;
import javax.xml.stream.util.EventReaderDelegate;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mockStatic;

/** JAPI-318 and JAPI-319 for the functions, the store and the output of the query module. */
final class XmlQueryContentTest {

  private static final String OTHER = "xn:store('db','other',<o/>)";

  @TempDir
  Path directory;

  static Stream<String> documents() {
    return XmlContent.documents();
  }

  @ParameterizedTest
  @MethodSource("documents")
  @Verifies("JAPI-318")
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
  @Verifies("JAPI-318")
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
  @Verifies("JAPI-318")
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
  @Verifies("JAPI-318")
  void theInternalSubsetIsApplied(final String document) throws IOException {
    run("xn:load('db','r','" + source(document) + "')");
    final List<String> content = stored("db", "r");
    assertEquals(XmlContent.of(document), content);
    assertFalse(content.toString().contains("not content"));
  }

  @Test
  @Verifies("JAPI-318")
  void aDocumentThatIsNotWellFormedIsRefusedWithItsReason() throws IOException {
    run(OTHER);
    final String source = source("<p> a <!--c--></p><!--");
    final QueryException refused = assertThrows(QueryException.class, () -> run("xn:load('db','r','" + source + "')"));
    assertTrue(String.valueOf(refused.getMessage()).contains("Error parsing document"), refused.getMessage());
  }

  /**
   * A parser that does not know a declaration may leave the reference out; the text would be lost.
   */
  @Test
  @Verifies("JAPI-318")
  void aReferenceTheParserLeavesOutIsRefused() throws IOException {
    run(OTHER);
    final String source = source("<!DOCTYPE p [<!ENTITY % e ''>%e;]><p>a&unknown;b</p>");
    final QueryException refused =
        assertThrows(QueryException.class, () -> run("xn:load('db','lost','" + source + "')"));
    assertTrue(causes(refused).contains("unknown"), causes(refused));
  }

  /** The exception is the report; the parser prints nothing of its own (JAPI-116). */
  @Test
  void aRefusedDocumentPrintsNothing() {
    final PrintStream console = System.err;
    final ByteArrayOutputStream printed = new ByteArrayOutputStream();
    System.setErr(new PrintStream(printed, true, StandardCharsets.UTF_8));
    try {
      final XmlDocumentParser parser = new XmlDocumentParser("<p></q>");
      final List<String> events = new ArrayList<>();
      assertThrows(DocumentException.class, () -> parser.parse(recorder(events)));
      assertEquals("fail", events.getLast(), "the consumer learns of it too");
    } finally {
      System.setErr(console);
    }
    assertEquals("", printed.toString(StandardCharsets.UTF_8));
  }

  /**
   * The calls a consumer gets: what is opened is closed, and all of it in the order of the document.
   */
  @Test
  void theEventsAreWellNestedAndInDocumentOrder() {
    final List<String> events = new ArrayList<>();
    new XmlDocumentParser(
        "<!--b--><p:a xmlns:p='u' b='c' p:d='e'>s <b xmlns='v'> t </b>&amp;<!-- x --><c/></p:a><?i d?>").parse(
            recorder(events));
    assertEquals(
        List.of("begin", "beginFragment", "startDocument", "comment[b]", "startMapping[p, u]", "startElement[p:a]",
            "attribute[b, c]", "attribute[p:d, e]", "text[s ]", "startMapping[, v]", "startElement[b]", "text[ t ]",
            "endElement[b]", "endMapping[]", "text[&]", "comment[ x ]", "startElement[c]", "endElement[c]",
            "endElement[p:a]", "endMapping[p]", "processingInstruction[i, d]", "endDocument", "endFragment", "end"),
        events);
  }

  private static NodeSubtreeHandler recorder(final List<String> events) {
    return (NodeSubtreeHandler) Proxy.newProxyInstance(XmlQueryContentTest.class.getClassLoader(),
        new Class<?>[] {NodeSubtreeHandler.class}, (_, event, arguments) -> {
          events.add(event.getName() + (arguments == null
              ? ""
              : List.of(arguments)));
          return null;
        });
  }

  private static String causes(final Throwable failure) {
    final StringBuilder messages = new StringBuilder();
    for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
      messages.append(cause.getMessage()).append('\n');
    }
    return messages.toString();
  }

  /** The caller gets the first item that was put in, of whatever kind it is. */
  @ParameterizedTest
  @CsvSource(delimiter = '|', ignoreLeadingAndTrailingWhitespace = false,
      value = {"<!--c--><b/>|c", "<b>x</b><!--c-->|x", "<?c d?><b/>|d", " t <b/>| t "})
  void insertedItemsAreReportedByTheFirstOne(final String items, final String value) {
    try (final BasicXmlDBStore store = store()) {
      store.create("db", "r", new XmlDocumentParser("<r><a/><z/></r>"));
      final XmlDBNode root = root(store);
      assertEquals(value, root.getFirstChild().insertAfter(content(items)).getValue().stringValue());
      commit(root);
    }
    assertEquals(XmlContent.of("<r><a/>" + items + "<z/></r>"), stored("db", "r"));
  }

  @ParameterizedTest
  @ValueSource(strings = {"<!--c-->", "<b>x</b>", "<?c d?>", " t "})
  @Verifies("JAPI-318")
  void aNodeIsReplacedByAnyOtherKind(final String item) {
    try (final BasicXmlDBStore store = store()) {
      store.create("db", "r", new XmlDocumentParser("<r><a/><z/></r>"));
      final XmlDBNode root = root(store);
      root.getFirstChild().replaceWith(content(item));
      commit(root);
    }
    assertEquals(XmlContent.of("<r>" + item + "<z/></r>"), stored("db", "r"));
  }

  private static XmlDBNode root(final BasicXmlDBStore store) {
    return store.lookup("db").getDocument().getFirstChild();
  }

  private static void commit(final XmlDBNode changed) {
    changed.getTrx().getResourceSession().getNodeTrx().orElseThrow().commit();
  }

  /** What stands in an element, without the element. */
  private static NodeSubtreeParser content(final String items) {
    return handler -> new XmlDocumentParser("<content>" + items + "</content>").parse(
        (NodeSubtreeHandler) Proxy.newProxyInstance(XmlQueryContentTest.class.getClassLoader(),
            new Class<?>[] {NodeSubtreeHandler.class},
            (_, event,
                arguments) -> event.getName().endsWith("Element")
                    && "content".equals(((QNm) arguments[0]).getLocalName())
                        ? null
                        : event.invoke(handler, arguments)));
  }

  /** What cannot be cleaned up is told beside the reason of the failure and not in its place. */
  @Test
  void aFailedLoadReportsItsOwnReason() {
    run(OTHER);
    try (final BasicXmlDBStore store = store()) {
      final XmlDBCollection collection = store.lookup("db");
      final IllegalStateException reason = new IllegalStateException("the reason");
      final IllegalStateException refused =
          assertThrows(IllegalStateException.class, () -> collection.add("r", (final NodeSubtreeHandler handler) -> {
            handler.begin();
            handler.startElement(new QNm("a"));
            throw reason;
          }));
      assertSame(reason, refused);
      assertEquals(0, refused.getSuppressed().length);
      collection.add("again", new XmlDocumentParser("<a/>"));

      final IllegalStateException second = new IllegalStateException("the second reason");
      assertSame(second,
          assertThrows(IllegalStateException.class, () -> collection.add("s", (final NodeSubtreeHandler handler) -> {
            handler.begin();
            handler.startElement(new QNm("a"));
            collection.close();
            throw second;
          })));
      assertEquals(2, second.getSuppressed().length, "neither the writer nor its session was open any more");
    }
  }

  @ParameterizedTest
  @CsvSource(delimiter = '|', ignoreLeadingAndTrailingWhitespace = false,
      value = {"<p>\\n  <b> a </b>\\n</p>|<p><b> a </b></p>", "<p> <![CDATA[ ]]>&#32;<b/>x </p>|<p><b/>x </p>",
          "<p> <q xml:space='preserve'> <r/> </q> </p>|<p><q xml:space='preserve'> <r/> </q></p>",
          "<p xml:space='preserve'> <q xml:space='default'> <r/> </q> </p>"
              + "|<p xml:space='preserve'> <q xml:space='default'><r/></q> </p>",
          "<!-- --><p> <!-- --> </p>|<!-- --><p><!-- --></p>"})
  @Verifies("JAPI-318")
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
  @Verifies("JAPI-318")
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
  @Verifies("JAPI-318")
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
      "xn:load('db','r','$',{'ignoreExternalDefinitions':'true'})",
      "xn:replace-resource-from('db','other','$',{'ignoreExternalDefinitions':()})",
      "xn:import('db','other','$',{'ignoreExternalDefinitions':1})",
      "xn:store('db','r',<a/>,{'ignoreExternalDefinitions':true()})",
      // a member the function does not have
      "xn:store('db','r',<a/>,{'dropWhitespaceOnlyText':true()})",
      "xn:replace-resource-from('db','other','$',{'hashType':'NONE'})",
      "xn:import('db','other','$',{'commitMessage':'m'})",
      // another kind of argument
      "xn:import('db','other','$','dropWhitespaceOnlyText')", "xn:replace-resource-from('db','other','$',true())",
      "xn:replace-resource-from('db','other','$',{},xs:dateTime('2024-01-01T00:00:00Z'))"})
  @Verifies("JAPI-318")
  void anInvalidOptionIsRefusedBeforeAnythingIsTouched(final String query) {
    run(OTHER);
    // The source does not exist, so a call that had opened it would fail for that reason.
    final QueryException refused =
        assertThrows(QueryException.class, () -> run(query.replace("$", directory.resolve("absent").toString())));
    assertTrue(Stream.of("dropWhitespaceOnlyText", "ignoreExternalDefinitions", "hashType", "commitMessage", "argument")
                     .anyMatch(String.valueOf(refused.getMessage())::contains),
        refused.getMessage());
    assertEquals(XmlContent.of("<o/>"), stored("db", "other"));
    try (final var database = Databases.openXmlDatabase(directory.resolve("stores").resolve("db"))) {
      assertFalse(database.existsResource("r"));
    }
  }

  /** An import closes every parser it opens for its document, with the option as without. */
  @ParameterizedTest
  @ValueSource(strings = {"", ",{'dropWhitespaceOnlyText':true()}"})
  void anImportClosesTheParsersItOpens(final String option) {
    run(OTHER);
    final AtomicInteger opened = new AtomicInteger();
    final AtomicInteger closed = new AtomicInteger();
    try (final MockedStatic<XmlShredder> shredder = mockStatic(XmlShredder.class, CALLS_REAL_METHODS)) {
      shredder.when(() -> XmlShredder.createStringReader(anyString(), any())).thenAnswer(call -> {
        opened.incrementAndGet();
        return new EventReaderDelegate((XMLEventReader) call.callRealMethod()) {
          @Override
          public void close() throws XMLStreamException {
            closed.incrementAndGet();
            super.close();
          }
        };
      });
      run("xn:import('db','other','<o> <b/></o>'" + option + ")");
    }
    assertTrue(opened.get() > 0);
    assertEquals(opened.get(), closed.get());
  }

  /** The refusal of a member says which ones there are. */
  @ParameterizedTest
  @CsvSource(delimiter = '|', value = {
      "xn:import('db','other','$',{'x':1})|Unknown option x of xn:import: the options are dropWhitespaceOnlyText and ignoreExternalDefinitions",
      "xn:replace-resource-from('db','other','$',{'x':1})"
          + "|Unknown option x of xn:replace-resource-from: the options are dropWhitespaceOnlyText, ignoreExternalDefinitions, commitMessage and commitTimestamp"})
  void theRefusalOfAMemberNamesThePossibleOnes(final String query, final String message) {
    run(OTHER);
    final QueryException refused = assertThrows(QueryException.class, () -> run(query));
    assertTrue(causes(refused).contains(message), causes(refused));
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
  @Verifies("JAPI-319")
  void aDocumentIsWrittenWithItsContent(final String document) throws IOException {
    run("xn:load('db','r','" + source(document) + "')");
    assertEquals(XmlContent.of(document), XmlContent.of(result("xn:doc('db','r')", false)));
    assertEquals(XmlContent.of(document), XmlContent.of(serialized("xn:doc('db','r')")));
  }

  /**
   * Pretty printing ends a line as the platform does; the documents here have no line break of their
   * own.
   */
  private static String withLineFeeds(final String written) {
    return written.replace(System.lineSeparator(), "\n");
  }

  @ParameterizedTest
  @CsvSource(delimiter = '|', ignoreLeadingAndTrailingWhitespace = false,
      value = {"<p>see <b>x</b> of</p>|<p>see <b>x</b> of</p>\\n", "<p><b/><i/>a</p>|<p><b/><i/>a</p>\\n",
          "<p><!--a--><q>a<b><c/></b></q><q/><q><b/></q></p>"
              + "|<p>\\n  <!--a-->\\n  <q>a<b><c/></b></q>\\n  <q/>\\n  <q>\\n    <b/>\\n  </q>\\n</p>\\n",
          "<!--a--><p>a</p><?b c?>|<!--a-->\\n<p>a</p>\\n<?b c?>\\n"})
  @Verifies("JAPI-319")
  void prettyPrintingAddsNothingToASentence(final String document, final String expected) throws IOException {
    run("xn:load('db','r','" + source(document) + "')");
    assertEquals(expected.replace("\\n", "\n"), withLineFeeds(result("xn:doc('db','r')", true)));
  }

  /** A node a query builds is written by the same rule as a stored one. */
  @ParameterizedTest
  @CsvSource(delimiter = '|', ignoreLeadingAndTrailingWhitespace = false,
      value = {"<p>see <b>x</b> of</p>|<p>see <b>x</b> of</p>\\n",
          "<p><q/><q>a<b><c/></b></q><q><b/></q><q>d<b/></q></p>"
              + "|<p>\\n  <q/>\\n  <q>a<b><c/></b></q>\\n  <q>\\n    <b/>\\n  </q>\\n  <q>d<b/></q>\\n</p>\\n"})
  @Verifies("JAPI-319")
  void aBuiltNodeIsPrettyPrintedLikeAStoredOne(final String node, final String expected) throws IOException {
    run("xn:load('db','r','" + source(node) + "')");
    assertEquals(expected.replace("\\n", "\n"), withLineFeeds(result(node, true)));
    assertEquals(expected.replace("\\n", "\n"), withLineFeeds(result("xn:doc('db','r')", true)));
  }

  /** Nodes among other items, in both forms of the output. */
  @ParameterizedTest
  @CsvSource(delimiter = '|',
      value = {"1, 2, <a><!-- b --></a>, 3, <c/>, <d/>, 'e'|1 2<a><!-- b --></a>3<c/><d/>e",
          "<a/>, 'b', {'c':1}, <d/>|<a/>b {\"c\":1}<d/>",
          "{'n':1}, {'v':[1]}, <a/>, {'n':2}|{\"n\":1} {\"v\":[1]}<a/>{\"n\":2}", "()|''", "1|1",
          "<a b='&lt;&quot;'>&amp;</a>|<a b=\"&lt;&quot;\">&amp;</a>"})
  @Verifies("JAPI-319")
  void aSequenceOfNodesAndValuesIsWrittenInItsOrder(final String items, final String expected) {
    assertEquals(expected, result("(" + items + ")", false));
    assertEquals(expected.replaceAll("\\s", ""), result("(" + items + ")", true).replaceAll("\\s", ""));
  }

  /** Records that can be written in one piece are indented too when that is asked for. */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void recordsOfAnyKindFollowTheAskedForm(final boolean pretty) {
    final Sequence records = new ColumnarRecordSequence(new QNm[] {new QNm("n")}, new ColumnarRecordSequence.Column[] {
        ColumnarRecordSequence.longs(new long[] {1, 2}, new boolean[] {true, true})}, new int[] {1, 0});
    final StringWriter expected = new StringWriter();
    try (final StringSerializer reference = new StringSerializer(new PrintWriter(expected))) {
      reference.setFormat(pretty);
      reference.serialize(records);
    }
    final StringWriter text = new StringWriter();
    try (final SirixStringSerializer serializer = new SirixStringSerializer(new PrintWriter(text))) {
      serializer.setFormat(pretty);
      serializer.serialize(records);
    }
    assertEquals(expected.toString(), text.toString());
    assertEquals(pretty, text.toString().contains("\n"));
  }

  /** A record alone is handed to the output in one piece, as a sequence of them is. */
  @Test
  void oneRecordIsWrittenInOnePiece() {
    final Sequence records = new ColumnarRecordSequence(new QNm[] {new QNm("a"), new QNm("b"), new QNm("c")},
        new ColumnarRecordSequence.Column[] {ColumnarRecordSequence.longs(new long[] {1}, new boolean[] {true}),
            ColumnarRecordSequence.longs(new long[] {2}, new boolean[] {true}),
            ColumnarRecordSequence.longs(new long[] {3}, new boolean[] {true})},
        new int[] {0});
    final List<String> pieces = new ArrayList<>();
    final Writer output = new Writer() {
      @Override
      public void write(final char[] characters, final int offset, final int length) {
        pieces.add(new String(characters, offset, length));
      }

      @Override
      public void flush() {}

      @Override
      public void close() {}
    };
    try (final SirixStringSerializer serializer = new SirixStringSerializer(new PrintWriter(output))) {
      serializer.serialize(records.get(new Int32(1)));
    }
    assertEquals(List.of("{\"a\":1,\"b\":2,\"c\":3}"), pieces);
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
      // What the serializer does not flush would stay in the buffer.
      final SirixStringSerializer serializer =
          new SirixStringSerializer(new PrintWriter(new BufferedWriter(text, 1 << 20)));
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
