package io.sirix.query.function.xml.io;

import com.sun.net.httpserver.HttpServer;
import io.brackit.query.Query;
import io.brackit.query.QueryException;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jdm.Stream;
import io.brackit.query.jdm.node.Node;
import io.brackit.query.node.parser.DocumentParser;
import io.brackit.query.node.parser.NodeSubtreeParser;
import io.brackit.query.node.stream.ArrayStream;
import io.sirix.access.Databases;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.query.ContentOnlyStore;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.SirixStringSerializer;
import io.sirix.query.node.BasicXmlDBStore;
import io.sirix.query.node.XmlDBStore;
import io.sirix.query.node.XmlDocumentParser;
import io.sirix.query.node.XmlNodeFactory;
import io.sirix.query.node.XmlStoreOptions;
import io.sirix.service.xml.content.XmlContent;
import io.sirix.service.xml.content.XmlContent.Refused;
import io.sirix.service.xml.shredder.XmlLoadOptions;
import io.sirix.spec.Verifies;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.xml.sax.InputSource;

import java.io.ByteArrayInputStream;
import java.io.File;
import java.io.IOException;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.withSettings;

/** JAPI-320 for the functions and the stores of the query module. */
@Verifies("JAPI-320")
final class XmlDocumentTypeQueryTest {

  @TempDir
  Path directory;

  private int stores;

  /** The ways a document comes in through the query module. */
  enum Way {
    LOAD, LOAD_BESIDE, REPLACE, IMPORT_FILE, IMPORT_TEXT, BIT_LOAD, BIT_PARSE, STORE, STORE_PARSER, STORE_BYTES, STORE_FILE, STORE_STREAM, ADD_PARSER, ADD_ALL
  }

  private List<String> stored(final Way way, final String document) throws IOException {
    return stored(way, document, XmlLoadOptions.DEFAULT);
  }

  /** The options, in the call or for the store; the two functions of the query library have none. */
  private List<String> stored(final Way way, final String document, final XmlLoadOptions options) throws IOException {
    final String option = options.equals(XmlLoadOptions.DEFAULT)
        ? ""
        : ",{'dropWhitespaceOnlyText':" + options.dropWhitespaceOnlyText() + "(),'ignoreExternalDefinitions':"
            + options.ignoreExternalDefinitions() + "()}";
    final XmlStoreOptions chosen = XmlStoreOptions.ofLoad(options);
    final Path stores = directory.resolve("stores" + this.stores++);
    final File file = Files.writeString(directory.resolve("source.xml"), document).toFile();
    final String source = file.toURI().toString();
    String resource = "r";
    try (final BasicXmlDBStore store = BasicXmlDBStore.newBuilder().location(stores).build()) {
      switch (way) {
        case LOAD -> run(store, "xn:load('db','r','" + source + "'" + option + ")");
        case LOAD_BESIDE -> {
          run(store, "xn:store('db','other',<o/>)");
          run(store, "xn:load('db','r','" + source + "'" + option + ")");
        }
        case REPLACE -> {
          run(store, "xn:store('db','r',<o/>)");
          run(store, "xn:replace-resource-from('db','r','" + source + "'" + option + ")");
        }
        case IMPORT_FILE -> {
          run(store, "xn:store('db','r',<o/>)");
          run(store, "xn:import('db','r','" + file + "'" + option + ")");
        }
        case IMPORT_TEXT -> {
          run(store, "xn:store('db','r',<o/>)");
          run(store, "xn:import('db','r'," + literal(document) + option + ")");
        }
        case BIT_LOAD -> {
          run(store, "bit:load('db','" + source + "')");
          resource = "resource1";
        }
        case BIT_PARSE -> run(store, "xn:store('db','r',bit:parse(" + literal(document) + "))");
        case STORE -> store.create("db", "r", new XmlDocumentParser(document, options));
        case STORE_PARSER -> store.create("db", "r", new DocumentParser(document), chosen);
        case STORE_BYTES -> store.create("db", "r", bytes(document), chosen);
        case STORE_FILE -> store.create("db", "r", new DocumentParser(file), chosen);
        case STORE_STREAM -> {
          store.create("db", new ArrayStream<>(new NodeSubtreeParser[] {new DocumentParser(document)}), chosen);
          resource = "resource1";
        }
        case ADD_PARSER -> {
          store.create("db", "other", new XmlDocumentParser("<o/>"));
          if (options.equals(XmlLoadOptions.DEFAULT)) {
            store.lookup("db").add("r", new DocumentParser(document));
          } else {
            store.lookup("db").importResource("r", new DocumentParser(document), chosen);
          }
        }
        case ADD_ALL -> {
          store.create("db", "other", new XmlDocumentParser("<o/>"));
          store.lookup("db").addAll(List.of(new DocumentParser(document)), chosen);
          resource = "resource2";
        }
      }
    }
    try (final var database = Databases.openXmlDatabase(stores.resolve("db"));
        final XmlResourceSession session = database.beginResourceSession(resource)) {
      return XmlContent.of(session);
    }
  }

  private static NodeSubtreeParser bytes(final String document) {
    final InputSource source = new InputSource(new ByteArrayInputStream(document.getBytes(StandardCharsets.UTF_16LE)));
    source.setEncoding("UTF-16LE");
    return new DocumentParser(source);
  }

  private static String literal(final String document) {
    return "'" + document.replace("&", "&amp;").replace("'", "''") + "'";
  }

  private static void run(final XmlDBStore store, final String query) {
    try (final SirixQueryContext context = SirixQueryContext.createWithNodeStore(store);
        final SirixCompileChain chain = SirixCompileChain.createWithNodeStore(store)) {
      final Sequence result = new Query(chain, query).execute(context);
      if (result != null) {
        new SirixStringSerializer(new PrintWriter(new StringWriter())).serialize(result);
      }
    }
  }

  @ParameterizedTest
  @EnumSource(Way.class)
  void theInternalSubsetDecidesTheContent(final Way way) throws IOException {
    assertEquals(XmlContent.DECLARED_ITEMS, stored(way, XmlContent.DECLARED));
  }

  /**
   * White space between elements is content; the option leaves it out, declared or not (JAPI-318).
   */
  @ParameterizedTest
  @EnumSource(value = Way.class, names = {"BIT_LOAD", "BIT_PARSE"}, mode = EnumSource.Mode.EXCLUDE)
  void theOptionCoversWhiteSpaceInDeclaredElementContent(final Way way) throws IOException {
    assertEquals(XmlContent.DECLARED_ITEMS_WITHOUT_WHITE_SPACE,
        stored(way, XmlContent.DECLARED, new XmlLoadOptions(true, false)));
  }

  /** Neither the file nor the server is asked, and the file's content is in no message. */
  @ParameterizedTest
  @EnumSource(Way.class)
  void whatIsNotSupportedIsRefusedByName(final Way way) throws IOException {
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
          if (way == Way.BIT_LOAD || way == Way.BIT_PARSE) {
            continue;
          }
          final XmlLoadOptions chosen = new XmlLoadOptions(false, true);
          final String loadable = refused.withoutDefinitions();
          if (loadable == null) {
            refuses(way, refused.document(), refused.stillNamed(), chosen);
          } else {
            assertEquals(XmlContent.of(loadable), stored(way, refused.document(), chosen));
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

  private static String messages(final Throwable failure) {
    final StringBuilder messages = new StringBuilder();
    for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
      messages.append(cause.getMessage()).append('\n');
    }
    return messages.toString();
  }

  /**
   * Namespace declarations are stored in the order of the document. The nodes of {@code bit:parse}
   * are in no store: the query library keeps the declarations of an element by prefix, and that is
   * the order a store gets from them. The order has no meaning in XML.
   */
  @ParameterizedTest
  @EnumSource(Way.class)
  void namespaceDeclarationsKeepTheirOrder(final Way way) throws IOException {
    stored(way, "<p xmlns:c='u:c' xmlns:a='u:a' xmlns:b='u:b'/>");
    final List<String> prefixes = new ArrayList<>();
    try (final var database = Databases.openXmlDatabase(directory.resolve("stores0").resolve("db"));
        final XmlResourceSession session = database.beginResourceSession(switch (way) {
          case BIT_LOAD, STORE_STREAM -> "resource1";
          case ADD_ALL -> "resource2";
          default -> "r";
        });
        final XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
      reader.moveToFirstChild();
      for (int i = 0; i < reader.getNamespaceCount(); i++) {
        reader.moveToNamespace(i);
        prefixes.add(reader.getName().getPrefix());
        reader.moveToParent();
      }
    }
    assertEquals(way == Way.BIT_PARSE
        ? List.of("a", "b", "c")
        : List.of("c", "a", "b"), prefixes);
  }

  /** A program asks the context for nodes that are in no store, alone or as a collection. */
  @Test
  void theNodesOfAProgramHaveTheSameContent() throws IOException {
    try (final BasicXmlDBStore store = BasicXmlDBStore.newBuilder().location(directory.resolve("empty")).build();
        final SirixQueryContext context = SirixQueryContext.createWithNodeStore(store)) {
      final XmlNodeFactory factory = new XmlNodeFactory();
      assertEquals(factory.getClass(), context.getNodeFactory().getClass());
      final String expected = written(factory.build(new XmlDocumentParser(XmlContent.DECLARED)));
      assertEquals(expected, written(factory.build(new DocumentParser(XmlContent.DECLARED))));
      assertEquals(expected, written(factory.collection("one", new DocumentParser(XmlContent.DECLARED)).getDocument()));
      final AtomicInteger closed = new AtomicInteger();
      final Iterator<String> documents = List.of(XmlContent.DECLARED, "<o/>").iterator();
      final var collection = factory.collection("two", new Stream<>() {
        @Override
        public @Nullable NodeSubtreeParser next() {
          return documents.hasNext()
              ? new DocumentParser(documents.next())
              : null;
        }

        @Override
        public void close() {
          closed.incrementAndGet();
        }
      });
      final List<String> written = new ArrayList<>();
      try (final var nodes = collection.getDocuments()) {
        for (Node<?> node = nodes.next(); node != null; node = nodes.next()) {
          written.add(written(node));
        }
      }
      assertEquals(List.of(expected, written(factory.build(new DocumentParser("<o/>")))), written);
      assertEquals(1, closed.get(), "closed");
    }
  }

  private static String written(final Node<?> node) {
    final StringWriter written = new StringWriter();
    new SirixStringSerializer(new PrintWriter(written)).serialize(node);
    return written.toString();
  }

  /**
   * A store of a server takes the text itself only: it says so, and says what is wrong with a text.
   */
  @Test
  void aStoreForContentOnlyRefusesATextByWhatItIs() throws IOException {
    final Path file = Files.writeString(directory.resolve("secret.xml"), "<treasure/>");
    try (final BasicXmlDBStore store = BasicXmlDBStore.newBuilder().location(directory.resolve("server")).build()) {
      run(store, "xn:store('db','r',<o/>)");
      final XmlDBStore server = mock(XmlDBStore.class,
          withSettings().extraInterfaces(ContentOnlyStore.class).defaultAnswer(delegatesTo(store)));
      assertTrue(refusedImport(server, file.toString()).contains("inline XML content"));
      assertTrue(refusedImport(server, " <p>&unknown;</p>").contains("unknown"));
      final String named = "<!DOCTYPE p SYSTEM 'p.dtd'><p> </p>";
      assertTrue(refusedImport(server, named).contains(XmlContent.OPTION));
      run(server, "xn:import('db','r'," + literal(named) + ",{'ignoreExternalDefinitions':true()})");
      try (final XmlResourceSession session = store.lookup("db").getDatabase().beginResourceSession("r")) {
        assertEquals(XmlContent.of("<p> </p>"), XmlContent.of(session));
      }
      run(server, "xn:import('db','r'," + literal(XmlContent.DECLARED) + ")");
      try (final XmlResourceSession session = store.lookup("db").getDatabase().beginResourceSession("r")) {
        assertEquals(XmlContent.DECLARED_ITEMS, XmlContent.of(session));
      }
    }
  }

  private static String refusedImport(final XmlDBStore store, final String text) {
    return String.valueOf(
        assertThrows(QueryException.class, () -> run(store, "xn:import('db','r'," + literal(text) + ")")).getMessage());
  }

  /** A source that only names a document has nothing to read. */
  @Test
  void aSourceWithoutContentIsRefused() {
    try (final BasicXmlDBStore store = BasicXmlDBStore.newBuilder().location(directory.resolve("empty")).build()) {
      final String messages = messages(assertThrows(RuntimeException.class,
          () -> store.create("db", "r", new DocumentParser(new InputSource("file:///no/such.xml")))));
      assertTrue(messages.contains("neither characters nor bytes"), messages);
    }
  }
}
