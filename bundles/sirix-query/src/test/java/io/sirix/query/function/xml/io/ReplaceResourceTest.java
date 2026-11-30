package io.sirix.query.function.xml.io;

import io.brackit.query.Query;
import io.brackit.query.QueryException;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.api.Database;
import io.sirix.access.Databases;
import io.sirix.access.User;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.ContentOnlyStore;
import io.sirix.query.node.XmlDBStore;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.function.xml.XMLFun;
import io.sirix.query.node.BasicXmlDBStore;
import java.io.IOException;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.api.io.TempDir;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.withSettings;

/**
 * {@code xn:replace-resource} and {@code xn:replace-resource-from}
 * (docs/STORE_LOAD_FUNCTIONS_SPEC.md, TXN-405): the XML functions carry the same contract as their
 * JSON counterparts, so XML is not left behind.
 */
final class ReplaceResourceTest {

  @TempDir
  private Path directory;

  private Path sources;

  @BeforeEach
  void writeSources() throws IOException {
    sources = Files.createDirectories(directory.resolve("input"));
    Files.writeString(sources.resolve("replacement.xml"), "<v>from-source</v>");
  }

  @Test
  void aReplacementPublishesANewHistoryUnderTheSameName() {
    withDatabase("replace", (chain, context, store) -> {
      run(chain, context, "xn:replace-resource('db','first',<v>replaced</v>)");
      assertEquals(List.of("first", "other"), resources(store), "no resource is added or removed");
      assertTrue(run(chain, context, "xn:doc('db','first')").contains("replaced"));
      assertEquals(1, revisions(store, "first"), "the replaced history is discarded");
      assertTrue(run(chain, context, "xn:doc('db','other')").contains("other-2"), "the rest is untouched");
      assertEquals(2, revisions(store, "other"));
    });
  }

  @Test
  void aReplacementFromASourcePublishesThatDocument() {
    withDatabase("replace-from", (chain, context, store) -> {
      run(chain, context,
          "xn:replace-resource-from('db','first','" + sources.resolve("replacement.xml").toUri() + "')");
      assertTrue(run(chain, context, "xn:doc('db','first')").contains("from-source"));
      assertEquals(1, revisions(store, "first"));
      assertEquals(List.of("first", "other"), resources(store));
    });
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void theCommitMessageAndTimestampReachThePublishedResource(final boolean fromSource) {
    withDatabase("replace-message", (chain, context, store) -> {
      final String call = fromSource
          ? "xn:replace-resource-from('db','first','" + sources.resolve("replacement.xml").toUri() + "'"
          : "xn:replace-resource('db','first',<v>replaced</v>";
      run(chain, context, call + ",'swapped')");
      try (final XmlResourceSession session = store.lookup("db").getDatabase().beginResourceSession("first")) {
        assertEquals(List.of("swapped"),
            session.getHistory().stream().map(revision -> revision.getCommitMessage().orElse("")).toList());
      }

      run(chain, context, call + ",'stamped',xs:dateTime('2024-01-01T00:00:00Z'))");
      try (final XmlResourceSession session = store.lookup("db").getDatabase().beginResourceSession("first")) {
        assertEquals(List.of("stamped"),
            session.getHistory().stream().map(revision -> revision.getCommitMessage().orElse("")).toList());
        assertEquals(Instant.parse("2024-01-01T00:00:00Z"), session.getHistory().getFirst().getRevisionTimestamp(),
            "the fifth argument is the commit timestamp of the published revision");
      }
    });
  }

  @Test
  void anAbsentResourceIsRefusedAndNothingIsWritten() {
    withDatabase("replace-absent", (chain, context, store) -> {
      final QueryException refused = assertThrows(QueryException.class,
          () -> run(chain, context, "xn:replace-resource('db','missing',<v>replaced</v>)"));
      assertEquals(XMLFun.ERR_RESOURCE_NOT_FOUND, refused.getCode(), refused.getMessage());
      assertEquals("SIRIXDBF0007", refused.getCode().getLocalName());
      assertEquals(List.of("first", "other"), resources(store));
    });
  }

  /** The caller's own read does not block its replacement, as in the JSON family. */
  @Test
  void aReplacementAfterTheCallersOwnReadSucceeds() {
    withDatabase("replace-after-read", (chain, context, store) -> {
      assertTrue(run(chain, context, "xn:doc('db','first')").contains("first-2"), "read it first");
      run(chain, context, "xn:replace-resource('db','first',<v>replaced</v>)");
      assertTrue(run(chain, context, "xn:doc('db','first')").contains("replaced"));
      assertEquals(1, revisions(store, "first"));
      assertEquals(List.of("first", "other"), resources(store));
    });
  }

  /** An absent database, and an absent resource for the {@code -from} variant. */
  @Test
  void anAbsentDatabaseAndTheFromVariantAreRefused() {
    withDatabase("replace-absent-db", (chain, context, store) -> {
      final QueryException absentDatabase = assertThrows(QueryException.class,
          () -> run(chain, context, "xn:replace-resource('nodb','first',<v>replaced</v>)"));
      assertEquals(XMLFun.ERR_RESOURCE_NOT_FOUND, absentDatabase.getCode(), absentDatabase.getMessage());
      final String source = sources.resolve("absent.xml").toUri().toString();
      final QueryException absentResource = assertThrows(QueryException.class,
          () -> run(chain, context, "xn:replace-resource-from('db','missing','" + source + "')"));
      assertEquals(XMLFun.ERR_RESOURCE_NOT_FOUND, absentResource.getCode(), absentResource.getMessage());
      assertEquals(List.of("first", "other"), resources(store));
    });
  }

  /** Malformed content leaves the replaced resource as it was. */
  @Test
  void malformedContentLeavesTheResourceUnchanged() throws IOException {
    Files.writeString(sources.resolve("broken.xml"), "<broken");
    withDatabase("replace-broken", (chain, context, store) -> {
      final String query = "xn:replace-resource-from('db','first','" + sources.resolve("broken.xml").toUri() + "')";
      assertThrows(QueryException.class, () -> run(chain, context, query));
      assertTrue(run(chain, context, "xn:doc('db','first')").contains("first-2"));
      assertEquals(2, revisions(store, "first"));
      assertEquals(List.of("first", "other"), resources(store));
    });
  }

  @Test
  void anUnavailableSourceLeavesTheResourceUnchanged() {
    withDatabase("replace-bad-source", (chain, context, store) -> {
      final String query = "xn:replace-resource-from('db','first','" + sources.resolve("absent.xml").toUri() + "')";
      assertThrows(QueryException.class, () -> run(chain, context, query));
      assertTrue(run(chain, context, "xn:doc('db','first')").contains("first-2"));
      assertEquals(2, revisions(store, "first"));
      assertEquals(List.of("first", "other"), resources(store));
    });
  }

  @ParameterizedTest
  @CsvSource({"false,first,first", "true,first,first", "false,first,./first", "true,first,./first",
      "false,./first,first", "true,./first,first"})
  void replacementInvalidatesBothHistoricalReaderCaches(final boolean fromSource, final String readName,
      final String mutationName) {
    withDatabase("cached-replace-" + fromSource, (chain, context, store) -> {
      final Instant future = Instant.parse("2100-01-01T00:00:00Z");
      assertEquals("first-1", store.lookup("db").getDocument(readName, 1).getValue().stringValue());
      assertEquals("first-2", store.lookup("db").getDocument(readName, future).getValue().stringValue());
      final String query = fromSource
          ? "xn:replace-resource-from('db','" + mutationName + "','" + sources.resolve("replacement.xml").toUri() + "')"
          : "xn:replace-resource('db','" + mutationName + "',<v>replaced</v>)";
      run(chain, context, query);
      final String expected = fromSource
          ? "from-source"
          : "replaced";
      assertEquals(expected, store.lookup("db").getDocument(readName, 1).getValue().stringValue());
      assertEquals(expected, store.lookup("db").getDocument(readName, future).getValue().stringValue());
      assertEquals(1, revisions(store, "first"));
    });
  }

  /**
   * TXN-405: releasing the replaced resource must preserve other resources and their cached readers.
   */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void replacementPreservesOtherHistoricalReaders(final boolean fromSource) {
    withDatabase("cached-other-" + fromSource, (chain, context, store) -> {
      final var collection = store.lookup("db");
      final Instant future = Instant.parse("2100-01-01T00:00:00Z");
      final var revision = collection.getDocument("other", 1);
      final var timestamp = collection.getDocument("other", future);
      final XmlResourceSession session = collection.getDatabase().beginResourceSession("other");
      final int readers = session.activeTrxCount();
      final String query = fromSource
          ? "xn:replace-resource-from('db','first','" + sources.resolve("replacement.xml").toUri() + "')"
          : "xn:replace-resource('db','first',<v>replaced</v>)";
      run(chain, context, query);
      assertEquals("other-1", revision.getValue().stringValue());
      assertEquals("other-2", timestamp.getValue().stringValue());
      assertEquals("other-1", collection.getDocument("other", 1).getValue().stringValue());
      assertEquals("other-2", collection.getDocument("other", future).getValue().stringValue());
      assertEquals(readers, session.activeTrxCount(), "an unrelated replacement must preserve cached reads");
    });
  }

  @ParameterizedTest
  @CsvSource({"replace-resource,first,first", "replace-resource-from,first,first", "drop-resource,first,first",
      "replace-resource,first,./first", "replace-resource-from,first,./first", "drop-resource,first,./first",
      "replace-resource,./first,first", "replace-resource-from,./first,first", "drop-resource,./first,first"})
  void aRefusedMutationLeavesHistoricalReadsUsable(final String operation, final String readName,
      final String mutationName) {
    withDatabase("cached-refusal-" + operation, (chain, context, store) -> {
      final Instant future = Instant.parse("2100-01-01T00:00:00Z");
      assertEquals("first-1", store.lookup("db").getDocument(readName, 1).getValue().stringValue());
      assertEquals("first-2", store.lookup("db").getDocument(readName, future).getValue().stringValue());
      final Path databasePath = store.lookup("db").getDatabase().getDatabaseConfig().getDatabaseFile();
      try (
          Database<XmlResourceSession> other =
              Databases.openXmlDatabase(databasePath, new User("other", UUID.randomUUID()));
          XmlResourceSession held = other.beginResourceSession("first")) {
        final String query = switch (operation) {
          case "replace-resource" -> "xn:replace-resource('db','" + mutationName + "',<v>replaced</v>)";
          case "replace-resource-from" -> "xn:replace-resource-from('db','" + mutationName + "','"
              + sources.resolve("replacement.xml").toUri() + "')";
          case "drop-resource" -> "xn:drop-resource('db','" + mutationName + "')";
          default -> throw new AssertionError(operation);
        };
        assertThrows(RuntimeException.class, () -> run(chain, context, query));
        assertEquals("first-1", store.lookup("db").getDocument(readName, 1).getValue().stringValue());
        assertEquals("first-2", store.lookup("db").getDocument(readName, future).getValue().stringValue());
        assertEquals(2, revisions(store, "first"));
        assertEquals(2, held.getMostRecentRevisionNumber());
      }
    });
  }

  @Test
  void aFailedHistoricalOpenDoesNotLeaveClosedReadersCached() {
    withDatabase("cached-invalid-revision", (chain, context, store) -> {
      final Instant future = Instant.parse("2100-01-01T00:00:00Z");
      assertEquals("first-1", store.lookup("db").getDocument("first", 1).getValue().stringValue());
      assertEquals("first-2", store.lookup("db").getDocument("./first", future).getValue().stringValue());
      assertThrows(RuntimeException.class, () -> store.lookup("db").getDocument("./first", 999));
      assertEquals("first-1", store.lookup("db").getDocument("./first", 1).getValue().stringValue());
      assertEquals("first-2", store.lookup("db").getDocument("first", future).getValue().stringValue());
    });
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void contentOnlyStoresKeepTheFunctionInputTypes(final boolean fromSource) {
    withDatabase("content-only-" + fromSource, (ignoredChain, ignoredContext, store) -> {
      final XmlDBStore contentOnly = mock(XmlDBStore.class,
          withSettings().extraInterfaces(ContentOnlyStore.class).defaultAnswer(delegatesTo(store)));
      try (final SirixCompileChain chain = SirixCompileChain.createWithNodeStore(contentOnly);
          final SirixQueryContext context = SirixQueryContext.createWithNodeStore(contentOnly)) {
        final String query = fromSource
            ? "xn:replace-resource-from('db','first','<v>inline</v>')"
            : "xn:replace-resource('db','first',<v>node</v>)";
        run(chain, context, query);
        assertEquals(fromSource
            ? "inline"
            : "node", store.lookup("db").getDocument("first", 1).getValue().stringValue());
        assertEquals(1, revisions(store, "first"));
        assertEquals(List.of("first", "other"), resources(store));
      }
    });
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void synchronousImportCheckpointsDoNotSplitReplacementHistory(final boolean fromSource) throws IOException {
    final String document = "<root><v>1</v><v>2</v><v>3</v></root>";
    final Path source = Files.writeString(sources.resolve("whole.xml"), document);
    try (
        final BasicXmlDBStore store = BasicXmlDBStore.newBuilder()
                                                     .location(directory.resolve("checkpointed"))
                                                     .numberOfNodesBeforeAutoCommit(2)
                                                     .build();
        final SirixCompileChain chain = SirixCompileChain.createWithNodeStore(store);
        final SirixQueryContext context = SirixQueryContext.createWithNodeStore(store)) {
      run(chain, context, "xn:store('db','r'," + document + ")");
      assertTrue(revisions(store, "r") > 1, "the configured create checkpoints must be active");
      final String query = fromSource
          ? "xn:replace-resource-from('db','r','" + source.toUri() + "')"
          : "xn:replace-resource('db','r'," + document + ")";
      run(chain, context, query);
      assertEquals(1, revisions(store, "r"));
      assertEquals("3", run(chain, context, "count(xn:doc('db','r',1)/root/v)"));
      final String stored = run(chain, context, "xn:doc('db','r',1)");
      for (final String element : List.of("<v>1</v>", "<v>2</v>", "<v>3</v>")) {
        assertTrue(stored.contains(element), stored);
      }
      assertEquals(List.of("r"), resources(store));
    }
  }

  private interface Body {
    void run(SirixCompileChain chain, SirixQueryContext context, BasicXmlDBStore store);
  }

  /** Database {@code db}: {@code first} and {@code other}, each with two revisions. */
  private void withDatabase(final String name, final Body body) {
    try (final BasicXmlDBStore store = BasicXmlDBStore.newBuilder().location(directory.resolve(name)).build();
        final SirixCompileChain chain = SirixCompileChain.createWithNodeStore(store);
        final SirixQueryContext context = SirixQueryContext.createWithNodeStore(store)) {
      run(chain, context, "xn:store('db','first',<v>first-1</v>)");
      run(chain, context, "xn:store('db','other',<v>other-1</v>)");
      run(chain, context, "replace value of node xn:doc('db','first')/v/text() with 'first-2'");
      run(chain, context, "replace value of node xn:doc('db','other')/v/text() with 'other-2'");
      body.run(chain, context, store);
    }
  }

  private static List<String> resources(final BasicXmlDBStore store) {
    return store.lookup("db")
                .getDatabase()
                .listResources()
                .stream()
                .map(path -> path.getFileName().toString())
                .sorted()
                .toList();
  }

  private static int revisions(final BasicXmlDBStore store, final String resource) {
    try (final XmlResourceSession session = store.lookup("db").getDatabase().beginResourceSession(resource)) {
      return session.getMostRecentRevisionNumber();
    }
  }

  private static String run(final SirixCompileChain chain, final SirixQueryContext context, final String query) {
    final StringWriter out = new StringWriter();
    try (final PrintWriter writer = new PrintWriter(out)) {
      new Query(chain, query).serialize(context, writer);
    }
    return out.toString();
  }
}
