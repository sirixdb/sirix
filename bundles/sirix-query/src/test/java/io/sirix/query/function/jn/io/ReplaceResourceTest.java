package io.sirix.query.function.jn.io;

import io.brackit.query.Query;
import io.brackit.query.QueryException;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.RevisionInfo;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.exception.SirixIOException;
import io.sirix.query.json.JsonDBStore;
import io.sirix.query.ContentOnlyStore;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.function.jn.JNFun;
import io.sirix.query.json.BasicJsonDBStore;
import java.io.IOException;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.jupiter.api.io.TempDir;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.withSettings;
import static org.mockito.AdditionalAnswers.delegatesTo;

/**
 * {@code jn:replace-resource} and {@code jn:replace-resource-from}
 * (docs/STORE_LOAD_FUNCTIONS_SPEC.md, TXN-405): they replace one named resource with a fresh
 * history, atomically; they refuse an absent resource with {@code SIRIXDBF0007} and a resource a
 * session holds; and they leave every other resource alone.
 */
final class ReplaceResourceTest {

  @TempDir
  private Path directory;

  private Path sources;

  @BeforeEach
  void writeSources() throws IOException {
    sources = Files.createDirectories(directory.resolve("input"));
    Files.writeString(sources.resolve("replacement.json"), "{\"v\":\"from-source\"}");
  }

  /** A published replacement holds the new content under the old name, with a new history. */
  @Test
  void aReplacementPublishesANewHistoryUnderTheSameName() {
    withDatabase("replace", (chain, context, store) -> {
      run(chain, context, "jn:replace-resource('db','first','{\"v\":\"replaced\"}')");
      assertEquals(List.of("first", "other"), resources(store), "no resource is added or removed");
      assertEquals("{\"v\":\"replaced\"}", run(chain, context, "jn:doc('db','first')"));
      assertEquals(1, revisions(store, "first"), "the replaced history is discarded");
      assertEquals("{\"v\":\"other-2\"}", run(chain, context, "jn:doc('db','other')"), "the rest is untouched");
      assertEquals(2, revisions(store, "other"));
    });
  }

  /** The {@code -from} variant takes a source, as {@code jn:load} does. */
  @Test
  void aReplacementFromASourcePublishesThatDocument() {
    withDatabase("replace-from", (chain, context, store) -> {
      run(chain, context,
          "jn:replace-resource-from('db','first','" + sources.resolve("replacement.json").toUri() + "')");
      assertEquals("{\"v\":\"from-source\"}", run(chain, context, "jn:doc('db','first')"));
      assertEquals(1, revisions(store, "first"));
      assertEquals(List.of("first", "other"), resources(store));
    });
  }

  /** The options object reaches the published resource: it configures the new incarnation. */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aReplacementAppliesItsOptions(final boolean fromSource) {
    withDatabase("replace-options", (chain, context, store) -> {
      final String query = fromSource
          ? "jn:replace-resource-from('db','first','" + sources.resolve("replacement.json").toUri() + "',{"
              + "\"commitMessage\":\"swapped\"})"
          : "jn:replace-resource('db','first','{\"v\":\"replaced\"}',{\"commitMessage\":\"swapped\"})";
      run(chain, context, query);
      assertEquals(fromSource
          ? "{\"v\":\"from-source\"}"
          : "{\"v\":\"replaced\"}", run(chain, context, "jn:doc('db','first')"));
      try (final JsonResourceSession session = store.lookup("db").getDatabase().beginResourceSession("first")) {
        assertEquals(List.of("swapped"),
            session.getHistory().stream().map(RevisionInfo::getCommitMessage).flatMap(Optional::stream).toList(),
            "the options object must reach the write");
      }
    });
  }

  /** A replacement never creates: an absent resource is refused with SIRIXDBF0007, unchanged. */
  @Test
  void anAbsentResourceIsRefusedAndNothingIsWritten() {
    withDatabase("replace-absent", (chain, context, store) -> {
      final QueryException refused = assertThrows(QueryException.class,
          () -> run(chain, context, "jn:replace-resource('db','missing','{\"v\":\"replaced\"}')"));
      assertEquals(JNFun.ERR_RESOURCE_NOT_FOUND, refused.getCode(), refused.getMessage());
      assertEquals("SIRIXDBF0007", refused.getCode().getLocalName());
      assertEquals(List.of("first", "other"), resources(store), "nothing is created");

      final QueryException absentDatabase = assertThrows(QueryException.class,
          () -> run(chain, context, "jn:replace-resource('nodb','first','{\"v\":\"replaced\"}')"));
      assertEquals(JNFun.ERR_RESOURCE_NOT_FOUND, absentDatabase.getCode(), absentDatabase.getMessage());
    });
  }

  /**
   * The caller's own read does not block its replacement: the function releases the session its store
   * holds for the target first, as {@code jn:drop-resource} does before removing a resource. A
   * session another caller holds still refuses the replacement — that refusal is specified at the
   * engine level by {@code ResourceReplacementTest.replacementIsRefusedWhileASessionHoldsTheTarget}.
   */
  @Test
  void aReplacementAfterTheCallersOwnReadSucceeds() {
    withDatabase("replace-after-read", (chain, context, store) -> {
      assertEquals("{\"v\":\"first-2\"}", run(chain, context, "jn:doc('db','first')"), "read it first");
      run(chain, context, "jn:replace-resource('db','first','{\"v\":\"replaced\"}')");
      assertEquals("{\"v\":\"replaced\"}", run(chain, context, "jn:doc('db','first')"));
      assertEquals(1, revisions(store, "first"));
      assertEquals(List.of("first", "other"), resources(store));
    });
  }

  /** An unreadable source leaves the replaced resource alone: sources are acquired first. */
  @Test
  void anUnavailableSourceLeavesTheResourceUnchanged() {
    withDatabase("replace-bad-source", (chain, context, store) -> {
      final String query = "jn:replace-resource-from('db','first','" + sources.resolve("absent.json").toUri() + "')";
      assertThrows(QueryException.class, () -> run(chain, context, query));
      assertEquals("{\"v\":\"first-2\"}", run(chain, context, "jn:doc('db','first')"));
      assertEquals(2, revisions(store, "first"));
      assertEquals(List.of("first", "other"), resources(store));
    });
  }

  /**
   * The new incarnation is configured by this call's options, not by the configuration of the
   * resource it replaces: without options it takes the store's settings.
   */
  @Test
  void aReplacementWithoutOptionsTakesTheStoresSettingsNotTheReplacedResources() {
    withDatabase("replace-defaults", (chain, context, store) -> {
      run(chain, context, "jn:store('db','hashed','{\"v\":1}',{\"hashType\":\"ROLLING\"})");
      assertEquals(HashType.ROLLING, hashType(store, "hashed"), "the fixture must differ from the default");

      run(chain, context, "jn:replace-resource('db','hashed','{\"v\":2}')");
      assertEquals(ResourceConfiguration.DEFAULT_HASH_TYPE, hashType(store, "hashed"),
          "a replacement without options must not inherit the replaced resource's configuration");

      run(chain, context, "jn:replace-resource('db','hashed','{\"v\":3}',{\"hashType\":\"ROLLING\"})");
      assertEquals(HashType.ROLLING, hashType(store, "hashed"), "options must configure the new incarnation");
    });
  }

  /** A replacement of an absent resource is refused by the {@code -from} variant too. */
  @Test
  void theFromVariantRefusesAnAbsentResourceAndAnAbsentDatabase() {
    withDatabase("replace-from-absent", (chain, context, store) -> {
      final String source = sources.resolve("absent.json").toUri().toString();
      final QueryException absentResource = assertThrows(QueryException.class,
          () -> run(chain, context, "jn:replace-resource-from('db','missing','" + source + "')"));
      assertEquals(JNFun.ERR_RESOURCE_NOT_FOUND, absentResource.getCode(), absentResource.getMessage());
      final QueryException absentDatabase = assertThrows(QueryException.class,
          () -> run(chain, context, "jn:replace-resource-from('nodb','first','" + source + "')"));
      assertEquals(JNFun.ERR_RESOURCE_NOT_FOUND, absentDatabase.getCode(), absentDatabase.getMessage());
      assertEquals(List.of("first", "other"), resources(store));
    });
  }

  /** The functions are declared {@code json-item()?} and publish without returning a document. */
  @Test
  void aReplacementReturnsTheEmptySequence() {
    withDatabase("replace-result", (chain, context, store) -> {
      assertEquals("", run(chain, context, "jn:replace-resource('db','first','{\"v\":\"replaced\"}')"));
      assertEquals("", run(chain, context,
          "jn:replace-resource-from('db','first','" + sources.resolve("replacement.json").toUri() + "')"));
      assertEquals("{\"v\":\"from-source\"}", run(chain, context, "jn:doc('db','first')"));
    });
  }

  /** REST-210: -from consumes inline content in a content-only store, never a server URI. */
  @Test
  void aContentOnlyStoreReplacesFromInlineJson() {
    withDatabase("content-only", (ignoredChain, ignoredContext, store) -> {
      final JsonDBStore contentOnly = mock(JsonDBStore.class,
          withSettings().extraInterfaces(ContentOnlyStore.class).defaultAnswer(delegatesTo(store)));
      try (final SirixCompileChain chain = SirixCompileChain.createWithJsonStore(contentOnly);
          final SirixQueryContext context = SirixQueryContext.createWithJsonStore(contentOnly)) {
        run(chain, context, "jn:replace-resource-from('db','first','{\"v\":\"inline\"}')");
        assertEquals("{\"v\":\"inline\"}", run(chain, context, "jn:doc('db','first')"));
        assertEquals(1, revisions(store, "first"));
      }
    });
  }

  /** Invalid content is refused before the replaced resource is touched. */
  @Test
  void invalidContentLeavesTheResourceUnchanged() {
    withDatabase("replace-bad-content", (chain, context, store) -> {
      assertThrows(QueryException.class, () -> run(chain, context, "jn:replace-resource('db','first','{\"v\":')"));
      assertEquals("{\"v\":\"first-2\"}", run(chain, context, "jn:doc('db','first')"));
      assertEquals(2, revisions(store, "first"));
    });
  }

  @Test
  void malformedSourceLeavesTheOldHistoryIntact() throws IOException {
    Files.writeString(sources.resolve("malformed.json"), "{\"v\":");
    withDatabase("malformed-source", (chain, context, store) -> {
      assertThrows(QueryException.class, () -> run(chain, context,
          "jn:replace-resource-from('db','first','" + sources.resolve("malformed.json").toUri() + "')"));
      assertEquals("{\"v\":\"first-2\"}", run(chain, context, "jn:doc('db','first')"));
      assertEquals(2, revisions(store, "first"));
      assertEquals(List.of("first", "other"), resources(store));
    });
  }

  @Test
  void emptyResourcesCanBeReplacedAndDropped() {
    withDatabase("empty-targets", (chain, context, store) -> {
      run(chain, context, "jn:store('db','empty','')");
      run(chain, context, "jn:replace-resource('db','empty','{\"v\":1}')");
      assertEquals("{\"v\":1}", run(chain, context, "jn:doc('db','empty')"));
      run(chain, context, "jn:replace-resource('db','empty','')");
      run(chain, context,
          "jn:replace-resource-from('db','empty','" + sources.resolve("replacement.json").toUri() + "')");
      assertEquals("{\"v\":\"from-source\"}", run(chain, context, "jn:doc('db','empty')"));
      run(chain, context, "jn:replace-resource('db','empty','')");
      run(chain, context, "jn:drop-resource('db','empty')");
      assertEquals(List.of("first", "other"), resources(store));
    });
  }

  @ParameterizedTest
  @ValueSource(strings = {"inline", "empty", "source"})
  void storageFailureCannotPublishStaging(final String variant) {
    withDatabase("write-failure-" + variant, (chain, context, store) -> {
      final JsonDBStore failingStore = spy(store);
      store.lookup("db").setJsonDBStore(failingStore);
      doThrow(new SirixIOException("injected storage failure")).when(failingStore)
                                                               .beginImportTrx(any(JsonResourceSession.class));
      final String query = switch (variant) {
        case "inline" -> "jn:replace-resource('db','first','{\"v\":1}')";
        case "empty" -> "jn:replace-resource('db','first','')";
        case "source" -> "jn:replace-resource-from('db','first','" + sources.resolve("replacement.json").toUri() + "')";
        default -> throw new AssertionError(variant);
      };
      assertThrows(QueryException.class, () -> run(chain, context, query));
      store.lookup("db").setJsonDBStore(store);
      assertEquals("{\"v\":\"first-2\"}", run(chain, context, "jn:doc('db','first')"));
      assertEquals(2, revisions(store, "first"));
      assertEquals(List.of("first", "other"), resources(store));
    });
  }

  @Test
  void inMemoryOptionsCannotPublishAReplacement() {
    withDatabase("ram-options", (chain, context, store) -> {
      assertThrows(QueryException.class,
          () -> run(chain, context, "jn:replace-resource('db','first','{\"v\":1}',{\"storageType\":\"IN_MEMORY\"})"));
      assertEquals("{\"v\":\"first-2\"}", run(chain, context, "jn:doc('db','first')"));
      assertEquals(2, revisions(store, "first"));
    });
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void synchronousImportCheckpointsDoNotSplitReplacementHistory(final boolean fromSource) throws IOException {
    final Path source = Files.writeString(sources.resolve("whole.json"), "[1,2,3]");
    try (
        final BasicJsonDBStore store = BasicJsonDBStore.newBuilder()
                                                       .location(directory.resolve("checkpointed"))
                                                       .numberOfNodesBeforeAutoCommit(2)
                                                       .useAsyncFlushForImports(false)
                                                       .build();
        final SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store);
        final SirixQueryContext context = SirixQueryContext.createWithJsonStore(store)) {
      run(chain, context, "jn:store('db','r','[0,0,0]')");
      assertTrue(revisions(store, "r") > 1, "the configured create checkpoints must be active");
      final String query = fromSource
          ? "jn:replace-resource-from('db','r','" + source.toUri() + "')"
          : "jn:replace-resource('db','r','[1,2,3]')";
      run(chain, context, query);
      assertEquals(1, revisions(store, "r"));
      assertEquals("[1,2,3]", run(chain, context, "jn:doc('db','r',1)"));
      assertEquals(List.of("r"), resources(store));
    }
  }

  private interface Body {
    void run(SirixCompileChain chain, SirixQueryContext context, BasicJsonDBStore store);
  }

  /** Database {@code db}: {@code first} and {@code other}, each with two revisions. */
  private void withDatabase(final String name, final Body body) {
    try (final BasicJsonDBStore store = BasicJsonDBStore.newBuilder().location(directory.resolve(name)).build();
        final SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store);
        final SirixQueryContext context = SirixQueryContext.createWithJsonStore(store)) {
      run(chain, context, "jn:store('db','first','{\"v\":\"first-1\"}')");
      run(chain, context, "jn:store('db','other','{\"v\":\"other-1\"}')");
      run(chain, context, "replace json value of jn:doc('db','first').v with 'first-2'");
      run(chain, context, "replace json value of jn:doc('db','other').v with 'other-2'");
      body.run(chain, context, store);
    }
  }

  private static List<String> resources(final BasicJsonDBStore store) {
    return store.lookup("db")
                .getDatabase()
                .listResources()
                .stream()
                .map(path -> path.getFileName().toString())
                .sorted()
                .toList();
  }

  private static HashType hashType(final BasicJsonDBStore store, final String resource) {
    try (final JsonResourceSession session = store.lookup("db").getDatabase().beginResourceSession(resource)) {
      return session.getResourceConfig().hashType;
    }
  }

  private static int revisions(final BasicJsonDBStore store, final String resource) {
    try (final JsonResourceSession session = store.lookup("db").getDatabase().beginResourceSession(resource)) {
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
