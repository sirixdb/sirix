package io.sirix.query.function;

import io.brackit.query.Query;
import io.brackit.query.QueryException;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.query.MutationAuthorizer;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.SirixQueryContext.CommitStrategy;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.json.JsonDBStore;
import io.sirix.query.node.BasicXmlDBStore;
import io.sirix.query.node.XmlDBStore;
import java.io.IOException;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Objects;
import java.util.stream.Stream;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.withSettings;

/**
 * Authorization of the replace and drop functions
 * (docs/STORE_LOAD_FUNCTIONS_SPEC.md, "Authorization"): replacing discards a history, so it needs
 * CREATE, MODIFY and DELETE, all checked before anything is read or written; dropping needs DELETE.
 * A refusal leaves the resource, its revisions and the database's resource list as they were.
 *
 * <p>
 * The source a {@code -from} call names does not exist, which is how the order is observed: a call
 * that reached its source would fail on the missing file instead of on the refusal.
 * </p>
 */
final class ReplaceAndDropAuthorizationTest {

  @TempDir
  private Path directory;

  /** Each fixture gets its own location: one test builds the database several times. */
  private int fixtures;

  /** Each role the replacement needs, refused on its own, refuses the whole call. */
  @ParameterizedTest
  @ValueSource(strings = {"create", "write", "delete"})
  void aReplacementRefusedForOneMissingRoleChangesNothing(final String role) {
    final SecurityException refusal = new SecurityException(role + " refused");
    for (final String query : List.of("jn:replace-resource('db','first','{\"v\":\"replaced\"}')",
        "jn:replace-resource-from('db','first','" + absentSource() + "')")) {
      withJson((store, authorizer) -> {
        refuse(authorizer, role, refusal);
        final List<String> before = resourceDirectories();
        final String content = runPlain(store, "jn:doc('db','first')");
        assertRefusal(refusal, () -> run(store, authorizer, query), query);
        assertEquals(before, resourceDirectories(), query + " must stage nothing");
        assertEquals(content, runPlain(store, "jn:doc('db','first')"), query);
        assertEquals(2, jsonRevisions(store), query);
      });
      withXml((store, authorizer) -> {
        refuse(authorizer, role, refusal);
        final List<String> before = resourceDirectories();
        assertRefusal(refusal,
            () -> runXml(store, authorizer,
                query.replace("jn:", "xn:").replace("'{\"v\":\"replaced\"}'", "<v>replaced</v>")),
            query);
        assertEquals(before, resourceDirectories(), query + " must stage nothing");
        assertEquals(2, xmlRevisions(store), query);
      });
    }
  }

  /** With all three roles the replacement publishes, and every role was asked for. */
  @ParameterizedTest
  @ValueSource(strings = {"json", "xml"})
  void aReplacementWithEveryRolePublishesAndAsksForAllThree(final String model) {
    if ("json".equals(model)) {
      withJson((store, authorizer) -> {
        run(store, authorizer, "jn:replace-resource('db','first','{\"v\":\"replaced\"}')");
        assertEquals("{\"v\":\"replaced\"}", runPlain(store, "jn:doc('db','first')"));
        assertEquals(1, jsonRevisions(store));
        verify((MutationAuthorizer) authorizer).authorizeCreate("db", "first");
        verify((MutationAuthorizer) authorizer).authorizeWrite("db", "first");
        verify((MutationAuthorizer) authorizer).authorizeDelete("db");
      });
    } else {
      withXml((store, authorizer) -> {
        runXml(store, authorizer, "xn:replace-resource('db','first',<v>replaced</v>)");
        assertEquals(1, xmlRevisions(store));
        verify((MutationAuthorizer) authorizer).authorizeCreate("db", "first");
        verify((MutationAuthorizer) authorizer).authorizeWrite("db", "first");
        verify((MutationAuthorizer) authorizer).authorizeDelete("db");
      });
    }
  }

  /** A drop needs DELETE: without it nothing is removed. */
  @ParameterizedTest
  @ValueSource(strings = {"json", "xml"})
  void aDropWithoutDeleteRemovesNothing(final String model) {
    final SecurityException refusal = new SecurityException("delete refused");
    if ("json".equals(model)) {
      withJson((store, authorizer) -> {
        refuse(authorizer, "delete", refusal);
        assertRefusal(refusal, () -> run(store, authorizer, "jn:drop-resource('db','first')"),
            "jn:drop-resource");
        assertEquals(List.of("first", "other"), jsonResources(store));
        assertEquals(2, jsonRevisions(store));
      });
    } else {
      withXml((store, authorizer) -> {
        refuse(authorizer, "delete", refusal);
        assertRefusal(refusal, () -> runXml(store, authorizer, "xn:drop-resource('db','first')"),
            "xn:drop-resource");
        assertEquals(List.of("first", "other"), xmlResources(store));
        assertEquals(2, xmlRevisions(store));
      });
    }
  }

  /** With DELETE the drop removes exactly its resource. */
  @ParameterizedTest
  @ValueSource(strings = {"json", "xml"})
  void aDropWithDeleteRemovesOnlyItsResource(final String model) {
    if ("json".equals(model)) {
      withJson((store, authorizer) -> {
        run(store, authorizer, "jn:drop-resource('db','first')");
        assertEquals(List.of("other"), jsonResources(store));
        verify((MutationAuthorizer) authorizer).authorizeDelete("db");
      });
    } else {
      withXml((store, authorizer) -> {
        runXml(store, authorizer, "xn:drop-resource('db','first')");
        assertEquals(List.of("other"), xmlResources(store));
        verify((MutationAuthorizer) authorizer).authorizeDelete("db");
      });
    }
  }

  /**
   * The authorizer's refusal must reach the caller: a function may hand it on as it is or wrap it,
   * as long as it is in the chain. REST maps it by walking that chain, so either shape works there.
   */
  private static void assertRefusal(final SecurityException refusal, final Executable call,
      final String message) {
    final Throwable thrown = assertThrows(Throwable.class, call, message);
    final boolean carriesTheRefusal =
        Stream.iterate(thrown, Objects::nonNull, Throwable::getCause).anyMatch(failure -> failure == refusal);
    assertTrue(carriesTheRefusal, message + " must be refused by the authorizer, but threw: " + thrown);
  }

  private static void refuse(final Object authorizer, final String role, final SecurityException refusal) {
    final MutationAuthorizer mutations = (MutationAuthorizer) authorizer;
    switch (role) {
      case "create" -> doThrow(refusal).when(mutations).authorizeCreate(any(), any());
      case "write" -> doThrow(refusal).when(mutations).authorizeWrite(any(), any());
      case "delete" -> doThrow(refusal).when(mutations).authorizeDelete(any());
      default -> throw new IllegalArgumentException(role);
    }
  }

  private interface JsonBody {
    void run(BasicJsonDBStore store, XmlDBStore authorizer);
  }

  private interface XmlBody {
    void run(BasicXmlDBStore store, JsonDBStore authorizer);
  }

  /**
   * Database {@code db}: {@code first} with two revisions and {@code other} with one. The fixture
   * runs without the authorizer, so what the call under test asks for is all the mock records.
   */
  private void withJson(final JsonBody body) {
    location = directory.resolve("json-" + fixtures++);
    final XmlDBStore authorizer = mock(XmlDBStore.class, withSettings().extraInterfaces(MutationAuthorizer.class));
    try (final BasicJsonDBStore store = BasicJsonDBStore.newBuilder().location(jsonLocation()).build()) {
      runPlain(store, "jn:store('db','first','{\"v\":\"first-1\"}')");
      runPlain(store, "jn:store('db','other','{\"v\":\"other\"}')");
      runPlain(store, "replace json value of jn:doc('db','first').v with 'first-2'");
      body.run(store, authorizer);
    }
  }

  private void withXml(final XmlBody body) {
    location = directory.resolve("xml-" + fixtures++);
    final JsonDBStore authorizer = mock(JsonDBStore.class, withSettings().extraInterfaces(MutationAuthorizer.class));
    try (final BasicXmlDBStore store = BasicXmlDBStore.newBuilder().location(xmlLocation()).build()) {
      runPlainXml(store, "xn:store('db','first',<v>first-1</v>)");
      runPlainXml(store, "xn:store('db','other',<v>other</v>)");
      runPlainXml(store, "replace value of node xn:doc('db','first')/v/text() with 'first-2'");
      body.run(store, authorizer);
    }
  }

  /** The fixture and the read-backs: the real store alone, with no authorizer in the context. */
  private static String runPlain(final BasicJsonDBStore store, final String query) {
    try (final SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store);
        final SirixQueryContext context = SirixQueryContext.createWithJsonStore(store)) {
      return serialize(chain, context, query);
    }
  }

  private static String runPlainXml(final BasicXmlDBStore store, final String query) {
    try (final SirixCompileChain chain = SirixCompileChain.createWithNodeStore(store);
        final SirixQueryContext context = SirixQueryContext.createWithNodeStore(store)) {
      return serialize(chain, context, query);
    }
  }

  private static String serialize(final SirixCompileChain chain, final SirixQueryContext context,
      final String query) {
    final StringWriter out = new StringWriter();
    try (final PrintWriter writer = new PrintWriter(out)) {
      new Query(chain, query).serialize(context, writer);
    }
    return out.toString();
  }

  /** The call under test: the real store plus an authorizing store, as the REST context has. */
  private static String run(final BasicJsonDBStore store, final XmlDBStore authorizer, final String query) {
    try (final SirixCompileChain chain = SirixCompileChain.createWithNodeAndJsonStore(authorizer, store);
        final SirixQueryContext context = SirixQueryContext.createWithJsonStoreAndNodeStoreAndCommitStrategy(authorizer,
            store, CommitStrategy.AUTO)) {
      return serialize(chain, context, query);
    }
  }

  private static String runXml(final BasicXmlDBStore store, final JsonDBStore authorizer, final String query) {
    try (final SirixCompileChain chain = SirixCompileChain.createWithNodeAndJsonStore(store, authorizer);
        final SirixQueryContext context = SirixQueryContext.createWithJsonStoreAndNodeStoreAndCommitStrategy(store,
            authorizer, CommitStrategy.AUTO)) {
      return serialize(chain, context, query);
    }
  }

  private Path location;

  private Path jsonLocation() {
    return location;
  }

  private Path xmlLocation() {
    return location;
  }

  private String absentSource() {
    return directory.resolve("input").resolve("absent.json").toUri().toString();
  }

  /** Every directory under the database, so a staged leftover would show up as a new entry. */
  private List<String> resourceDirectories() {
    final Path data = location.resolve("db").resolve("resources");
    try (final Stream<Path> entries = Files.list(data)) {
      return entries.map(path -> path.getFileName().toString()).sorted().toList();
    } catch (final IOException e) {
      throw new AssertionError(e);
    }
  }

  private static List<String> jsonResources(final BasicJsonDBStore store) {
    return store.lookup("db")
                .getDatabase()
                .listResources()
                .stream()
                .map(path -> path.getFileName().toString())
                .sorted()
                .toList();
  }

  private static List<String> xmlResources(final BasicXmlDBStore store) {
    return store.lookup("db")
                .getDatabase()
                .listResources()
                .stream()
                .map(path -> path.getFileName().toString())
                .sorted()
                .toList();
  }

  private static int jsonRevisions(final BasicJsonDBStore store) {
    try (final JsonResourceSession session = store.lookup("db").getDatabase().beginResourceSession("first")) {
      return session.getMostRecentRevisionNumber();
    }
  }

  private static int xmlRevisions(final BasicXmlDBStore store) {
    try (final XmlResourceSession session = store.lookup("db").getDatabase().beginResourceSession("first")) {
      return session.getMostRecentRevisionNumber();
    }
  }
}
