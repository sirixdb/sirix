package io.sirix.query.function.xml.io;

import io.brackit.query.Query;
import io.brackit.query.QueryException;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.function.xml.XMLFun;
import io.sirix.query.node.BasicXmlDBStore;
import java.io.IOException;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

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

  @Test
  void theCommitMessageReachesThePublishedResource() {
    withDatabase("replace-message", (chain, context, store) -> {
      run(chain, context, "xn:replace-resource('db','first',<v>replaced</v>,'swapped')");
      try (final XmlResourceSession session = store.lookup("db").getDatabase().beginResourceSession("first")) {
        assertEquals(List.of("swapped"),
            session.getHistory().stream().map(revision -> revision.getCommitMessage().orElse("")).toList());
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

  @Test
  void anUnavailableSourceLeavesTheResourceUnchanged() {
    withDatabase("replace-bad-source", (chain, context, store) -> {
      assertThrows(QueryException.class, () -> run(chain, context,
          "xn:replace-resource-from('db','first','" + sources.resolve("absent.xml").toUri() + "')"));
      assertTrue(run(chain, context, "xn:doc('db','first')").contains("first-2"));
      assertEquals(2, revisions(store, "first"));
      assertEquals(List.of("first", "other"), resources(store));
    });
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
