package io.sirix.query;

import io.brackit.query.Query;
import io.brackit.query.node.parser.DocumentParser;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.RevisionInfo;
import io.sirix.query.SirixQueryContext.CommitStrategy;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.node.BasicXmlDBStore;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** QRY-812: the automatic commit saves every resource a query changed. */
@Verifies("QRY-812")
final class AutomaticCommitTest {

  @TempDir
  Path directory;

  /** The resources are equal, so everything the engine counts per resource is equal too. */
  @Test
  void everyResourceHasOneRevisionWithTheMessageOfTheQuery() {
    try (final BasicJsonDBStore json = BasicJsonDBStore.newBuilder().location(directory).build();
        final BasicXmlDBStore xml = BasicXmlDBStore.newBuilder().location(directory).build();
        final SirixCompileChain chain = SirixCompileChain.createWithNodeAndJsonStore(xml, json);
        final SirixQueryContext context = SirixQueryContext.createWithJsonStoreAndNodeStoreAndCommitStrategy(xml, json,
            CommitStrategy.AUTO, "of the query", null)) {
      for (final String name : List.of("a", "b", "c")) {
        json.create(name, "r", "[1]");
        xml.create("x" + name, "r", new DocumentParser("<r/>"));
      }
      new Query(chain, """
          (insert json 2 into jn:doc('a','r'), insert json 3 into jn:doc('b','r'), insert json 4 into jn:doc('a','r'),
           insert json 5 into jn:doc('c','r'), insert node <n/> into xn:doc('xa','r')/r,
           insert node <n/> into xn:doc('xb','r')/r, insert node <n/> into xn:doc('xc','r')/r)""").execute(context);

      for (final String name : List.of("a", "b", "c")) {
        assertSavedOnce(json.lookup(name).getDatabase().beginResourceSession("r"));
        assertSavedOnce(xml.lookup("x" + name).getDatabase().beginResourceSession("r"));
      }
      final StringWriter out = new StringWriter();
      new Query(chain, "jn:doc('a','r')").serialize(context, new PrintWriter(out, true));
      assertEquals("[1,2,4]", out.toString());
    }
  }

  private static void assertSavedOnce(final ResourceSession<?, ? extends NodeTrx> session) {
    final String resource = session.getResourceConfig().getResource().toString();
    assertTrue(session.getNodeTrx().isEmpty(), resource);
    final List<RevisionInfo> history = session.getHistory();
    assertEquals(2, history.size(), resource);
    assertEquals("of the query", history.getFirst().getCommitMessage().orElse(null), resource);
  }
}
