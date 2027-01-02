package io.sirix.query;

import io.brackit.query.Query;
import io.brackit.query.node.parser.DocumentParser;
import io.sirix.query.node.BasicXmlDBStore;
import io.sirix.query.scan.XmlProjectionReader;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * QRY-912, item 2: an update finds its targets through a projection index and changes the nodes
 * that it changes without one. The next query reads the index of the new revision.
 */
@Verifies("QRY-912")
final class XmlProjectionUpdateQueryTest {

  private static final String RECORDS = """
      <rs><r id="1"><n>a</n><s>1</s></r><r id="2"><n>b</n><s>2</s></r><r id="3"><n>a</n><s>3</s></r></rs>""";

  @TempDir
  Path directory;

  private BasicXmlDBStore store;
  private SirixCompileChain chain;
  private SirixQueryContext ctx;

  @BeforeEach
  void load() {
    store = BasicXmlDBStore.newBuilder().location(directory).buildPathSummary(true).build();
    chain = SirixCompileChain.createWithNodeStore(store);
    ctx = SirixQueryContext.createWithNodeStore(store);
    store.create("indexed", "r", new DocumentParser(RECORDS));
    store.create("plain", "r", new DocumentParser(RECORDS));
    update(
        "let $doc := DOC let $index := xn:create-projection-index($doc, '/rs/r', ('/rs/r/@id', '/rs/r/n', '/rs/r/s'),"
            + " ('long', 'string', 'long')) return sdb:commit($doc)",
        "indexed");
  }

  @AfterEach
  void close() {
    ctx.close();
    chain.close();
    store.close();
  }

  @ParameterizedTest
  @ValueSource(strings = {"delete node DOC/rs/r[?@id = 2]", "for $r in DOC/rs/r where $r/@id = 2 return delete node $r",
      "replace value of node DOC/rs/r[?@id = 2]/s with \"20\"",
      "for $r in DOC/rs/r where $r/n = \"a\" return replace value of node $r/s with \"30\"",
      "for $r in DOC/rs/r where $r/s > 1 return insert node <q>1</q> into $r",
      "for $r in DOC/rs/r where $r/@id = 2 return rename node $r/n as \"m\""})
  void anUpdateChangesTheSameNodes(final String update) {
    update(update, "plain");
    final long before = XmlProjectionReader.servedCount();
    update(update, "indexed");
    assertTrue(XmlProjectionReader.servedCount() > before, "the targets were not read from the index");
    for (final String query : new String[] {"DOC", "count(DOC/rs/r[?s > 1])", "sum(DOC/rs/r/s)",
        "for $r in DOC/rs/r where $r/n = \"a\" return string($r/@id)"}) {
      assertEquals(answer(query, "plain"), answer(query, "indexed"), query);
    }
  }

  private void update(final String update, final String database) {
    new Query(chain, on(update, database)).evaluate(ctx);
  }

  private String answer(final String query, final String database) {
    final var out = new ByteArrayOutputStream();
    new Query(chain, on(query, database)).serialize(ctx, new PrintStream(out, true, StandardCharsets.UTF_8));
    return out.toString(StandardCharsets.UTF_8);
  }

  private static String on(final String query, final String database) {
    return query.replace("DOC", "xn:doc('" + database + "','r')");
  }
}
