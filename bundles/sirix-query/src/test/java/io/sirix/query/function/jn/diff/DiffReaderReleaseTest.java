package io.sirix.query.function.jn.diff;

import io.brackit.query.Query;
import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.Sequence;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AbstractResourceSession;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.spec.Verifies;
import java.io.ByteArrayOutputStream;
import java.io.PrintWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * QRY-803 and issue 1650: {@code jn:diff} leaves the resource session with exactly the transactions
 * and storage readers it had before the call, on either route and when it refuses, and a document
 * read before the call stays readable.
 */
final class DiffReaderReleaseTest {

  /** More than one call, so a leak shows as growth and not as a constant offset. */
  private static final int CALLS = 3;

  @TempDir
  Path directory;

  @ParameterizedTest(name = "{0}")
  @CsvSource(delimiter = '|', value = {"stored diff of consecutive revisions | jn:diff('db','r',1,2) | false",
      "stored diff of a later pair | jn:diff('db','r',2,3) | false", "computed diff | jn:diff('db','r',1,3) | false",
      "computed diff of a subtree | jn:diff('db','r',1,3,1,1) | false",
      "refused: revision above the head | jn:diff('db','r',1,99) | true",
      "refused: reversed revisions | jn:diff('db','r',3,1) | true"})
  @Verifies("QRY-803")
  void aCallLeavesTheSessionsTransactionsAsItFoundThem(final String name, final String diff, final boolean refused)
      throws Exception {
    try (final BasicJsonDBStore store = BasicJsonDBStore.newBuilder().location(directory).storeDeweyIds(true).build();
        final SirixQueryContext ctx = SirixQueryContext.createWithJsonStore(store);
        final SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store)) {
      run(ctx, chain, "jn:store('db','r','{\"x\":[1,2]}')");
      run(ctx, chain, "append json 3 into jn:doc('db','r').x");
      run(ctx, chain, "append json 4 into jn:doc('db','r').x");

      final JsonResourceSession session = store.lookup("db").getDatabase().beginResourceSession("r");
      // The stored route reads the sidecar the commit wrote; without it every row is the computed one.
      final Path sidecars = session.getResourceConfig()
                                   .getResource()
                                   .resolve(ResourceConfiguration.ResourcePaths.UPDATE_OPERATIONS.getPath());
      assertTrue(Files.exists(sidecars.resolve("diffFromRev1toRev2.json")), "stored diff 1 to 2");
      assertTrue(Files.exists(sidecars.resolve("diffFromRev2toRev3.json")), "stored diff 2 to 3");

      // A document an earlier expression read is not the call's to close.
      final Sequence document = new Query(chain, "jn:doc('db','r')").execute(ctx);
      ctx.bind(new QNm("d"), document);
      final String earlier = "declare variable $d external; jn:size($d.x)";
      assertEquals("4", run(ctx, chain, earlier));

      final int transactions = session.activeTrxCount();
      final int storageReaders = ((AbstractResourceSession<?, ?>) session).activeStorageEngineReaderCount();
      for (int call = 0; call < CALLS; call++) {
        if (refused) {
          assertThrows(RuntimeException.class, () -> run(ctx, chain, diff));
        } else {
          assertTrue(run(ctx, chain, diff).contains("\"diffs\""), name);
        }
      }

      assertEquals(transactions, session.activeTrxCount(), "open node transactions after " + CALLS + " calls");
      assertEquals(storageReaders, ((AbstractResourceSession<?, ?>) session).activeStorageEngineReaderCount(),
          "open storage readers after " + CALLS + " calls");
      assertEquals("4", run(ctx, chain, earlier), "the earlier document is still readable");
    }
  }

  private static String run(final SirixQueryContext ctx, final SirixCompileChain chain, final String query)
      throws Exception {
    try (final ByteArrayOutputStream out = new ByteArrayOutputStream();
        final PrintWriter writer = new PrintWriter(out, false, StandardCharsets.UTF_8)) {
      new Query(chain, query).serialize(ctx, writer);
      writer.flush();
      return out.toString(StandardCharsets.UTF_8).trim();
    }
  }
}
