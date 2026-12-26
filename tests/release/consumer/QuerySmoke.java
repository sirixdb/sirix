import io.brackit.query.Query;
import io.sirix.query.JsonDBSerializer;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.json.BasicJsonDBStore;
import java.nio.file.Path;

/**
 * The embedded round trip in JSONiq against the published sirix-query jar (spec: OPS-104). The
 * expected output is in ../smoke-jars.sh.
 */
public final class QuerySmoke {
  private static final String DOCUMENT = "jn:doc('shop','products'";

  public static void main(final String[] args) throws Exception {
    // The argument is the database, like for CoreSmoke; a store is the directory around databases.
    final Path location = Path.of(args[0]).getParent();
    run(location, "store", "jn:store('shop','products','[{\"id\":1,\"name\":\"keyboard\",\"price\":49.9},"
        + "{\"id\":2,\"name\":\"mouse\",\"price\":19.9}]')");
    run(location, "query", "for $p in " + DOCUMENT + ")[] where $p.price lt 30 return $p.name");
    run(location, "change",
        "insert json {\"id\":3,\"name\":\"monitor\",\"price\":199} into " + DOCUMENT + ") at position 0");
    run(location, "diff", "jn:diff('shop','products',1,2)");
    run(location, "revert", "sdb:commit(" + DOCUMENT + ",1),'undo')");
    for (int revision = 1; revision <= 3; revision++) {
      run(location, "reopen", DOCUMENT + "," + revision + ")");
    }
  }

  /** Runs one query in its own store, so that every step reads what the one before made durable. */
  private static void run(final Path location, final String step, final String query) throws Exception {
    final var result = new StringBuilder();
    try (final var store = BasicJsonDBStore.newBuilder().location(location).build();
        final var context = SirixQueryContext.createWithJsonStoreAndCommitStrategy(store,
            SirixQueryContext.CommitStrategy.AUTO);
        final var chain = SirixCompileChain.createWithJsonStore(store)) {
      new Query(chain, query).serialize(context, new JsonDBSerializer(result, false));
    }
    System.out.println(step + ": " + result);
  }
}
