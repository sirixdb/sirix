package io.sirix.query.function;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.brackit.query.Query;
import io.brackit.query.util.serialize.StringSerializer;
import io.sirix.access.ResourceAccessScope;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.node.BasicXmlDBStore;
import io.sirix.spec.Verifies;
import java.io.IOException;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * REST-226: a query under a policy that refuses server files opens none; an embedded one opens any.
 */
@Verifies("REST-226")
final class ServerFileAccessTest {

  @TempDir
  Path directory;

  private static final class Refused extends RuntimeException {
    private static final long serialVersionUID = 1L;
  }

  private static final class NoFiles implements ResourceAccessScope.Policy {
    @Override
    public void checkDatabase(final Path database, final boolean write) {}

    @Override
    public void checkResource(final Path database, final String resource, final boolean write) {}

    @Override
    public void checkWrite() {}

    @Override
    public void checkServerFile() {
      throw new Refused();
    }
  }

  private String run(final String query) {
    try (final BasicXmlDBStore nodes = BasicXmlDBStore.newBuilder().location(directory.resolve("data")).build();
        final BasicJsonDBStore items = BasicJsonDBStore.newBuilder().location(directory.resolve("data")).build();
        final SirixQueryContext context = SirixQueryContext.createWithJsonStoreAndNodeStoreAndCommitStrategy(nodes,
            items, SirixQueryContext.CommitStrategy.AUTO);
        final SirixCompileChain chain = SirixCompileChain.createWithNodeAndJsonStore(nodes, items)) {
      final StringWriter output = new StringWriter();
      try (final StringSerializer serializer = new StringSerializer(new PrintWriter(output))) {
        serializer.serialize(new Query(chain, query).execute(context));
      }
      return output.toString();
    }
  }

  private static boolean refused(final Throwable failure) {
    for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
      if (cause instanceof Refused) {
        return true;
      }
    }
    return false;
  }

  @Test
  void everyFunctionThatOpensAFileAsksThePolicyFirst() throws IOException {
    final Path source = Files.writeString(directory.resolve("source.xml"), "<source/>");
    final Path target = directory.resolve("target");
    for (final String query : List.of("io:read('%s')".formatted(source), "io:readline('%s')".formatted(source),
        "io:ls('%s')".formatted(directory), "io:ls('%s','.*')".formatted(directory),
        "io:write('%s','x')".formatted(target), "io:writeline('%s','x')".formatted(target),
        "xn:serialize(<a/>,false(),'%s')".formatted(target), "bit:mkdir('%s')".formatted(target),
        "bit:load('loaded','%s')".formatted(source), "bit:load('loaded','%s',false())".formatted(source),
        "bit:eval(\"io:write('%s','x')\")".formatted(target))) {
      final Throwable failure =
          assertThrows(RuntimeException.class, () -> ResourceAccessScope.where(new NoFiles()).run(() -> run(query)));
      assertTrue(refused(failure), () -> query + ": " + failure);
      assertFalse(Files.exists(target), query);
      assertFalse(Files.exists(directory.resolve("data/loaded")), query);
    }
    ResourceAccessScope.where(new NoFiles()).run(() -> assertEquals("<a/>", run("xn:serialize(<a/>,false(),())")));
  }

  @Test
  void anEmbeddedCallerOpensFilesAsBefore() throws IOException {
    final Path target = directory.resolve("target");
    assertEquals("1", run("io:write('%s','written')".formatted(target)));
    assertEquals("written", Files.readString(target));
    assertEquals("written", run("io:read('%s')".formatted(target)));
    assertEquals("true", run("bit:mkdir('%s')".formatted(directory.resolve("made"))));
    assertTrue(Files.isDirectory(directory.resolve("made")));
    final Path source = Files.writeString(directory.resolve("source.xml"), "<source/>");
    run("bit:load('loaded','%s')".formatted(source));
    assertTrue(Files.isDirectory(directory.resolve("data/loaded")));
  }
}
