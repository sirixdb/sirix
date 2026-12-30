package io.sirix.query;

import io.brackit.query.Query;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.io.fault.FaultyFileSystem;
import io.sirix.io.fault.FaultyFileSystem.Fault;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayOutputStream;
import java.io.PrintWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A commit whose diff file could not be written has committed ({@code spec: TXN-706} clause 6): a
 * later {@code jn:diff} over that revision answers what it answers for the same commit with its
 * file.
 */
@Verifies("TXN-706")
final class MissingDiffFileTest {

  private static final String DIFF_OF_REVISION_THREE = "jn:diff('db','r',2,3)";

  @TempDir
  Path directory;

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void aLaterDiffIsTheOneOfTheTwoRevisions(final boolean deweyIds) throws Exception {
    final Path stored = commits(directory.resolve("stored"), deweyIds, false);
    final Path missing = commits(directory.resolve("missing"), deweyIds, true);
    assertTrue(Files.exists(stored.resolve("diffFromRev2toRev3.json")));
    assertTrue(Files.exists(missing.resolve("diffFromRev1toRev2.json")));
    assertFalse(Files.exists(missing.resolve("diffFromRev2toRev3.json")));

    final String diff = diff(directory.resolve("missing"));
    assertTrue(diff.contains("\"new-revision\":3") && diff.contains("three"), diff);
    assertEquals(diff(directory.resolve("stored")), diff);
  }

  /** Three revisions; returns the directory of the diff files. */
  private static Path commits(final Path location, final boolean deweyIds, final boolean failing) {
    final FaultyFileSystem files = new FaultyFileSystem();
    try (final BasicJsonDBStore store =
        BasicJsonDBStore.newBuilder().location(location).storeDeweyIds(deweyIds).build()) {
      store.create("db", "r", "[{\"a\":1,\"b\":[true,null]},\"two\"]");
    }
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(files.path(location.resolve("db")));
        final JsonResourceSession session = database.beginResourceSession("r")) {
      files.arm(0, Fault.REFUSED);
      append(session, "[\"three\"]");
      final List<String> trace = files.trace();
      final String write = trace.stream().filter(line -> line.contains("WRITE diffFrom")).findFirst().orElseThrow();
      files.arm(failing
          ? trace.indexOf(write) + 1
          : 0, Fault.CUT_SHORT);
      append(session, "{\"three\":[1,{\"c\":null}]}");
      assertEquals(failing, files.fired() != null);
      assertEquals(3, session.getMostRecentRevisionNumber());
      return location.resolve("db")
                     .resolve("resources")
                     .resolve("r")
                     .resolve(ResourceConfiguration.ResourcePaths.UPDATE_OPERATIONS.getPath());
    }
  }

  private static void append(final JsonResourceSession session, final String value) {
    try (final JsonNodeTrx wtx = session.beginNodeTrx()) {
      wtx.moveToDocumentRoot();
      wtx.moveToFirstChild();
      wtx.insertSubtreeAsLastChild(JsonShredder.createStringReader(value), JsonNodeTrx.Commit.NO);
      wtx.commit();
    }
  }

  private static String diff(final Path location) throws Exception {
    try (final BasicJsonDBStore store = BasicJsonDBStore.newBuilder().location(location).build();
        final SirixQueryContext context = SirixQueryContext.createWithJsonStore(store);
        final SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store);
        final ByteArrayOutputStream out = new ByteArrayOutputStream();
        final PrintWriter writer = new PrintWriter(out, false, StandardCharsets.UTF_8)) {
      new Query(chain, DIFF_OF_REVISION_THREE).serialize(context, writer);
      writer.flush();
      return out.toString(StandardCharsets.UTF_8);
    }
  }
}
