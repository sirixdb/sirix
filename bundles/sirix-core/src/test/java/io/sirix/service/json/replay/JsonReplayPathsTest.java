package io.sirix.service.json.replay;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.InternalJsonNodeTrx;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.index.path.summary.PathSummaryReader;
import io.sirix.service.json.shredder.JsonShredder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** What a replay of one revision writes into the path summary. */
final class JsonReplayPathsTest {

  @TempDir
  Path directory;

  /**
   * All classes of the document lie on one page. Only the one that got a member may be written again.
   */
  @Test
  void onlyTheClassThatChangedIsWritten() {
    Databases.createJsonDatabase(new DatabaseConfiguration(directory.resolve("database")));
    try (final var database = Databases.openJsonDatabase(directory.resolve("database"))) {
      for (final String name : new String[] {"source", "target"}) {
        database.createResource(ResourceConfiguration.newBuilder(name).buildPathSummary(true).build());
      }
      try (final var source = database.beginResourceSession("source");
          final var target = database.beginResourceSession("target")) {
        final long changed;
        try (final JsonNodeTrx wtx = source.beginNodeTrx()) {
          wtx.insertSubtreeAsFirstChild(
              JsonShredder.createStringReader("[{\"a\":1,\"b\":{\"c\":[1]},\"d\":\"x\"},{\"e\":null}]"),
              JsonNodeTrx.Commit.NO);
          wtx.commit();
          assertTrue(wtx.moveToDocumentRoot() && wtx.moveToFirstChild() && wtx.moveToLastChild());
          wtx.insertObjectRecordAsLastChild("a", new NumberValue(2));
          changed = wtx.getPathNodeKey();
          wtx.commit();
        }
        try (final JsonNodeTrx wtx = target.beginNodeTrx();
            final var first = source.beginNodeReadOnlyTrx(1);
            final var second = source.beginNodeReadOnlyTrx(2);
            final PathSummaryReader classes = source.openPathSummary(2)) {
          ((InternalJsonNodeTrx) wtx).importRevision(JsonIdentityDeltaReader.snapshot(first, 1), first);
          for (long key = 1; key <= 7; key++) {
            assertTrue(classes.moveTo(key), "the control: class " + key);
          }

          final var changes = JsonReplayPaths.importChanges(second, wtx.getStorageEngineWriter(),
              JsonIdentityDeltaReader.between(first, second, 2).manifest());

          assertEquals(Set.of(changed), changes.records().keySet());
          assertEquals(Set.of(), changes.logicalRoots(), "no name and no place changed");
          wtx.rollback();
        }
      }
    }
  }
}
