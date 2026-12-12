package io.sirix.diff;

import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.io.StorageType;
import io.sirix.node.NodeKind;
import io.sirix.service.json.shredder.JsonShredder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The path an update diff reports for a deleted node is the path the node had in the revision it
 * was deleted from.
 *
 * <p>
 * The commit that writes the diff takes those paths from that older revision's own path summary,
 * which it opens from the storage once and shares with every deletion of the same diff; the summary
 * its transaction carries answers the new revision's paths instead. Whatever that transaction did
 * to the paths before or after the deletion - renamed a field above it, removed the path
 * altogether, added a field of the same name again, moved a subtree - the reported path must be the
 * old one. Two oracles, neither of which is the path summary: the paths written out by hand for
 * each document, and the path read off the older revision's document itself, field name by field
 * name and array position by array position.
 */
final class DeletedPathInUpdateDiffTest {

  private static final String DOCUMENT =
      "{\"a\":{\"b\":1,\"c\":[10,{\"d\":2}]},\"e\":[1,2],\"f\":{\"g\":{\"h\":3}},\"twins\":[{\"k\":{\"m\":1}},{\"k\":{\"m\":2}}]}";

  @TempDir
  Path directory;

  private Database<JsonResourceSession> database;

  private JsonResourceSession session;

  private JsonNodeTrx trx;

  @BeforeEach
  void createDocument() {
    Databases.createJsonDatabase(new DatabaseConfiguration(directory));
    database = Databases.openJsonDatabase(directory);
    database.createResource(ResourceConfiguration.newBuilder("data")
                                                 .storageType(StorageType.FILE_CHANNEL)
                                                 .buildPathSummary(true)
                                                 .storeDiffs(true)
                                                 .build());
    session = database.beginResourceSession("data");
    trx = session.beginNodeTrx();
    trx.insertSubtreeAsFirstChild(JsonShredder.createStringReader(DOCUMENT), JsonNodeTrx.Commit.NO);
    trx.commit();
  }

  @AfterEach
  void close() {
    trx.close();
    session.close();
    database.close();
    Databases.clearGlobalCaches();
  }

  @Test
  void aDeletedNodeIsReportedUnderItsPath() throws IOException {
    remove("f", "g", "h");
    remove("a", "c", 1);
    remove("e", 0);
    trx.commit();

    assertDeletedPaths("/a/c/[1]", "/e/[0]", "/f/g/h");
  }

  @Test
  void aWholeDeletedSubtreeIsReportedUnderItsRootsPath() throws IOException {
    remove("f");
    remove("a", "c");
    trx.commit();

    assertDeletedPaths("/a/c", "/f");
  }

  @Test
  void aFieldRenamedBeforeTheDeletionDoesNotRenameTheReportedPath() throws IOException {
    moveTo("a");
    trx.setObjectKeyName("z");
    remove("z", "b");
    remove("z", "c", 0);
    trx.commit();

    assertDeletedPaths("/a/b", "/a/c/[0]");
  }

  @Test
  void aFieldRenamedAfterTheDeletionDoesNotRenameTheReportedPath() throws IOException {
    remove("f", "g", "h");
    moveTo("f");
    trx.setObjectKeyName("y");
    moveTo("y", "g");
    trx.setObjectKeyName("x");
    trx.commit();

    assertDeletedPaths("/f/g/h");
  }

  @Test
  void aFieldRenamedTwiceIsReportedUnderTheNameItBeganWith() throws IOException {
    moveTo("f");
    trx.setObjectKeyName("first");
    moveTo("first");
    trx.setObjectKeyName("second");
    remove("second", "g");
    trx.commit();

    assertDeletedPaths("/f/g");
  }

  @Test
  void aFieldAddedAgainUnderTheSameNameDoesNotStandInForTheDeletedOne() throws IOException {
    remove("e");
    moveTo("a");
    trx.insertObjectRecordAsRightSibling("e", new NumberValue(7));
    remove("f", "g");
    moveTo("f");
    trx.insertObjectRecordAsFirstChild("g", new NumberValue(8));
    trx.commit();

    assertDeletedPaths("/e", "/f/g");
  }

  @Test
  void aRenameOfOneOfTwoFieldsSharingAPathKeepsBothOldPaths() throws IOException {
    // Both "k" fields share one path; renaming one of them gives its subtree paths of its own.
    moveTo("twins", 0, "k");
    trx.setObjectKeyName("q");
    remove("twins", 0, "q", "m");
    remove("twins", 1, "k", "m");
    trx.commit();

    assertDeletedPaths("/twins/[0]/k/m", "/twins/[1]/k/m");
  }

  @Test
  void aSubtreeMovedBeforeTheDeletionIsReportedWhereItWas() throws IOException {
    final long g = moveTo("f", "g");
    moveTo("a");
    trx.moveSubtreeToFirstChild(g);
    remove("a", "g", "h");
    remove("e", 1);
    trx.commit();

    final List<String> deleted = deletedPaths();
    assertTrue(deleted.contains("/e/[1]"), "the array element deleted after the move: " + deleted);
    assertFalse(deleted.stream().anyMatch(path -> path.startsWith("/a/g")),
        "nothing existed below /a/g in the old revision: " + deleted);
  }

  @Test
  void aLaterEpochOfTheSameTransactionReportsTheOldPathsOfItsOwnRevision() throws IOException {
    // An epoch that only adds below paths that exist: nothing removed, nothing renamed.
    moveTo("e");
    trx.insertNumberValueAsFirstChild(0);
    moveTo("a");
    trx.insertObjectRecordAsFirstChild("b2", new NumberValue(5));
    trx.commit();

    // An epoch that touches no path: only an array element goes.
    remove("e", 2);
    trx.commit();
    assertDeletedPaths("/e/[2]");

    // A rename committed in one epoch is the old name of the next.
    moveTo("a");
    trx.setObjectKeyName("z");
    trx.commit();
    remove("z", "b2");
    moveTo("z");
    trx.setObjectKeyName("a");
    trx.commit();
    assertDeletedPaths("/z/b2");
  }

  @Test
  void consecutiveEpochsEachRenamingAndDeletingReportThePathsOfTheirOwnOldRevision() throws IOException {
    moveTo("a");
    trx.setObjectKeyName("z");
    remove("z", "c", 0);
    trx.commit();
    assertDeletedPaths("/a/c/[0]");

    // The same array, one epoch on: its old path is the one the epoch before left behind.
    moveTo("z");
    trx.setObjectKeyName("y");
    remove("y", "c", 0);
    remove("f");
    trx.commit();
    assertDeletedPaths("/f", "/z/c/[0]");

    // Nothing renamed in this epoch, and "f" is long gone.
    remove("y", "b");
    trx.commit();
    assertDeletedPaths("/y/b");
  }

  @Test
  void aRollbackLeavesNothingOfTheDiscardedEpochInTheNextDiff() throws IOException {
    moveTo("a");
    trx.setObjectKeyName("discarded");
    remove("f");
    trx.rollback();

    remove("a", "b");
    remove("f", "g", "h");
    trx.commit();

    assertDeletedPaths("/a/b", "/f/g/h");
  }

  @Test
  void theEpochAfterARevertedOneReportsThePathsOfTheRevisionItBeganOn() throws IOException {
    moveTo("a");
    trx.setObjectKeyName("z");
    trx.commit();

    // Back to the first revision, in which the field is "a" again.
    trx.revertTo(1);
    remove("e", 0);
    trx.commit();

    remove("a", "b");
    trx.commit();
    assertDeletedPaths("/a/b");
  }

  /**
   * The deletions of the diff between the last two revisions are reported under exactly
   * {@code expected}, and each of them under the path its node has in the older revision's document.
   */
  private void assertDeletedPaths(final String... expected) throws IOException {
    final List<String> wanted = new ArrayList<>(List.of(expected));
    Collections.sort(wanted);
    assertEquals(wanted, deletedPaths());
  }

  /** The paths of the newest diff's deletions, sorted, each checked against the older document. */
  private List<String> deletedPaths() throws IOException {
    final int newRevision = session.getMostRecentRevisionNumber();
    final int oldRevision = newRevision - 1;
    final Path diff = session.getResourceConfig()
                             .getResource()
                             .resolve(ResourceConfiguration.ResourcePaths.UPDATE_OPERATIONS.getPath())
                             .resolve("diffFromRev" + oldRevision + "toRev" + newRevision + ".json");
    final List<String> paths = new ArrayList<>();
    try (final JsonNodeReadOnlyTrx old = session.beginNodeReadOnlyTrx(oldRevision)) {
      for (final JsonElement entry : JsonParser.parseString(Files.readString(diff))
                                               .getAsJsonObject()
                                               .getAsJsonArray("diffs")) {
        final JsonObject deletion = entry.getAsJsonObject().getAsJsonObject("delete");
        if (deletion == null) {
          continue;
        }
        final String path = deletion.get("path").getAsString();
        assertEquals(pathInDocument(old, deletion.get("nodeKey").getAsLong()), path,
            "node " + deletion.get("nodeKey") + " as it lies in revision " + oldRevision);
        paths.add(path);
      }
    }
    Collections.sort(paths);
    return paths;
  }

  /**
   * The node's path read off the document: a field contributes its name, an array element its
   * position.
   */
  private static String pathInDocument(final JsonNodeReadOnlyTrx rtx, final long nodeKey) {
    assertTrue(rtx.moveTo(nodeKey), "node " + nodeKey + " must exist in the older revision");
    final Deque<String> steps = new ArrayDeque<>();
    while (rtx.getKind() != NodeKind.JSON_DOCUMENT) {
      final NodeKind parentKind = rtx.getParentKind();
      if (rtx.getKind().playsObjectKeyRole()) {
        steps.push("/" + rtx.getName().getLocalName());
      } else if (parentKind == NodeKind.ARRAY || parentKind == NodeKind.OBJECT_NAMED_ARRAY) {
        final long element = rtx.getNodeKey();
        int position = 0;
        while (rtx.moveToLeftSibling()) {
          position++;
        }
        rtx.moveTo(element);
        steps.push("/[" + position + "]");
      }
      rtx.moveToParent();
    }
    return String.join("", steps);
  }

  private void remove(final Object... steps) {
    moveTo(steps);
    trx.remove();
  }

  /**
   * Moves the transaction from the root down: a string is a field name, an integer an array position.
   */
  private long moveTo(final Object... steps) {
    trx.moveToDocumentRoot();
    assertTrue(trx.moveToFirstChild());
    for (final Object step : steps) {
      assertTrue(trx.moveToFirstChild(), "nothing below the node before step " + step);
      if (step instanceof final String name) {
        while (!trx.getKind().playsObjectKeyRole() || !name.equals(trx.getName().getLocalName())) {
          assertTrue(trx.moveToRightSibling(), "no field named " + name);
        }
      } else {
        for (int position = (Integer) step; position > 0; position--) {
          assertTrue(trx.moveToRightSibling(), "no array element at " + step);
        }
      }
    }
    return trx.getNodeKey();
  }
}
