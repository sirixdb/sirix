package io.sirix.transfer;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.node.NodeKind;
import io.sirix.service.InsertPosition;
import io.sirix.service.json.shredder.JsonResourceCopy;
import io.sirix.spec.Verifies;
import io.sirix.transfer.TransferTestSupport.Edit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static io.sirix.transfer.TransferTestSupport.RESOURCE;
import static io.sirix.transfer.TransferTestSupport.export;
import static io.sirix.transfer.TransferTestSupport.insert;
import static io.sirix.transfer.TransferTestSupport.load;
import static io.sirix.transfer.TransferTestSupport.settings;
import static io.sirix.transfer.TransferTestSupport.write;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * FMT-503: a copy of a history gives every name the key that its source gives it, in each revision
 * and for the next commit.
 *
 * <p>
 * "Aa" and "BB" have the hash 2112, "Ab" and "BC" have 2113. A name that lost its key to another
 * one is only found by a walk over that key, so the entry of the other one stays after its last
 * field is gone. Which entries stay depends on the order of the edits, not on the content of the
 * revision.
 */
@Verifies("FMT-503")
final class CopiedNamesConformanceTest {

  private static final List<String> NAMES = List.of("Aa", "BB", "Ab", "BC", "c");

  /** How the history gets into the other resource. */
  enum Route {
    EXPORT_AND_IMPORT, HISTORY_COPY
  }

  @TempDir
  Path directory;

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  /** The field that the walk needs is gone before the first commit. */
  @ParameterizedTest
  @EnumSource(Route.class)
  void aNameRemovedBeforeTheFirstCommit(final Route route) throws IOException {
    assertSameKeys(route, 2113, 1, "BB", (writer, session) -> {
      insert("[{\"Aa\":1},{\"BB\":2}]").apply(writer, session);
      removeField(writer, "Aa");
    });
  }

  /** Every field of the name behind the kept entry changes, so none of them stays as it was. */
  @ParameterizedTest
  @EnumSource(Route.class)
  void aNameBehindARemovedOneChanges(final Route route) throws IOException {
    assertSameKeys(route, 2113, 3, "BB", insert("[{\"Aa\":1},{\"BB\":2}]"), (writer, _) -> removeField(writer, "Aa"),
        (writer, _) -> {
          moveToField(writer, "BB");
          writer.setNumberValue(3);
        });
  }

  /** A revert brings the key back that another name has held since. */
  @ParameterizedTest
  @EnumSource(Route.class)
  void aRevertGivesTheKeyToAnotherName(final Route route) throws IOException {
    assertSameKeys(route, 2112, 4, "Aa", insert("[{\"Ab\":0}]"), insert("{\"Aa\":1}"), (writer, session) -> {
      writer.revertTo(1);
      insert("{\"BB\":1}").apply(writer, session);
      removeField(writer, "BB");
    }, (writer, _) -> writer.revertTo(2));
  }

  /** A revert to a revision in which the removed name never was. */
  @ParameterizedTest
  @EnumSource(Route.class)
  void aRevertDropsTheEntryOfARemovedName(final Route route) throws IOException {
    assertSameKeys(route, 2112, 3, "BB", insert("[{\"Ab\":0}]"), insert("{\"Aa\":1}"),
        (writer, _) -> writer.revertTo(1));
  }

  /**
   * @param key the key that {@code name} has, or would get, in {@code revision} of the source
   */
  private void assertSameKeys(final Route route, final int key, final int revision, final String name,
      final Edit... edits) throws IOException {
    final Path source = write(directory.resolve("source"), settings(), edits);
    final Path copy = directory.resolve("copy");
    copy(route, source, copy);
    if (route == Route.EXPORT_AND_IMPORT) {
      assertArrayEquals(export(source), export(copy));
    }
    Databases.clearGlobalCaches();
    try (var sources = Databases.openJsonDatabase(source);
        var copies = Databases.openJsonDatabase(copy);
        JsonResourceSession expected = sources.beginResourceSession(RESOURCE);
        JsonResourceSession actual = copies.beginResourceSession(RESOURCE)) {
      try (JsonNodeReadOnlyTrx reader = expected.beginNodeReadOnlyTrx(revision)) {
        assertEquals(key, key(reader, name), "test setup");
      }
      assertEquals(edits.length, actual.getMostRecentRevisionNumber());
      for (int number = 1; number <= edits.length; number++) {
        assertEquals(keys(expected, number), keys(actual, number), "keys of " + NAMES + " in revision " + number);
      }
      // The next commit of both gives every name the same key, whether it was there before or not.
      for (final JsonResourceSession session : List.of(expected, actual)) {
        try (JsonNodeTrx writer = session.beginNodeTrx()) {
          insert("{\"BC\":1,\"BB\":2,\"Aa\":3,\"c\":4,\"Ab\":5}").apply(writer, session);
          writer.commit();
        }
      }
      assertEquals(keys(expected, edits.length + 1), keys(actual, edits.length + 1), "keys after the next commit");
      assertEquals(SameAnswers.text(expected, edits.length + 1, true),
          SameAnswers.text(actual, edits.length + 1, true));
    }
  }

  private static List<Integer> keys(final JsonResourceSession session, final int revision) {
    try (JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
      final List<Integer> keys = new ArrayList<>();
      for (final String name : NAMES) {
        keys.add(key(reader, name));
      }
      return keys;
    }
  }

  /** The key by which a query looks for the name. */
  private static int key(final JsonNodeReadOnlyTrx reader, final String name) {
    return reader.getStorageEngineReader().keyForName(name, NodeKind.OBJECT_NAMED_NUMBER);
  }

  private static void copy(final Route route, final Path source, final Path copy) throws IOException {
    if (route == Route.EXPORT_AND_IMPORT) {
      load(export(source), copy);
      return;
    }
    Databases.createJsonDatabase(new DatabaseConfiguration(copy));
    try (var sources = Databases.openJsonDatabase(source);
        var copies = Databases.openJsonDatabase(copy);
        JsonResourceSession from = sources.beginResourceSession(RESOURCE)) {
      copies.createResource(ResourceConfiguration.newBuilder(RESOURCE).build());
      try (JsonResourceSession to = copies.beginResourceSession(RESOURCE);
          JsonNodeTrx writer = to.beginNodeTrx();
          JsonNodeReadOnlyTrx reader = from.beginNodeReadOnlyTrx(1)) {
        new JsonResourceCopy.Builder(writer, reader, InsertPosition.AS_FIRST_CHILD).commitAfterwards()
                                                                                   .copyAllRevisionsUpToMostRecent()
                                                                                   .build()
                                                                                   .call();
      }
    }
  }

  private static void removeField(final JsonNodeTrx writer, final String name) {
    moveToField(writer, name);
    writer.remove();
  }

  /** Moves to the first field of the name in an object of the root array. */
  private static void moveToField(final JsonNodeTrx writer, final String name) {
    writer.moveToDocumentRoot();
    writer.moveToFirstChild();
    writer.moveToFirstChild();
    do {
      final long object = writer.getNodeKey();
      if (writer.moveToFirstChild()) {
        do {
          if (writer.getName().getLocalName().equals(name)) {
            return;
          }
        } while (writer.moveToRightSibling());
      }
      writer.moveTo(object);
    } while (writer.moveToRightSibling());
    throw new AssertionError("no field " + name);
  }
}
