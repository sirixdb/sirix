package io.sirix.access;

import io.brackit.query.atomic.QNm;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.access.trx.node.CommitCredentials;
import io.sirix.api.Database;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.RevisionInfo;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.io.StorageType;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * VER-209: message and author of a revision describe the commit that published it, and no other.
 */
@Verifies("VER-209")
final class CommitMetadataConformanceTest {

  private static final String RESOURCE = "resource";

  private static final User ALICE = new User("alice", UUID.fromString("00000000-0000-0000-0000-00000000a11c"));

  private static final User BOB = new User("bob", UUID.fromString("00000000-0000-0000-0000-00000000b0b0"));

  @TempDir
  Path directory;

  private static Stream<Arguments> typesAndVersionings() {
    return Arrays.stream(DatabaseType.values())
                 .flatMap(type -> Arrays.stream(VersioningType.values()).map(kind -> Arguments.of(type, kind)));
  }

  @ParameterizedTest
  @MethodSource("typesAndVersionings")
  void aCommitWithoutAMessageHasNone(final DatabaseType type, final VersioningType versioning) throws Exception {
    create(type, StorageType.FILE_CHANNEL, versioning);
    try (final var database = open(type, ALICE);
        final var session = database.beginResourceSession(RESOURCE);
        final var writer = session.beginNodeTrx()) {
      insert(writer);
      writer.commit("first");
      insert(writer);
      writer.commit();
      insert(writer);
      writer.commit("");
      insert(writer);
      writer.commit(null);
    }

    assertMessages(type, "first", null, "", null);
  }

  @ParameterizedTest
  @EnumSource(DatabaseType.class)
  void aNewWriterDoesNotInheritTheMessageOfTheHead(final DatabaseType type) throws Exception {
    create(type, StorageType.FILE_CHANNEL, VersioningType.SLIDING_SNAPSHOT);
    try (final var database = open(type, ALICE)) {
      // The bytes of an in-memory resource live as long as its database is open.
      database.createResource(ResourceConfiguration.newBuilder("volatile").storageType(StorageType.IN_MEMORY).build());
      aNewWriterDoesNotInheritTheMessageOfTheHead(database, RESOURCE);
      aNewWriterDoesNotInheritTheMessageOfTheHead(database, "volatile");
    }
  }

  private static void aNewWriterDoesNotInheritTheMessageOfTheHead(
      final Database<? extends ResourceSession<? extends NodeReadOnlyTrx, ? extends NodeTrx>> database,
      final String resource) throws Exception {
    try (final var session = database.beginResourceSession(resource)) {
      try (final var writer = session.beginNodeTrx()) {
        insert(writer);
        writer.commit("first");
      }
      try (final var writer = session.beginNodeTrx()) {
        // An empty commit publishes a revision as well.
        writer.commit();
      }
      assertEquals(messages("first", null), messagesOf(session));
    }
  }

  @ParameterizedTest
  @EnumSource(value = AfterCommitState.class, names = {"KEEP_OPEN", "KEEP_OPEN_ASYNC_COMMIT"})
  void theCommitAfterAnAutomaticOneHasNoMessage(final AfterCommitState state) throws Exception {
    for (final DatabaseType type : DatabaseType.values()) {
      create(type, StorageType.FILE_CHANNEL, VersioningType.SLIDING_SNAPSHOT);
      try (final var database = open(type, ALICE); final var session = database.beginResourceSession(RESOURCE)) {
        try (final var writer = session.beginNodeTrx(8, state)) {
          for (int i = 0; i < 25; i++) {
            insert(writer);
          }
          writer.commit();
        }
        final int automatic = session.getMostRecentRevisionNumber() - 1;
        assertTrue(automatic > 0, "the fixture must publish automatic commits");
        final List<Optional<String>> expected =
            new ArrayList<>(Collections.nCopies(automatic, Optional.of("autoCommit")));
        expected.add(Optional.empty());
        assertEquals(expected, messagesOf(session));
      }
    }
  }

  @ParameterizedTest
  @EnumSource(DatabaseType.class)
  void aRevertHasItsOwnMessageAndAuthor(final DatabaseType type) throws Exception {
    create(type, StorageType.FILE_CHANNEL, VersioningType.SLIDING_SNAPSHOT);
    commit(type, ALICE, "first");
    commit(type, BOB, "second");
    revert(type, BOB, 1, null);
    revert(type, ALICE, 2, "back to the second");
    revert(type, BOB, 1, null);

    assertMessages(type, "first", "second", null, "back to the second", null);
    assertAuthors(type, ALICE, BOB, BOB, ALICE, BOB);
  }

  @ParameterizedTest
  @EnumSource(DatabaseType.class)
  void theFirstCommitAfterATruncateHasItsOwnMessageAndAuthor(final DatabaseType type) throws Exception {
    create(type, StorageType.FILE_CHANNEL, VersioningType.SLIDING_SNAPSHOT);
    commit(type, ALICE, "first");
    commit(type, ALICE, "removed");
    assertMessages(type, "first", "removed");
    try (final var database = open(type, ALICE);
        final var session = database.beginResourceSession(RESOURCE);
        final var writer = session.beginNodeTrx()) {
      writer.truncateTo(1);
    }
    commit(type, BOB, null);

    assertMessages(type, "first", null);
    assertAuthors(type, ALICE, BOB);
  }

  @ParameterizedTest
  @EnumSource(DatabaseType.class)
  void theAuthorIsTheUserWhoCommitted(final DatabaseType type) throws Exception {
    create(type, StorageType.FILE_CHANNEL, VersioningType.SLIDING_SNAPSHOT);
    commit(type, ALICE, "first");
    commit(type, BOB, null);
    commit(type, ALICE, null);

    assertAuthors(type, ALICE, BOB, ALICE);
  }

  @ParameterizedTest
  @EnumSource(DatabaseType.class)
  void aFailedAttemptDoesNotLeaveItsMessageToTheRetry(final DatabaseType type) throws Exception {
    create(type, StorageType.FILE_CHANNEL, VersioningType.SLIDING_SNAPSHOT);
    try (final var database = open(type, ALICE);
        final var session = database.beginResourceSession(RESOURCE);
        final var writer = session.beginNodeTrx()) {
      insert(writer);
      writer.getStorageEngineWriter().installEncodePassCompleteListener(() -> {
        throw new IllegalStateException("before publication");
      });
      assertThrows(IllegalStateException.class, () -> writer.commit("failed"));
      assertEquals(0, session.getMostRecentRevisionNumber());
      writer.getStorageEngineWriter().installEncodePassCompleteListener(null);
      writer.commit();
    }

    assertMessages(type, new String[] {null});
  }

  @ParameterizedTest
  @EnumSource(DatabaseType.class)
  void aCommitWithoutAMessageWritesTheSameBytesWhateverItsPredecessorSaid(final DatabaseType type) throws Exception {
    final long afterSilence = bytesOfAnEmptyCommitAfter(type, null);
    final long afterLongMessage = bytesOfAnEmptyCommitAfter(type, uncompressible(32 * 1024));
    // A revision root names a page by its distance, and the message lies between the root and the pages of the
    // commit before it. A longer distance takes a byte more, and a root ends at a multiple of eight bytes.
    assertEquals(afterSilence, afterLongMessage, 2 * Long.BYTES);
  }

  /**
   * The bytes from the revision root of an empty commit to the root of the next one, where the first
   * of the two follows a commit with {@code message}. The size of the file says nothing, since it
   * grows ahead of the commits. The offsets in a revision root take fewer bytes near the start of a
   * file, so a long text in the document comes first in each history.
   */
  private long bytesOfAnEmptyCommitAfter(final DatabaseType type, final String message) throws Exception {
    create(type, StorageType.FILE_CHANNEL, VersioningType.SLIDING_SNAPSHOT);
    try (final var database = open(type, ALICE);
        final var session = database.beginResourceSession(RESOURCE);
        final var writer = session.beginNodeTrx()) {
      insert(writer);
      insertText(writer, uncompressible(128 * 1024));
      writer.commit(message);
    }
    for (int i = 0; i < 2; i++) {
      try (final var database = open(type, ALICE);
          final var session = database.beginResourceSession(RESOURCE);
          final var writer = session.beginNodeTrx()) {
        writer.commit();
      }
    }
    try (final var database = open(type, ALICE); final var session = database.beginResourceSession(RESOURCE)) {
      final var storage = StorageType.getStorage(session.getResourceConfig());
      try (final var reader = storage.createReader()) {
        return reader.getRevisionFileData(3).offset() - reader.getRevisionFileData(2).offset();
      } finally {
        storage.close();
      }
    }
  }

  /** A text that no codec shortens to nothing: consecutive pseudo-random identifiers. */
  private static String uncompressible(final int length) {
    final StringBuilder text = new StringBuilder(length + 36);
    for (int i = 0; text.length() < length; i++) {
      text.append(UUID.nameUUIDFromBytes(new byte[] {(byte) i, (byte) (i >> 8)}));
    }
    return text.toString();
  }

  private void create(final DatabaseType type, final StorageType storage, final VersioningType versioning) {
    if (Databases.existsDatabase(directory)) {
      Databases.removeDatabase(directory);
    }
    if (type == DatabaseType.JSON) {
      Databases.createJsonDatabase(new DatabaseConfiguration(directory));
    } else {
      Databases.createXmlDatabase(new DatabaseConfiguration(directory));
    }
    try (final var database = open(type, ALICE)) {
      database.createResource(
          ResourceConfiguration.newBuilder(RESOURCE).storageType(storage).versioningApproach(versioning).build());
    }
  }

  private Database<? extends ResourceSession<? extends NodeReadOnlyTrx, ? extends NodeTrx>> open(
      final DatabaseType type, final User user) {
    return type == DatabaseType.JSON
        ? Databases.openJsonDatabase(directory, user)
        : Databases.openXmlDatabase(directory, user);
  }

  private void commit(final DatabaseType type, final User user, final String message) throws Exception {
    try (final var database = open(type, user);
        final var session = database.beginResourceSession(RESOURCE);
        final var writer = session.beginNodeTrx()) {
      insert(writer);
      writer.commit(message);
    }
  }

  private void revert(final DatabaseType type, final User user, final int revision, final String message)
      throws Exception {
    try (final var database = open(type, user);
        final var session = database.beginResourceSession(RESOURCE);
        final var writer = session.beginNodeTrx()) {
      writer.revertTo(revision);
      writer.commit(message);
    }
  }

  /** Adds one node, below the root of the document, which the first call creates. */
  private static void insert(final NodeTrx writer) {
    if (writer instanceof JsonNodeTrx json) {
      json.moveToDocumentRoot();
      if (json.moveToFirstChild()) {
        json.insertNumberValueAsFirstChild(1);
      } else {
        json.insertArrayAsFirstChild();
      }
    } else {
      final XmlNodeTrx xml = (XmlNodeTrx) writer;
      xml.moveToDocumentRoot();
      xml.moveToFirstChild();
      xml.insertElementAsFirstChild(new QNm("e"));
    }
  }

  /** Adds a text below the node that {@link #insert} just added. */
  private static void insertText(final NodeTrx writer, final String text) {
    if (writer instanceof JsonNodeTrx json) {
      json.insertStringValueAsFirstChild(text);
    } else {
      ((XmlNodeTrx) writer).insertTextAsFirstChild(text);
    }
  }

  private void assertMessages(final DatabaseType type, final String... oldestFirst) throws Exception {
    Databases.clearGlobalCaches();
    try (final var database = open(type, BOB); final var session = database.beginResourceSession(RESOURCE)) {
      assertEquals(messages(oldestFirst), messagesOf(session));
    }
  }

  private void assertAuthors(final DatabaseType type, final User... oldestFirst) throws Exception {
    Databases.clearGlobalCaches();
    // The reader is a third user, who must not show up anywhere.
    try (final var database = open(type, new User("reader", UUID.randomUUID()));
        final var session = database.beginResourceSession(RESOURCE)) {
      assertEquals(List.of(oldestFirst), session.getHistory().reversed().stream().map(RevisionInfo::getUser).toList());
      for (int i = 0; i < oldestFirst.length; i++) {
        try (final var reader = session.beginNodeReadOnlyTrx(i + 1)) {
          assertEquals(oldestFirst[i], reader.getCommitCredentials().getUser());
          assertEquals(Optional.of(oldestFirst[i]), reader.getUser());
        }
      }
    }
  }

  private static List<Optional<String>> messages(final String... oldestFirst) {
    return Arrays.stream(oldestFirst).map(Optional::ofNullable).toList();
  }

  /**
   * The messages of all revisions, oldest first; the history and each revision's reader must agree.
   */
  private static List<Optional<String>> messagesOf(
      final ResourceSession<? extends NodeReadOnlyTrx, ? extends NodeTrx> session) throws Exception {
    final List<Optional<String>> history =
        session.getHistory().reversed().stream().map(RevisionInfo::getCommitMessage).toList();
    for (int i = 0; i < history.size(); i++) {
      try (final var reader = session.beginNodeReadOnlyTrx(i + 1)) {
        final CommitCredentials credentials = reader.getCommitCredentials();
        assertEquals(history.get(i), Optional.ofNullable(credentials.getMessage()));
      }
    }
    return history;
  }
}
