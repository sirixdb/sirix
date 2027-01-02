/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.node.json;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.service.InsertPosition;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * VER-104: which key {@link JsonNodeTrx#copyNodeWithKey} may give to a node. The source has the keys 1
 * to 9, an array and eight numbers, so a copy of its node k gets the key k. The target holds an array
 * and three numbers in its first revision, so the keys up to 4 are used.
 */
@Verifies("VER-104")
final class CopyNodeWithUsedKeyTest {
  private static final long USED = 4;

  @TempDir
  private Path directory;

  private Database<JsonResourceSession> database;
  private JsonResourceSession target;
  private JsonResourceSession sourceSession;
  private JsonNodeReadOnlyTrx source;

  @BeforeEach
  void open() {
    final Path path = directory.resolve("database");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    database = Databases.openJsonDatabase(path);
    sourceSession = load("source", "[1,2,3,4,5,6,7,8]");
    target = load("target", "[10,20,30]");
    source = sourceSession.beginNodeReadOnlyTrx();
  }

  @AfterEach
  void close() {
    source.close();
    sourceSession.close();
    target.close();
    database.close();
    Databases.clearGlobalCaches();
  }

  private JsonResourceSession load(final String resource, final String document) {
    database.createResource(ResourceConfiguration.newBuilder(resource).build());
    final JsonResourceSession session = database.beginResourceSession(resource);
    try (final JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(document));
    }
    return session;
  }

  @Test
  void theHighestUsedKeyIsRefusedAndTheNextOneIsTaken() {
    try (final JsonNodeTrx writer = target.beginNodeTrx()) {
      remove(writer, USED);
      assertRefused(writer, USED, USED);
      copy(writer, USED + 1);
      writer.commit();
      assertArrayEquals(new int[] {2}, target.getRecordChangeRevisions(USED + 1));
      assertArrayEquals(new int[] {1, 2}, target.getRecordChangeRevisions(USED));
    }
  }

  @Test
  void aKeyThatOnlyTheOpenTransactionUsedIsTakenAgain() {
    try (final JsonNodeTrx writer = target.beginNodeTrx()) {
      copy(writer, 6);
      remove(writer, 6);
      copy(writer, 6);
      writer.commit();
      assertArrayEquals(new int[] {2}, target.getRecordChangeRevisions(6));
      remove(writer, 6);
      assertRefused(writer, 6, 6);
      assertRefused(writer, 5, 6);
      writer.rollback();
    }
  }

  @Test
  void aKeyThatARollbackGaveBackIsTaken() {
    try (final JsonNodeTrx writer = target.beginNodeTrx()) {
      copy(writer, 6);
      writer.rollback();
      copy(writer, 5);
      assertEquals(5, writer.getMaxNodeKey());
      writer.rollback();
    }
  }

  @Test
  void afterARevertTheKeysOfEveryCommittedRevisionAreUsed() {
    try (final JsonNodeTrx writer = target.beginNodeTrx()) {
      copy(writer, 7);
      writer.commit();
      writer.revertTo(1);
      assertRefused(writer, 7, 7);
      copy(writer, 8);
      writer.commit();
      assertRefused(writer, 7, 8);
    }
  }

  /** TXN-921: the commit which would run before the copy counts as done, and the refusal comes before it. */
  @ParameterizedTest
  @EnumSource(value = AfterCommitState.class, names = {"KEEP_OPEN", "KEEP_OPEN_ASYNC_COMMIT"})
  void aKeyThatTheCommitThatIsDueUsesIsRefusedBeforeThatCommit(final AfterCommitState after) {
    // The copy counts twice, for itself and for its insert, and the removal once.
    try (final JsonNodeTrx writer = target.beginNodeTrx(3, after)) {
      copy(writer, 6);
      remove(writer, 6);
      final int writing = writer.getRevisionNumber();
      assertEquals(2, writing, "nothing is committed yet");
      assertRefused(writer, 6, 6);
      assertEquals(writing, writer.getRevisionNumber(), "the refusal commits nothing");
      copy(writer, 7);
      assertEquals(writing + 1, writer.getRevisionNumber(), "the commit that was due");
      writer.commit();
    }
    assertEquals(3, target.getMostRecentRevisionNumber());
  }

  @Test
  void aFlushThatIsDueUsesNoKey() {
    try (final JsonNodeTrx writer = target.beginNodeTrx(3, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH)) {
      copy(writer, 6);
      remove(writer, 6);
      copy(writer, 6);
      writer.commit();
    }
    assertEquals(2, target.getMostRecentRevisionNumber());
    assertArrayEquals(new int[] {2}, target.getRecordChangeRevisions(6));
  }

  private void copy(final JsonNodeTrx writer, final long key) {
    assertTrue(source.moveTo(key));
    writer.moveTo(1);
    writer.copyNodeWithKey(source, InsertPosition.AS_FIRST_CHILD);
    assertEquals(key, writer.getNodeKey());
  }

  private static void remove(final JsonNodeTrx writer, final long key) {
    assertTrue(writer.moveTo(key));
    writer.remove();
  }

  private void assertRefused(final JsonNodeTrx writer, final long key, final long used) {
    assertTrue(source.moveTo(key));
    writer.moveTo(1);
    final long highest = writer.getMaxNodeKey();
    final IllegalStateException refusal = assertThrows(IllegalStateException.class,
        () -> writer.copyNodeWithKey(source, InsertPosition.AS_FIRST_CHILD));
    assertTrue(refusal.getMessage().startsWith("Node key " + key + " cannot be used again"), refusal.getMessage());
    assertTrue(refusal.getMessage().contains("every key up to " + used + "."), refusal.getMessage());
    assertEquals(1, writer.getNodeKey());
    assertEquals(highest, writer.getMaxNodeKey());
  }
}
