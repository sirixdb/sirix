package io.sirix.property;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.TransactionManagerImpl;
import io.sirix.api.Database;
import io.sirix.api.Transaction;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.exception.TransactionCommitException;
import io.sirix.exception.TransactionCommitException.Outcome;
import io.sirix.io.StorageType;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.constraints.IntRange;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** JAPI-108: generated participant counts and veto positions over the sequential coordinator. */
final class TransactionCompensationPropertyTest {
  @Property(tries = 30)
  void compensationRestoresEveryHeadAndReportsFailure(@ForAll @IntRange(min = 1, max = 5) final int count,
      @ForAll @IntRange(min = 0, max = 19) final int position) throws IOException {
    final int failed = position % count;
    final Path root = Files.createTempDirectory("sirix-facade-");
    final Path path = root.resolve("db");
    final int[] heads = new int[count];
    try {
      try (final var db = createDatabase(path, count); final var manager = new TransactionManagerImpl()) {
        final Transaction transaction = manager.beginTransaction();
        final var cause = new IllegalStateException("veto");
        for (int i = 0; i < count; i++) {
          final var writer = db.beginResourceSession(resource(i)).beginNodeTrx();
          writer.insertArrayAsFirstChild();
          if (i % 2 == 0) {
            writer.commit();
            heads[i] = 1;
            writer.moveToDocumentRoot();
            assertTrue(writer.moveToFirstChild());
            writer.insertNumberValueAsFirstChild(i);
          }
          if (i == failed) {
            veto(writer, cause);
          }
          transaction.add(writer);
        }
        final var failure = assertFailure(transaction, failed, Outcome.COMPENSATED, cause);
        assertEquals(0, failure.getSuppressed().length);
        assertDoesNotThrow(transaction::close);
      }
      assertReopenedHeads(path, heads);
    } finally {
      Databases.removeDatabase(path);
      Files.delete(root);
    }
  }

  private static TransactionCommitException assertFailure(final Transaction transaction, final int failed,
      final Outcome outcome, final Throwable cause) {
    final var failure = assertThrows(TransactionCommitException.class, transaction::commit);
    assertEquals(failed, failure.getFailedParticipantIndex());
    assertEquals(outcome, failure.getOutcome());
    assertSame(cause, failure.getCause());
    return failure;
  }

  private static void veto(final JsonNodeTrx writer, final RuntimeException cause) {
    writer.addPreCommitHook(view -> {
      throw cause;
    });
  }

  private static Database<JsonResourceSession> createDatabase(final Path path, final int count) {
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    final var database = Databases.openJsonDatabase(path);
    for (int i = 0; i < count; i++) {
      database.createResource(
          ResourceConfiguration.newBuilder(resource(i)).storageType(StorageType.FILE_CHANNEL).build());
    }
    return database;
  }

  private static String resource(final int index) {
    return "participant-" + index;
  }

  private static void assertReopenedHeads(final Path path, final int... heads) {
    Databases.clearGlobalCaches();
    try (final var db = Databases.openJsonDatabase(path)) {
      for (int i = 0; i < heads.length; i++) {
        try (final var session = db.beginResourceSession(resource(i));
            final var reader = session.beginNodeReadOnlyTrx()) {
          assertEquals(heads[i], reader.getRevisionNumber(), resource(i));
          if (heads[i] == 0) {
            assertFalse(reader.moveToFirstChild(), resource(i));
          } else {
            assertTrue(reader.moveToFirstChild(), resource(i));
            assertFalse(reader.moveToFirstChild(), resource(i));
          }
        }
      }
    }
  }
}
