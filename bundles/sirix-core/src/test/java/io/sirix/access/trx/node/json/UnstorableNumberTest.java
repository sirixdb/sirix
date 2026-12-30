/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.node.json;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.exception.SirixUsageException;
import io.sirix.service.json.serialize.JsonSerializer;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import java.io.StringWriter;
import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/** A number the store or JSON has no form for is refused before anything changes (TXN-921). */
final class UnstorableNumberTest {

  @TempDir
  Path directory;

  static Stream<Number> numbers() {
    return Stream.of((short) 3, (byte) 4, new AtomicLong(5), Double.NaN, Double.POSITIVE_INFINITY,
        Float.NEGATIVE_INFINITY, Float.NaN);
  }

  @ParameterizedTest
  @MethodSource("numbers")
  @Verifies("TXN-921")
  void anUnstorableNumberIsRefusedAndTheTransactionGoesOn(final Number number) {
    final Path path = directory.resolve("store");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("data").build());
      try (final JsonResourceSession session = database.beginResourceSession("data");
          final JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[1,{\"a\":2}]"), JsonNodeTrx.Commit.NO);
        final long records = writer.getMaxNodeKey();
        writer.moveToFirstChild();
        final long item = writer.getNodeKey();
        assertThrows(SirixUsageException.class, () -> writer.insertNumberValueAsFirstChild(number));
        assertThrows(SirixUsageException.class, () -> writer.insertNumberValueAsLastChild(number));
        assertThrows(SirixUsageException.class, () -> writer.insertNumberValueAsLeftSibling(number));
        assertThrows(SirixUsageException.class, () -> writer.insertNumberValueAsRightSibling(number));
        assertThrows(SirixUsageException.class, () -> writer.setNumberValue(number));
        assertEquals(item, writer.getNodeKey());
        writer.moveToRightSibling();
        final long object = writer.getNodeKey();
        // The value of a member refuses it before a writer sees it.
        assertThrows(SirixUsageException.class, () -> new NumberValue(number));
        assertEquals(object, writer.getNodeKey());
        writer.moveToFirstChild();
        assertThrows(SirixUsageException.class, () -> writer.setNumberValue(number));
        assertEquals(records, writer.getMaxNodeKey());
        writer.setNumberValue(7);
        writer.commit();
        final StringWriter out = new StringWriter();
        new JsonSerializer.Builder(session, out).build().call();
        assertEquals("[1,{\"a\":7}]", out.toString());
      }
    }
  }

  @ParameterizedTest
  @MethodSource("numbers")
  @Verifies("TXN-921")
  void aRefusedNumberDoesNotTriggerAutoCommit(final Number number) {
    final Path path = directory.resolve("store");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("data").build());
      try (final JsonResourceSession session = database.beginResourceSession("data")) {
        try (final JsonNodeTrx writer = session.beginNodeTrx()) {
          writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[1,{\"a\":2}]"), JsonNodeTrx.Commit.NO);
          writer.commit();
        }
        try (final JsonNodeTrx writer = session.beginNodeTrx(1)) {
          final int revision = session.getMostRecentRevisionNumber();
          writer.moveToFirstChild();
          writer.moveToFirstChild();
          writer.setNumberValue(7);
          final long node = writer.getNodeKey();
          final long sequence = writer.getMutationSequence();
          assertThrows(SirixUsageException.class, () -> writer.setNumberValue(number));
          assertThrows(SirixUsageException.class, () -> writer.insertNumberValueAsRightSibling(number));
          assertEquals(revision, session.getMostRecentRevisionNumber());
          assertEquals(sequence, writer.getMutationSequence());
          assertEquals(node, writer.getNodeKey());
          writer.rollback();
          final StringWriter out = new StringWriter();
          new JsonSerializer.Builder(session, out).build().call();
          assertEquals("[1,{\"a\":2}]", out.toString());
        }
      }
    }
  }
}
