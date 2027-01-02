/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.node.json;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

import static java.util.Objects.requireNonNull;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-404: a truncate frees revision numbers and the next commit takes them again. The names that
 * were read under such a number, and are still in memory, do not answer for the new revision.
 */
@Verifies("TXN-404")
final class NamesReissuedRevisionTest {

  private static final String RESOURCE = "members";

  @TempDir
  Path directory;

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  @Test
  void aRevisionNumberAnswersWithTheNamesOfTheCommitThatTookItLast() {
    final Path path = directory.resolve("reissued");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      assertTrue(database.createResource(ResourceConfiguration.newBuilder(RESOURCE).build()));
      try (JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
        try (JsonNodeTrx writer = session.beginNodeTrx()) {
          writer.insertObjectAsFirstChild();
          writer.commit();
        }
        for (final String name : new String[] {"first", "second", "third"}) {
          final long member;
          try (JsonNodeTrx writer = session.beginNodeTrx()) {
            assertTrue(writer.moveTo(1));
            writer.insertObjectRecordAsFirstChild(name, new StringValue("value"));
            member = writer.getNodeKey();
            writer.commit();
          }
          assertEquals(2, session.getMostRecentRevisionNumber());
          try (JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(2)) {
            assertTrue(reader.moveTo(member));
            assertEquals(name, requireNonNull(reader.getName()).getLocalName(), "the member of revision 2");
          }
          try (JsonNodeTrx writer = session.beginNodeTrx()) {
            writer.truncateTo(1);
          }
        }
      }
    }
  }
}
