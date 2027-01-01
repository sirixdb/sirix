/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.losssearch;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.Optional;
import java.util.Random;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * The shortest histories that show what the search for lost or wrong data found. Each test states
 * what the specification asks for and is disabled until the store does it; see
 * {@code LOSS-SEARCH.md}.
 */
final class LossSearchFindingsTest {

  @TempDir
  Path directory;
  private Path path;

  @BeforeEach
  void createDatabase() {
    path = directory.resolve("database");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
  }

  private void withSession(final ResourceConfiguration.Builder settings, final Consumer<JsonResourceSession> history) {
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(settings.build());
      try (JsonResourceSession session = database.beginResourceSession("resource")) {
        history.accept(session);
      }
    }
  }

  private static ResourceConfiguration.Builder settings() {
    return ResourceConfiguration.newBuilder("resource");
  }

  @Test
  @Disabled("LOSS-SEARCH.md finding 1: a commit without a message stores the message of an older commit")
  void aCommitWithoutAMessageHasNone() {
    withSession(settings(), session -> {
      try (JsonNodeTrx trx = session.beginNodeTrx()) {
        trx.insertArrayAsFirstChild().commit("first");
        trx.insertNullValueAsFirstChild().commit();
      }
      assertEquals(Optional.empty(), session.getHistory(2, 2).getFirst().getCommitMessage());
    });
  }

  @Test
  @Disabled("LOSS-SEARCH.md finding 2: a compressed XML text too long for its page cannot be read after the commit")
  void aLongCompressedXmlTextIsReadable() {
    final Path store = directory.resolve("xml");
    // Letters without a pattern, so that the compressed form is long as well.
    final String text = new Random(1).ints(5_000, 'a', 'z' + 1)
                                     .collect(StringBuilder::new, StringBuilder::appendCodePoint, StringBuilder::append)
                                     .toString();
    Databases.createXmlDatabase(new DatabaseConfiguration(store));
    try (Database<XmlResourceSession> database = Databases.openXmlDatabase(store)) {
      database.createResource(settings().useTextCompression(true).build());
      try (XmlResourceSession session = database.beginResourceSession("resource")) {
        try (XmlNodeTrx trx = session.beginNodeTrx()) {
          trx.insertElementAsFirstChild(new QNm("a")).insertTextAsFirstChild(text).commit();
        }
        try (XmlNodeReadOnlyTrx trx = session.beginNodeReadOnlyTrx()) {
          trx.moveToFirstChild();
          trx.moveToFirstChild();
          assertEquals(text, trx.getValue());
        }
      }
    }
  }
}
