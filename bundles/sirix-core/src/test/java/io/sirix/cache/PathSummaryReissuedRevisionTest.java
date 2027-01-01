/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.cache;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.index.path.summary.PathSummaryReader;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.BitSet;
import java.util.HashMap;
import java.util.List;
import java.util.function.BiConsumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-404: a truncate frees revision numbers and the next commit takes them again. The path summary
 * that was read under such a number, and is still in memory, does not answer for the new revision.
 */
@Verifies("TXN-404")
final class PathSummaryReissuedRevisionTest {

  private static final List<String> NAMES = List.of("first", "second", "third");

  @TempDir
  Path directory;

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  @Test
  void anXmlRevisionNumberAnswersWithThePathsOfTheCommitThatTookItLast() {
    final Path path = directory.resolve("xml");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (final var database = Databases.openXmlDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("resource").build());
      try (final var session = database.beginResourceSession("resource")) {
        try (final XmlNodeTrx writer = session.beginNodeTrx()) {
          writer.insertElementAsFirstChild(new QNm("r"));
          writer.commit();
        }
        reissue(session, (final XmlNodeTrx writer, final String name) -> {
          writer.moveToFirstChild();
          writer.insertElementAsFirstChild(new QNm(name));
        });
      }
    }
  }

  @Test
  void aJsonRevisionNumberAnswersWithThePathsOfTheCommitThatTookItLast() {
    final Path path = directory.resolve("json");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final var database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("resource").build());
      try (final var session = database.beginResourceSession("resource")) {
        try (final JsonNodeTrx writer = session.beginNodeTrx()) {
          writer.insertObjectAsFirstChild();
          writer.commit();
        }
        reissue(session, (final JsonNodeTrx writer, final String name) -> {
          writer.moveToFirstChild();
          writer.insertObjectRecordAsFirstChild(name, new StringValue("value"));
        });
      }
    }
  }

  /** Writes revision 2 three times, each time with another name, and asks it for its paths. */
  private static <W extends NodeTrx & NodeCursor> void reissue(final ResourceSession<?, W> session,
      final BiConsumer<W, String> edit) {
    for (final String name : NAMES) {
      try (final W writer = session.beginNodeTrx()) {
        edit.accept(writer, name);
        writer.commit();
      }
      assertEquals(2, session.getMostRecentRevisionNumber());
      try (final PathSummaryReader summary = session.openPathSummary(2)) {
        for (final String other : NAMES) {
          final BitSet paths = summary.match(new QNm(other), 0);
          assertEquals(other.equals(name), !paths.isEmpty(), () -> other + " in the revision of " + name);
        }
      }
      try (final W writer = session.beginNodeTrx()) {
        writer.truncateTo(1);
      }
    }
  }

  /** Only the summaries of the resource, or of the database, that is cleared are forgotten. */
  @Test
  void theSummariesOfOtherResourcesStay() {
    final BufferManager buffers = Databases.getGlobalBufferManager();
    final var cache = buffers.getPathSummaryCache();
    final List<PathSummaryCacheKey> keys = List.of(new PathSummaryCacheKey(-71, 1, 1),
        new PathSummaryCacheKey(-71, 1, 2), new PathSummaryCacheKey(-71, 2, 1), new PathSummaryCacheKey(-72, 1, 1));
    final var summary = new PathSummaryData(null, null, new HashMap<>(), null);
    keys.forEach(key -> cache.put(key, summary));

    buffers.clearCachesForResource(-71, 1);
    assertEquals(List.of(false, false, true, true), keys.stream().map(key -> cache.get(key) != null).toList());
    buffers.clearCachesForDatabase(-71);
    assertEquals(List.of(false, false, false, true), keys.stream().map(key -> cache.get(key) != null).toList());
    cache.remove(keys.getLast());
    assertTrue(cache.getAll(keys).isEmpty());
  }
}
