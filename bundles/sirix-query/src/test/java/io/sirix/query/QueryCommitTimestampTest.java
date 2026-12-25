package io.sirix.query;

import io.brackit.query.Query;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.ResourceSession;
import io.sirix.api.RevisionInfo;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.query.SirixQueryContext.CommitStrategy;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.node.BasicXmlDBStore;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import java.nio.file.Path;
import java.time.Instant;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * REST-223 for the automatic commit of an updating query: the commit records the timestamp of the
 * context, or the query fails and publishes nothing. The stores are closed before the history is
 * read, because the close of the JSON store commits what an open writer still holds.
 */
final class QueryCommitTimestampTest {
  private static final Instant PAST = Instant.parse("2020-01-01T00:00:00.123456Z");

  @TempDir
  Path directory;

  @ParameterizedTest(name = "xml {0}, custom timestamps {1}, {2}")
  @CsvSource({"false,true,2020-01-01T00:00:00.123456Z,", "true,true,2020-01-01T00:00:00.123456Z,",
      "false,true,2999-01-01T00:00:00Z,future", "true,true,2999-01-01T00:00:00Z,future",
      "false,false,2020-01-01T00:00:00.123456Z,doc", "true,false,2020-01-01T00:00:00.123456Z,doc",
      "false,true,-999999999-01-01T00:00:00Z,-999999999", "true,true,-999999999-01-01T00:00:00Z,-999999999"})
  @Verifies("REST-223")
  void anUpdatingQueryRecordsItsTimestampOrPublishesNothing(final boolean xml, final boolean custom,
      final Instant timestamp, final String refusal) {
    create(xml, custom);
    try (final BasicJsonDBStore json = BasicJsonDBStore.newBuilder().location(directory).build();
        final BasicXmlDBStore nodes = BasicXmlDBStore.newBuilder().location(directory).build();
        final SirixCompileChain chain = SirixCompileChain.createWithNodeAndJsonStore(nodes, json);
        final SirixQueryContext context = SirixQueryContext.createWithJsonStoreAndNodeStoreAndCommitStrategy(nodes,
            json, CommitStrategy.AUTO, "message", timestamp)) {
      final Query query = new Query(chain, xml
          ? "delete node xn:doc('db','doc')/r/b"
          : "delete json jn:doc('db','doc')[1]");
      if (refusal == null) {
        query.execute(context);
      } else {
        final IllegalArgumentException failure =
            assertThrows(IllegalArgumentException.class, () -> query.execute(context));
        assertTrue(failure.getMessage().contains(refusal), failure.getMessage());
      }
    }
    Databases.clearGlobalCaches();

    try (final Database<?> database = xml
        ? Databases.openXmlDatabase(database())
        : Databases.openJsonDatabase(database());
        final ResourceSession<?, ?> session = database.beginResourceSession("doc")) {
      final RevisionInfo last = session.getHistory(1).getFirst();
      if (refusal == null) {
        assertEquals(2, last.getRevision());
        assertEquals("message", last.getCommitMessage().orElse(null));
        assertEquals(PAST, last.getRevisionTimestamp());
      } else {
        assertEquals(1, last.getRevision());
      }
    }
  }

  private Path database() {
    return directory.resolve("db");
  }

  private void create(final boolean xml, final boolean custom) {
    final ResourceConfiguration resource =
        ResourceConfiguration.newBuilder("doc").customCommitTimestamps(custom).build();
    final Instant created = custom
        ? Instant.parse("2019-01-01T00:00:00Z")
        : null;
    if (xml) {
      Databases.createXmlDatabase(new DatabaseConfiguration(database()));
      try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(database())) {
        database.createResource(resource);
        try (final XmlResourceSession session = database.beginResourceSession("doc");
            final XmlNodeTrx trx = session.beginNodeTrx()) {
          trx.insertSubtreeAsFirstChild(XmlShredder.createStringReader("<r><a/><b/></r>"), XmlNodeTrx.Commit.No);
          trx.commit(null, created);
        }
      }
    } else {
      Databases.createJsonDatabase(new DatabaseConfiguration(database()));
      try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(database())) {
        database.createResource(resource);
        try (final JsonResourceSession session = database.beginResourceSession("doc");
            final JsonNodeTrx trx = session.beginNodeTrx()) {
          trx.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[1,2]"), JsonNodeTrx.Commit.NO);
          trx.commit(null, created);
        }
      }
    }
  }
}
