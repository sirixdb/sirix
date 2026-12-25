package io.sirix.service.validtime;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.service.json.shredder.JsonShredder;

import java.nio.file.Path;
import java.util.function.UnaryOperator;

/**
 * One stored JSON resource with the bounds {@code validFrom} and {@code validTo} and one writer,
 * for tests of the valid-time split.
 */
final class JsonRecords implements AutoCloseable {
  static final String RESOURCE = "records";

  final Path path;
  final Database<JsonResourceSession> database;
  final JsonResourceSession session;
  JsonNodeTrx wtx;

  /** Stores {@code json} as revision 1. */
  JsonRecords(final Path path, final String json) {
    this(path, json, UnaryOperator.identity());
  }

  JsonRecords(final Path path, final String json, final UnaryOperator<ResourceConfiguration.Builder> configuration) {
    this.path = path;
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    database = Databases.openJsonDatabase(path);
    database.createResource(
        configuration.apply(ResourceConfiguration.newBuilder(RESOURCE).validTimePaths("validFrom", "validTo")).build());
    session = database.beginResourceSession(RESOURCE);
    wtx = session.beginNodeTrx();
    wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json));
  }

  /** Replaces a writer that a test has closed. */
  void reopenWriter() {
    wtx = session.beginNodeTrx();
  }

  /** Gives up what the writer has not committed. */
  @Override
  public void close() {
    wtx.rollback();
    wtx.close();
    session.close();
    database.close();
  }
}
