package io.sirix.service.json.serialize;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.service.json.serialize.JsonReadModel.Read;
import io.sirix.service.json.shredder.JsonShredder;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.StringWriter;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;

/** One stored document and the serializers that answer a REST-224 read of it. */
public final class JsonReadFixture implements AutoCloseable {
  private final Path path;
  private final Database<JsonResourceSession> database;
  private final JsonResourceSession session;

  /** Imports the document as revision 1 and commits revision 2 without a change. */
  JsonReadFixture(final Path path, final String document) {
    this.path = path;
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    database = Databases.openJsonDatabase(path);
    database.createResource(ResourceConfiguration.newBuilder("res").build());
    session = database.beginResourceSession("res");
    try (final var writer = session.beginNodeTrx()) {
      insert(writer, document);
      writer.commit();
      writer.commit();
    }
  }

  /** Opens the resource {@code res} an earlier session left in the database. */
  JsonReadFixture(final Path path) {
    this.path = path;
    database = Databases.openJsonDatabase(path);
    session = database.beginResourceSession("res");
  }

  /**
   * Makes the document, a container or a scalar, the content of an empty resource without a commit.
   */
  public static void insert(final JsonNodeTrx writer, final String document) {
    final var reader = JsonShredder.createStringReader(document);
    try {
      switch (reader.peek()) {
        case BOOLEAN -> writer.insertBooleanValueAsFirstChild(reader.nextBoolean());
        case NULL -> writer.insertNullValueAsFirstChild();
        case NUMBER -> writer.insertNumberValueAsFirstChild(new BigDecimal(reader.nextString()));
        case STRING -> writer.insertStringValueAsFirstChild(reader.nextString());
        default -> writer.insertSubtreeAsFirstChild(reader, JsonNodeTrx.Commit.NO);
      }
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /** The answer of the serializer the REST route and the CLI choose for this read. */
  String answer(final Read read, final boolean bytes, final int... revisions) {
    final var stream = new ByteArrayOutputStream();
    final var writer = new StringWriter();
    if (read.nextTopLevelNodes() == null) {
      whole(read, bytes
          ? JsonSerializer.newBuilder(session, stream, revisions)
          : JsonSerializer.newBuilder(session, writer, revisions));
    } else {
      page(read, bytes
          ? JsonRecordSerializer.newBuilder(session, read.nextTopLevelNodes(), stream, revisions)
          : JsonRecordSerializer.newBuilder(session, read.nextTopLevelNodes(), writer, revisions));
    }
    return bytes
        ? stream.toString(StandardCharsets.UTF_8)
        : writer.toString();
  }

  private static void whole(final Read read, final JsonSerializer.Builder builder) {
    builder.startNodeKey(read.nodeId());
    switch (read.withMetaData()) {
      case NODE_KEY -> builder.withNodeKeyMetaData(true);
      case NODE_KEY_AND_CHILD_COUNT -> builder.withNodeKeyAndChildCountMetaData(true);
      case FULL -> builder.withMetaData(true);
      case NONE -> {
        // No metadata is the default of the builder.
      }
    }
    if (read.maxLevel() != null) {
      builder.maxLevel(read.maxLevel());
    }
    if (read.maxChildren() != null) {
      builder.maxChildren(read.maxChildren());
    }
    if (read.numberOfNodes() != null) {
      builder.numberOfNodes(read.numberOfNodes());
    }
    if (read.prettyPrint()) {
      builder.prettyPrint();
    }
    builder.build().call();
  }

  private static void page(final Read read, final JsonRecordSerializer.Builder builder) {
    builder.rootNodeKey(read.nodeId());
    if (read.startNodeKey() != null) {
      builder.startNodeKey(read.startNodeKey());
    }
    switch (read.withMetaData()) {
      case NODE_KEY -> builder.withNodeKeyMetaData(true);
      case NODE_KEY_AND_CHILD_COUNT -> builder.withNodeKeyAndChildCountMetaData(true);
      case FULL -> builder.withMetaData(true);
      case NONE -> {
        // No metadata is the default of the builder.
      }
    }
    if (read.maxLevel() != null) {
      builder.maxLevel(read.maxLevel());
    }
    if (read.maxChildren() != null) {
      builder.maxChildren(read.maxChildren());
    }
    if (read.numberOfNodes() != null) {
      builder.numberOfNodes(read.numberOfNodes());
    }
    if (read.prettyPrint()) {
      builder.prettyPrint();
    }
    builder.build().call();
  }

  @Override
  public void close() {
    session.close();
    database.close();
    Databases.removeDatabase(path);
  }
}
