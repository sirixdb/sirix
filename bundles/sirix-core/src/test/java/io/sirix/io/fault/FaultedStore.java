/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.io.fault;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.io.StorageType;
import io.sirix.service.json.serialize.JsonSerializer;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.xml.serialize.XmlSerializer;
import io.sirix.service.xml.shredder.XmlShredder;
import io.brackit.query.atomic.QNm;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.StringWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.stream.Stream;

/**
 * One small JSON or XML resource for the unknown-commit-outcome tests ({@code spec: TXN-705}): the
 * same few operations for both document models, so one test body covers both commit paths.
 */
public final class FaultedStore {

  /** The document model of the resource. */
  public enum Flavor {
    JSON, XML
  }

  /** The name of the single resource. */
  public static final String RESOURCE = "resource";

  private FaultedStore() {
    throw new AssertionError("static utility");
  }

  /**
   * Creates a database with one resource whose revision 1 holds an empty container.
   *
   * @param database the database directory to create
   * @param flavor the document model
   * @param storageType the storage backend
   */
  public static void create(final Path database, final Flavor flavor, final StorageType storageType) {
    create(database, flavor, ResourceConfiguration.newBuilder(RESOURCE).storageType(storageType));
  }

  /**
   * The same with a resource configured by the caller.
   *
   * @param database the database directory to create
   * @param flavor the document model
   * @param resource the configuration of a resource named {@link #RESOURCE}
   */
  public static void create(final Path database, final Flavor flavor, final ResourceConfiguration.Builder resource) {
    final DatabaseConfiguration configuration = new DatabaseConfiguration(database);
    if (flavor == Flavor.JSON) {
      Databases.createJsonDatabase(configuration);
    } else {
      Databases.createXmlDatabase(configuration);
    }
    try (final Database<? extends ResourceSession<?, ?>> db = open(database, flavor)) {
      db.createResource(resource.build());
      try (final ResourceSession<?, ?> session = db.beginResourceSession(RESOURCE);
          final NodeTrx wtx = session.beginNodeTrx()) {
        if (wtx instanceof final JsonNodeTrx json) {
          json.insertArrayAsFirstChild();
        } else {
          ((XmlNodeTrx) wtx).insertElementAsFirstChild(new QNm("root"));
        }
        wtx.commit();
      }
    }
  }

  /**
   * Opens the database.
   *
   * @param database the database directory
   * @param flavor the document model it was created with
   * @return a handle of the database
   */
  public static Database<? extends ResourceSession<?, ?>> open(final Path database, final Flavor flavor) {
    return flavor == Flavor.JSON
        ? Databases.openJsonDatabase(database)
        : Databases.openXmlDatabase(database);
  }

  /**
   * One mutation: a new first child of the container.
   *
   * @param wtx the write transaction
   * @param value distinguishes the inserted node
   */
  public static void insert(final NodeTrx wtx, final int value) {
    if (wtx instanceof final JsonNodeTrx json) {
      json.moveToDocumentRoot();
      json.moveToFirstChild();
      json.insertNumberValueAsFirstChild(value);
    } else {
      final XmlNodeTrx xml = (XmlNodeTrx) wtx;
      xml.moveToDocumentRoot();
      xml.moveToFirstChild();
      xml.insertElementAsFirstChild(new QNm("v" + value));
    }
  }

  /**
   * One mutation where the cursor stands, without a cursor move before it: what a caller does who
   * goes on writing through a transaction whose commit just failed.
   *
   * @param wtx the write transaction
   */
  public static void mutateInPlace(final NodeTrx wtx) {
    if (wtx instanceof final JsonNodeTrx json) {
      json.remove();
    } else {
      ((XmlNodeTrx) wtx).remove();
    }
  }

  /**
   * One bulk insertion of {@code count} nodes below the container, which commits intermediately when
   * the transaction was begun with a node limit.
   *
   * @param wtx the write transaction
   * @param count the number of nodes below the inserted subtree root
   */
  public static void bulkInsert(final NodeTrx wtx, final int count) {
    if (wtx instanceof final JsonNodeTrx json) {
      final StringBuilder document = new StringBuilder("[");
      for (int index = 0; index < count; index++) {
        if (index > 0) {
          document.append(',');
        }
        document.append(index);
      }
      document.append(']');
      json.moveToDocumentRoot();
      json.moveToFirstChild();
      json.insertSubtreeAsFirstChild(JsonShredder.createStringReader(document.toString()), JsonNodeTrx.Commit.NO);
    } else {
      final XmlNodeTrx xml = (XmlNodeTrx) wtx;
      final StringBuilder document = new StringBuilder("<bulk>");
      for (int index = 0; index < count; index++) {
        document.append("<i").append(index).append("/>");
      }
      document.append("</bulk>");
      xml.moveToDocumentRoot();
      xml.moveToFirstChild();
      xml.insertSubtreeAsFirstChild(XmlShredder.createStringReader(document.toString()), XmlNodeTrx.Commit.No);
    }
  }

  /**
   * The serialized content of one revision.
   *
   * @param session a session of the resource
   * @param revision the revision to serialize
   * @return the document as text
   */
  public static String content(final ResourceSession<?, ?> session, final int revision) {
    if (session instanceof final JsonResourceSession json) {
      final StringWriter out = new StringWriter();
      JsonSerializer.newBuilder(json, out, revision).build().call();
      return out.toString();
    }
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    try {
      XmlSerializer.newBuilder((XmlResourceSession) session, out, revision).build().call();
    } catch (final RuntimeException failure) {
      throw failure;
    } catch (final Exception failure) {
      throw new IllegalStateException(failure);
    }
    return out.toString(StandardCharsets.UTF_8);
  }

  /**
   * Deletes a directory tree, best effort.
   *
   * @param root the directory to delete
   * @throws IOException if the tree cannot be listed
   */
  public static void deleteRecursive(final Path root) throws IOException {
    if (!Files.exists(root)) {
      return;
    }
    try (final Stream<Path> paths = Files.walk(root)) {
      paths.sorted(Comparator.reverseOrder()).forEach(path -> {
        try {
          Files.deleteIfExists(path);
        } catch (final IOException _) {
          // Best effort: a leftover temporary file must not fail the test.
        }
      });
    }
  }
}
