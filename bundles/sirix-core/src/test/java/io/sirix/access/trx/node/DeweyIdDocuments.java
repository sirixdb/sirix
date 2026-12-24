/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.node;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.index.IndexType;
import io.sirix.io.StorageType;
import io.sirix.node.SirixDeweyID;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.settings.Fixed;

import java.nio.file.Path;
import java.util.HashSet;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Documents of both models that hold every node kind a cursor can stand on (JAPI-114). */
public enum DeweyIdDocuments {
  XML {
    @Override
    public Database<?> open(final Path path) {
      Databases.createXmlDatabase(new DatabaseConfiguration(path));
      return Databases.openXmlDatabase(path);
    }

    @Override
    public void insert(final NodeTrx writer, final int groups) {
      final StringBuilder document = new StringBuilder("<p:r xmlns:p=\"urn:p\" p:a=\"0\">");
      for (int i = 0; i < groups; i++) {
        document.append("<e xmlns:q=\"urn:q\" b=\"value ")
                .append(i)
                .append("\"><!--comment ")
                .append(i)
                .append("--><?target data ")
                .append(i)
                .append("?><f>text ")
                .append(i)
                .append("</f></e>");
      }
      ((XmlNodeTrx) writer).insertSubtreeAsFirstChild(
          XmlShredder.createStringReader(document.append("</p:r>").toString()), XmlNodeTrx.Commit.No);
    }
  },

  JSON {
    @Override
    public Database<?> open(final Path path) {
      Databases.createJsonDatabase(new DatabaseConfiguration(path));
      return Databases.openJsonDatabase(path);
    }

    @Override
    public void insert(final NodeTrx writer, final int groups) {
      final StringBuilder document = new StringBuilder("[0");
      for (int i = 0; i < groups; i++) {
        document.append(",{\"object\":{\"number\":")
                .append(i)
                .append("},\"array\":[")
                .append(i)
                .append(",\"string ")
                .append(i)
                .append("\",true,null,[],{}],\"string\":\"value ")
                .append(i)
                .append("\",\"boolean\":false,\"null\":null}");
      }
      ((JsonNodeTrx) writer).insertSubtreeAsFirstChild(JsonShredder.createStringReader(document.append(']').toString()),
          JsonNodeTrx.Commit.NO);
    }
  };

  /** Name of the resource every document lives in. */
  public static final String RESOURCE = "resource";

  /** Creates and opens an empty database of this model. */
  public abstract Database<?> open(Path path);

  /** Inserts a document with {@code groups} subtrees, each of every node kind, without committing. */
  public abstract void insert(NodeTrx writer, int groups);

  /** Creates the resource with or without stored DeweyIDs. */
  public static ResourceSession<?, ?> createResource(final Database<?> database, final boolean deweyIds) {
    database.createResource(
        ResourceConfiguration.newBuilder(RESOURCE).storageType(StorageType.FILE_CHANNEL).useDeweyIDs(deweyIds).build());
    return database.beginResourceSession(RESOURCE);
  }

  /** A cursor of either model, for tests that only move and read. */
  public static NodeCursor cursor(final NodeReadOnlyTrx transaction) {
    return (NodeCursor) transaction;
  }

  /**
   * Moves to every node of the document, in key order, backwards and in jumps, and compares the
   * DeweyID of the cursor with the stored one, which the storage engine reads from the page without a
   * cursor. The stored DeweyIDs themselves must be distinct and describe the tree: every node lies
   * below its parent. The cursor is left where it was.
   *
   * @param transaction a transaction on a resource that stores DeweyIDs
   * @return the number of nodes of the document
   */
  public static int assertEveryCursorPositionHasItsStoredDeweyId(final NodeReadOnlyTrx transaction) {
    final NodeCursor cursor = cursor(transaction);
    final long position = cursor.getNodeKey();
    final int keys = (int) transaction.getMaxNodeKey() + 1;
    final SirixDeweyID[] stored = new SirixDeweyID[keys];
    final Set<SirixDeweyID> distinct = new HashSet<>();
    for (int key = 0; key < keys; key++) {
      if (cursor.moveTo(key)) {
        stored[key] = storedDeweyId(transaction, key);
        assertNotNull(stored[key], "node " + key);
        assertTrue(distinct.add(stored[key]), "node " + key + " shares its DeweyID " + stored[key]);
      }
    }
    for (int i = 0; i < 3 * keys; i++) {
      final int key = i < keys
          ? i
          : i < 2 * keys
              ? 2 * keys - 1 - i
              : (int) ((i * 7919L) % keys);
      if (stored[key] == null) {
        continue;
      }
      assertTrue(cursor.moveTo(key));
      assertEquals(stored[key], transaction.getDeweyID(), "node " + key + " of kind " + cursor.getKind());
      final long parent = cursor.getParentKey();
      if (parent != Fixed.NULL_NODE_KEY.getStandardProperty()) {
        assertTrue(stored[(int) parent].isAncestorOf(stored[key]), "node " + key + " must lie below its parent");
      }
    }
    assertTrue(cursor.moveTo(position));
    return distinct.size();
  }

  /** The DeweyID stored for a node, read by the storage engine without a cursor. */
  public static SirixDeweyID storedDeweyId(final NodeReadOnlyTrx transaction, final long nodeKey) {
    final DataRecord node = transaction.getStorageEngineReader().getRecord(nodeKey, IndexType.DOCUMENT, -1);
    return node.getDeweyID();
  }

  /** Begins the write transaction of a session of either model. */
  public static NodeTrx beginWriter(final ResourceSession<?, ?> session) {
    return switch (session) {
      case XmlResourceSession xml -> xml.beginNodeTrx();
      case JsonResourceSession json -> json.beginNodeTrx();
      default -> throw new AssertionError(session.getClass());
    };
  }
}
