/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */

package io.sirix.access.node.xml;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.io.StorageType;
import io.sirix.node.Bytes;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The stored hash of an XML document root under {@link HashType#ROLLING}.
 *
 * <p>
 * TXN-909 includes the document root's own fields exactly once, alongside the weighted sum of its
 * children's hashes. Compute both terms independently in the committed reader.
 */
final class XmlRollingHashFoldTest {

  /** The rolling hash's multiplier, applied to each child's hash at its parent. */
  private static final long PRIME = 77081L;

  private static final String RESOURCE = "resource";

  @TempDir
  private Path directory;

  @Test
  void countsWithoutHashesIncludeTheTextRemovedByCoalescence() {
    final Path path = directory.resolve("counts");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (final var database = Databases.openXmlDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                   .storageType(StorageType.FILE_CHANNEL)
                                                   .hashType(HashType.NONE)
                                                   .descendantCounts(true)
                                                   .build());
      try (final var session = database.beginResourceSession(RESOURCE)) {
        final long root;
        final long tail;
        try (final var writer = session.beginNodeTrx()) {
          writer.insertElementAsFirstChild(new QNm("root"));
          root = writer.getNodeKey();
          writer.insertTextAsFirstChild("left");
          final long left = writer.getNodeKey();
          writer.insertElementAsRightSibling(new QNm("separator"));
          final long separator = writer.getNodeKey();
          writer.insertTextAsRightSibling("right");
          writer.insertElementAsRightSibling(new QNm("tail"));
          tail = writer.getNodeKey();
          assertTrue(writer.moveTo(separator));
          writer.remove();
          assertTrue(writer.moveTo(tail));
          assertEquals(left, writer.getLeftSiblingKey());
          assertTrue(writer.moveTo(root));
          assertEquals(2, writer.getDescendantCount());
          writer.commit();
        }
        try (final var reader = session.beginNodeReadOnlyTrx()) {
          assertEquals(3, reader.getDescendantCount());
          assertTrue(reader.moveTo(root));
          assertTrue(reader.moveToFirstChild());
          assertEquals("leftright", reader.getValue());
          assertEquals(tail, reader.getRightSiblingKey());
        }
      }
    }
  }

  @Test
  @DisplayName("the document root includes its own hash and the fold of its children, after inserts and after a remove")
  void theDocumentRootHashFoldsItsChildren() {
    final Path path = directory.resolve("rolling");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (final var database = Databases.openXmlDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                   .storageType(StorageType.FILE_CHANNEL)
                                                   .hashType(HashType.ROLLING)
                                                   .build());
      try (final var session = database.beginResourceSession(RESOURCE)) {
        final long removedKey;
        try (final var writer = session.beginNodeTrx()) {
          writer.insertCommentAsFirstChild("a comment before the root element");
          writer.insertElementAsRightSibling(new QNm("r"));
          final long rootElementKey = writer.getNodeKey();
          writer.insertPIAsRightSibling("pi", "after the root element");

          writer.moveTo(rootElementKey);
          writer.insertElementAsFirstChild(new QNm("a"));
          final long aKey = writer.getNodeKey();
          writer.insertElementAsRightSibling(new QNm("b"));
          removedKey = writer.getNodeKey();
          writer.moveTo(aKey);
          writer.insertTextAsFirstChild("text below a");
          writer.commit();
        }

        try (final var reader = session.beginNodeReadOnlyTrx()) {
          assertRootHashFoldsItsChildren(reader, "after the inserts");
        }

        try (final var writer = session.beginNodeTrx()) {
          assertTrue(writer.moveTo(removedKey));
          writer.remove();
          writer.commit();
        }

        try (final var reader = session.beginNodeReadOnlyTrx()) {
          assertRootHashFoldsItsChildren(reader, "after removing an element below the root element");
        }
      }
    }
  }

  private static void assertRootHashFoldsItsChildren(final XmlNodeReadOnlyTrx reader, final String context) {
    final long fold = foldOfTheChildrenOfTheDocumentRoot(reader);
    assertTrue(reader.moveToDocumentRoot());
    final long stored = reader.getHash();
    assertNotEquals(0L, stored, "the document root must hold a hash " + context);
    try (final var bytes = Bytes.elasticHeapByteBuffer()) {
      assertEquals(reader.getNode().computeHash(bytes) + fold, stored, "TXN-909 document hash " + context);
    }
  }

  private static long foldOfTheChildrenOfTheDocumentRoot(final XmlNodeReadOnlyTrx reader) {
    assertTrue(reader.moveToDocumentRoot());
    assertTrue(reader.moveToFirstChild(), "the document root must have children for the fold to mean anything");
    long fold = 0L;
    do {
      fold += reader.getHash() * PRIME;
    } while (reader.moveToRightSibling());
    return fold;
  }
}
