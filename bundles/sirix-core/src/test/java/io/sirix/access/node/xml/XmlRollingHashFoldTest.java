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
 * The rule this checks: the document root holds no hash of its own record, so its hash is the sum
 * over its children of (child hash × 77081), in wrapping 64-bit arithmetic. A getter that folded a
 * self-hash of the document root's own record into that value, or that answered a hash the record
 * does not hold, is rejected.
 *
 * <p>
 * The document is built with single inserts only, because the hash pass after a subtree import adds
 * to the ancestors by a different rule.
 */
final class XmlRollingHashFoldTest {

  /** The rolling hash's multiplier, applied to each child's hash at its parent. */
  private static final long PRIME = 77081L;

  private static final String RESOURCE = "resource";

  @TempDir
  private Path directory;

  @Test
  @DisplayName("the document root's hash is the fold of its children's hashes, after inserts and after a remove")
  void theDocumentRootHashFoldsItsChildren() {
    final Path path = directory.resolve("rolling");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (final var database = Databases.openXmlDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                   .storageType(StorageType.FILE_CHANNEL)
                                                   .hashKind(HashType.ROLLING)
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
    assertEquals(fold, stored, "the document root's hash must be the fold of its children's hashes " + context);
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
