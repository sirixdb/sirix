/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.node;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * While a writer commits it accepts no change of a record, and a pre-commit hook runs inside the
 * commit. An import that commits by itself therefore refuses each change its hook tries, and leaves
 * the store that it leaves without a hook: the same records with the same hashes and counts.
 */
final class PreCommitHookChangesTest {
  private static final String XML = "<r><a>x</a><b n='1'><c/></b></r>";
  private static final String JSON = "{\"a\":[1,2],\"b\":{\"c\":null}}";

  @TempDir
  Path directory;

  private static ResourceConfiguration resource(final HashType hashes) {
    return ResourceConfiguration.newBuilder("data").hashType(hashes).build();
  }

  @ParameterizedTest
  @EnumSource(HashType.class)
  @Verifies("TXN-801")
  void anXmlImportCommitsWithoutTheChangesOfItsHook(final HashType hashes) {
    assertEquals(xml("alone", hashes, false), xml("with a hook", hashes, true));
  }

  @ParameterizedTest
  @EnumSource(HashType.class)
  @Verifies("TXN-801")
  void aJsonImportCommitsWithoutTheChangesOfItsHook(final HashType hashes) {
    assertEquals(json("alone", hashes, false), json("with a hook", hashes, true));
  }

  private String xml(final String name, final HashType hashes, final boolean hook) {
    final Path path = directory.resolve(name);
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(path)) {
      database.createResource(resource(hashes));
      try (final XmlResourceSession session = database.beginResourceSession("data")) {
        try (final XmlNodeTrx writer = session.beginNodeTrx()) {
          final AtomicInteger refused = new AtomicInteger();
          if (hook) {
            writer.addPreCommitHook(view -> {
              final Runnable[] changes = changes(writer);
              for (final Runnable change : changes) {
                writer.moveToDocumentRoot();
                writer.moveToFirstChild();
                writer.moveToFirstChild();
                assertThrows(IllegalStateException.class, change::run);
                refused.incrementAndGet();
              }
            });
          }
          writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(XML), XmlNodeTrx.Commit.Implicit);
          assertEquals(hook
              ? changes(writer).length
              : 0, refused.get());
        }
        assertEquals(1, session.getMostRecentRevisionNumber());
        final StringBuilder records = new StringBuilder();
        try (final XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
          for (long key = 0; key <= reader.getMaxNodeKey(); key++) {
            assertTrue(reader.moveTo(key));
            records.append(key).append(' ').append(reader.getKind()).append(' ').append(reader.getParentKey());
            records.append(' ').append(reader.getHash());
            if (reader.isStructuralNode()) {
              records.append(' ').append(reader.getChildCount()).append(' ').append(reader.getDescendantCount());
            }
            records.append('\n');
          }
        }
        return records.toString();
      }
    }
  }

  private static Runnable[] changes(final XmlNodeTrx writer) {
    return new Runnable[] {() -> writer.insertElementAsFirstChild(new QNm("e")),
        () -> writer.insertElementAsLeftSibling(new QNm("e")), () -> writer.insertElementAsRightSibling(new QNm("e")),
        () -> writer.insertTextAsFirstChild("t"), () -> writer.insertTextAsLeftSibling("t"),
        () -> writer.insertTextAsRightSibling("t"), () -> writer.insertCommentAsFirstChild("c"),
        () -> writer.insertPIAsRightSibling("p", "i"), () -> writer.insertAttribute(new QNm("b"), "v"),
        () -> writer.insertNamespace(new QNm("urn:n", "n", "")), () -> writer.setName(new QNm("z")), writer::remove,
        () -> writer.insertSubtreeAsRightSibling(XmlShredder.createStringReader(XML), XmlNodeTrx.Commit.No)};
  }

  private String json(final String name, final HashType hashes, final boolean hook) {
    final Path path = directory.resolve(name);
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(resource(hashes));
      try (final JsonResourceSession session = database.beginResourceSession("data")) {
        try (final JsonNodeTrx writer = session.beginNodeTrx()) {
          final AtomicInteger refused = new AtomicInteger();
          if (hook) {
            writer.addPreCommitHook(view -> {
              final Runnable[] changes = changes(writer);
              for (final Runnable change : changes) {
                writer.moveToDocumentRoot();
                writer.moveToFirstChild();
                writer.moveToFirstChild();
                assertThrows(IllegalStateException.class, change::run);
                refused.incrementAndGet();
              }
            });
          }
          writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(JSON), JsonNodeTrx.Commit.IMPLICIT);
          assertEquals(hook
              ? changes(writer).length
              : 0, refused.get());
        }
        assertEquals(1, session.getMostRecentRevisionNumber());
        final StringBuilder records = new StringBuilder();
        try (final JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
          for (long key = 0; key <= reader.getMaxNodeKey(); key++) {
            assertTrue(reader.moveTo(key));
            records.append(key).append(' ').append(reader.getKind()).append(' ').append(reader.getParentKey());
            records.append(' ').append(reader.getHash()).append(' ').append(reader.getChildCount());
            records.append(' ').append(reader.getDescendantCount()).append('\n');
          }
        }
        return records.toString();
      }
    }
  }

  private static Runnable[] changes(final JsonNodeTrx writer) {
    return new Runnable[] {writer::insertArrayAsFirstChild, writer::insertObjectAsFirstChild,
        () -> writer.insertStringValueAsFirstChild("s"), () -> writer.insertNumberValueAsFirstChild(7),
        () -> writer.insertBooleanValueAsLastChild(true), writer::insertNullValueAsLastChild,
        () -> writer.setObjectKeyName("z"), writer::remove,
        () -> writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(JSON), JsonNodeTrx.Commit.NO)};
  }
}
