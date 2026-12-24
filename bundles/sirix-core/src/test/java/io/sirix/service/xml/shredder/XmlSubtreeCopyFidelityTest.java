/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */

package io.sirix.service.xml.shredder;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * A subtree copy reproduces its source node by node: the boundary white space of a text, a text
 * that holds only white space and the document order of the attributes are kept. The document
 * importer keeps trimming its character data, which is not covered here.
 */
final class XmlSubtreeCopyFidelityTest {

  @TempDir
  Path directory;

  @Test
  void copyKeepsBoundaryWhitespaceOfText() {
    assertCopiedTextEquals("boundary", "  a  ");
  }

  @Test
  void copyKeepsTextThatHoldsOnlyWhitespace() {
    assertCopiedTextEquals("blank", "   ");
  }

  @Test
  void copyKeepsAttributeOrder() {
    final Path databasePath = directory.resolve("attributes");
    Databases.createXmlDatabase(new DatabaseConfiguration(databasePath));
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(databasePath)) {
      database.createResource(ResourceConfiguration.newBuilder("data").build());
      try (final XmlResourceSession session = database.beginResourceSession("data");
          final XmlNodeTrx writer = session.beginNodeTrx()) {
        writer.insertElementAsFirstChild(new QNm("root"));
        final long record = writer.insertElementAsFirstChild(new QNm("record")).getNodeKey();
        writer.insertAttribute(new QNm("z"), "1");
        writer.moveToParent();
        writer.insertAttribute(new QNm("a"), "2");
        writer.moveToParent();
        writer.insertAttribute(new QNm("m"), "3");
        writer.moveToParent();
        writer.commit();

        try (final XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
          reader.moveTo(record);
          writer.moveTo(record);
          writer.copySubtreeAsRightSibling(reader);
        }
        writer.commit();

        writer.moveTo(record);
        writer.moveToRightSibling();
        assertEquals("z,a,m", attributeNames(writer));
      }
    } finally {
      Databases.removeDatabase(databasePath);
    }
  }

  private void assertCopiedTextEquals(final String databaseName, final String text) {
    final Path databasePath = directory.resolve(databaseName);
    Databases.createXmlDatabase(new DatabaseConfiguration(databasePath));
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(databasePath)) {
      database.createResource(ResourceConfiguration.newBuilder("data").build());
      try (final XmlResourceSession session = database.beginResourceSession("data");
          final XmlNodeTrx writer = session.beginNodeTrx()) {
        writer.insertElementAsFirstChild(new QNm("root"));
        final long record = writer.insertElementAsFirstChild(new QNm("record")).getNodeKey();
        writer.insertTextAsFirstChild(text);
        writer.commit();

        try (final XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
          reader.moveTo(record);
          writer.moveTo(record);
          writer.copySubtreeAsRightSibling(reader);
        }
        writer.commit();

        writer.moveTo(record);
        writer.moveToRightSibling();
        writer.moveToFirstChild();
        assertEquals(text, writer.getValue());
      }
    } finally {
      Databases.removeDatabase(databasePath);
    }
  }

  /**
   * Local names of the attributes of the current element, in document order.
   */
  private static String attributeNames(final XmlNodeReadOnlyTrx rtx) {
    final StringBuilder names = new StringBuilder();
    final int count = rtx.getAttributeCount();
    final long element = rtx.getNodeKey();
    for (int i = 0; i < count; i++) {
      rtx.moveToAttribute(i);
      if (i > 0) {
        names.append(',');
      }
      names.append(rtx.getName().getLocalName());
      rtx.moveTo(element);
    }
    return names.toString();
  }
}
