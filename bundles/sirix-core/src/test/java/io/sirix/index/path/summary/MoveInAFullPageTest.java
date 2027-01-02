/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.index.path.summary;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.cache.FrameSlotAllocator;
import io.sirix.service.xml.shredder.XmlShredder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import io.sirix.spec.Verifies;
import java.nio.file.Path;
import java.util.function.ObjIntConsumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-911: a move and a rename give the element and its attributes the path classes of the new
 * place, also when the new number of the class is longer than the old one and the page has to grow
 * for it.
 */
@Verifies("TXN-924")
final class MoveInAFullPageTest {

  /** The page is almost full at first, and so many changes fill it. */
  private static final int CHANGES = 400;
  private static final int FILLED = 36_000;
  /**
   * Documents that differ in length, so that in some of them it is the class of the element that does
   * not fit. A change writes some hundred bytes, and the record of the element is about 30 of them.
   */
  private static final int STEP = 8;
  private static final int DOCUMENTS = 40;

  @Test
  @DisplayName("TXN-911: an element that moves takes its attributes along while its page grows")
  void aMovedElementTakesItsAttributesAlong(@TempDir final Path directory) {
    repeat(directory, (writer, change) -> {
      assertTrue(writer.moveToDocumentRoot() && writer.moveToFirstChild());
      assertTrue(change % 2 == 0
          ? writer.moveToLastChild()
          : writer.moveToFirstChild());
      final long to = writer.getNodeKey();
      assertTrue(change % 2 == 0
          ? writer.moveToParent() && writer.moveToFirstChild() && writer.moveToFirstChild()
          : writer.moveToParent() && writer.moveToLastChild() && writer.moveToFirstChild());
      final long moved = writer.getNodeKey();
      writer.moveTo(to);
      writer.moveSubtreeToFirstChild(moved);
      assertTrue(writer.moveTo(moved));
    });
  }

  @Test
  @DisplayName("TXN-911: an element that is renamed takes its attributes along while its page grows")
  void aRenamedElementTakesItsAttributesAlong(@TempDir final Path directory) {
    repeat(directory, (writer, change) -> {
      assertTrue(writer.moveToDocumentRoot() && writer.moveToFirstChild() && writer.moveToFirstChild()
          && writer.moveToFirstChild());
      // A second element of the old name keeps the old class alive, so that the renamed one gets another.
      writer.setName(new QNm(change % 2 == 0
          ? "z"
          : "e"));
    });
  }

  /** What is read from a block after the page left it must not look right by chance. */
  @BeforeEach
  void overwriteReleasedMemory() {
    FrameSlotAllocator.setPoisonOnReleaseForTesting(true);
  }

  @AfterEach
  void leaveReleasedMemoryAlone() {
    FrameSlotAllocator.setPoisonOnReleaseForTesting(false);
  }

  private static void repeat(final Path directory, final ObjIntConsumer<XmlNodeTrx> change) {
    final Path path = directory.resolve("db");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (Database<XmlResourceSession> database = Databases.openXmlDatabase(path)) {
      for (int document = 0; document < DOCUMENTS; document++) {
        final String name = "r" + document;
        database.createResource(ResourceConfiguration.newBuilder(name).build());
        try (XmlResourceSession session = database.beginResourceSession(name);
            XmlNodeTrx writer = session.beginNodeTrx()) {
          writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(document(FILLED + STEP * document)),
              XmlNodeTrx.Commit.No);
          for (int i = 0; i < CHANGES; i++) {
            change.accept(writer, i);
            attributesBelowTheirElement(writer, name + ", change " + i);
          }
          writer.rollback();
        }
      }
    }
  }

  /**
   * 200 path classes, so that the number of a new one is a byte longer, and texts of a length that
   * stays in the page.
   */
  private static String document(final int filled) {
    final StringBuilder names = new StringBuilder();
    for (int i = 0; i < 200; i++) {
      names.append("<n")
           .append(i)
           .append('>')
           .append("x".repeat(filled / 200 + (i < filled % 200
               ? 1
               : 0)))
           .append("</n")
           .append(i)
           .append('>');
    }
    return "<r><a><e x='1' y='2'/><e x='3' y='4'/></a><m>" + names + "</m><b><e x='5' y='6'/><z x='7' y='8'/></b></r>";
  }

  private static void attributesBelowTheirElement(final XmlNodeTrx writer, final String where) {
    final long element = writer.getNodeKey();
    final long elementClass = writer.getPathNodeKey();
    for (int attribute = 0; attribute < 2; attribute++) {
      assertTrue(writer.moveToAttribute(attribute), where);
      assertTrue(writer.getPathSummary().moveTo(writer.getPathNodeKey()), where);
      assertEquals(elementClass, writer.getPathSummary().getParentKey(),
          where + ": class of attribute " + attribute + " below the class of its element");
      assertTrue(writer.moveTo(element));
    }
  }
}
