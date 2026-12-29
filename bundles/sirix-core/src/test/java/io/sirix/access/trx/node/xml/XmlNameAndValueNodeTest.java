package io.sirix.access.trx.node.xml;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.node.interfaces.immutable.ImmutableNameNode;
import io.sirix.node.interfaces.immutable.ImmutableValueNode;
import io.sirix.utils.NamePageHash;
import io.sirix.service.xml.shredder.XmlShredder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * The current node as a node with a name or with a value: the kinds that have one answer with it, also
 * after the cursor has moved on, and the others are refused.
 */
final class XmlNameAndValueNodeTest {
  @TempDir
  Path directory;

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  @Test
  void aNodeAnswersWithItsNameAndItsValueAfterTheCursorHasMoved() {
    Databases.createXmlDatabase(new DatabaseConfiguration(directory));
    try (final var database = Databases.openXmlDatabase(directory)) {
      database.createResource(ResourceConfiguration.newBuilder("res").build());
      try (final var session = database.beginResourceSession("res"); final var writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader("<r a='one'>two<!--three--><?p four?></r>"),
            XmlNodeTrx.Commit.No);
        writer.commit();
      }
    }
    Databases.clearGlobalCaches();
    try (final var database = Databases.openXmlDatabase(directory);
        final var session = database.beginResourceSession("res");
        final var reader = session.beginNodeReadOnlyTrx()) {
      reader.moveToDocumentRoot();
      noValue(reader);
      assertThrows(IllegalStateException.class, reader::getNameNode);

      reader.moveToFirstChild();
      noValue(reader);
      final ImmutableNameNode element = reader.getNameNode();
      reader.moveToAttribute(0);
      final ImmutableNameNode attribute = reader.getNameNode();
      final List<ImmutableValueNode> values = new ArrayList<>(List.of(reader.getValueNode()));
      reader.moveToParent();
      reader.moveToFirstChild();
      values.add(reader.getValueNode());
      assertThrows(IllegalStateException.class, reader::getNameNode);
      reader.moveToRightSibling();
      values.add(reader.getValueNode());
      reader.moveToRightSibling();
      values.add(reader.getValueNode());
      reader.moveToDocumentRoot();

      final List<String> expected = List.of("one", "two", "three", "four");
      for (int i = 0; i < expected.size(); i++) {
        assertEquals(expected.get(i), values.get(i).getValue());
        assertArrayEquals(expected.get(i).getBytes(StandardCharsets.UTF_8), values.get(i).getRawValue());
      }
      assertEquals(NamePageHash.generateHashForString("r"), element.getLocalNameKey());
      assertEquals(NamePageHash.generateHashForString("a"), attribute.getLocalNameKey());
    }
  }

  private static void noValue(final XmlNodeReadOnlyTrx reader) {
    assertThrows(IllegalStateException.class, reader::getValueNode);
  }
}
