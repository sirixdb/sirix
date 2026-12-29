/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.service.xml.shredder;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.exception.SirixUsageException;
import io.sirix.service.xml.serialize.XmlSerializer;
import io.sirix.spec.Verifies;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** An import keeps every node, and a refused name or namespace changes nothing (TXN-921). */
final class XmlImportExactnessTest {

  @TempDir
  Path directory;

  private Database<XmlResourceSession> database;
  private XmlResourceSession session;

  @BeforeEach
  void open() {
    final Path path = directory.resolve("store");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    database = Databases.openXmlDatabase(path);
    database.createResource(ResourceConfiguration.newBuilder("data").build());
    session = database.beginResourceSession("data");
  }

  @AfterEach
  void close() {
    session.close();
    database.close();
  }

  private String print(final int revision) {
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    XmlSerializer.newBuilder(session, out, revision).build().call();
    return out.toString(StandardCharsets.UTF_8);
  }

  @ParameterizedTest
  @ValueSource(strings = {"<r><!----></r>", "<r><!----><a/><!----><!--x--><!----></r>", "<r>a<!---->b</r>",
      "<r><a><!----></a><!----></r>"})
  @Verifies("TXN-921")
  void anEmptyCommentIsKept(final String document) {
    try (final XmlNodeTrx writer = session.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(document), XmlNodeTrx.Commit.No);
      writer.commit();
    }
    assertEquals(document, print(1));
  }

  /** A string holds chars already: no declared encoding may change them. */
  @ParameterizedTest
  @ValueSource(strings = {"ISO-8859-1", "UTF-8", "UTF-16", "US-ASCII"})
  @Verifies("TXN-921")
  void aStringIsReadAsTheCharsItHolds(final String encoding) {
    final String declaration = "<?xml version='1.0' encoding='" + encoding + "'?>";
    try (final XmlNodeTrx writer = session.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(declaration + "<é a=\"日\">ä😀</é>"),
          XmlNodeTrx.Commit.No);
      writer.commit();
    }
    assertEquals("<é a=\"日\">ä😀</é>", print(1));
  }

  @ParameterizedTest
  @ValueSource(strings = {"<r>a\uD800b</r>", "<r a=\"\uDC00\"/>", "<r><!--\uD800--></r>", "<r><?p \uD800?></r>"})
  @Verifies("TXN-921")
  void halfASurrogatePairInAStringIsRefused(final String document) {
    try (final XmlNodeTrx writer = session.beginNodeTrx()) {
      assertThrows(RuntimeException.class,
          () -> writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(document), XmlNodeTrx.Commit.No));
      writer.rollback();
    }
    assertEquals(0, session.getMostRecentRevisionNumber());
  }

  /**
   * A name or content that XML cannot write is refused, so what is stored can be printed and parsed.
   */
  @Test
  @Verifies("TXN-921")
  void whatXmlCannotWriteIsRefused() {
    try (final XmlNodeTrx writer = session.beginNodeTrx()) {
      writer.insertElementAsFirstChild(new QNm("r"));
      final long root = writer.getNodeKey();
      for (final String local : new String[] {"", "a b", "1", "a\uD800", "<", "a?"}) {
        final QNm name = new QNm(local);
        assertThrows(RuntimeException.class, () -> writer.insertElementAsFirstChild(name));
        assertThrows(RuntimeException.class, () -> writer.insertAttribute(name, "v"));
        assertThrows(RuntimeException.class, () -> writer.insertPIAsFirstChild(local, "v"));
        assertThrows(RuntimeException.class, () -> writer.setName(name));
        assertEquals(root, writer.getNodeKey());
      }
      writer.insertPIAsFirstChild("p", "v?");
      final long instruction = writer.getNodeKey();
      assertThrows(SirixUsageException.class, () -> writer.setValue("a?>b"));
      assertThrows(RuntimeException.class, () -> writer.setName(new QNm("")));
      writer.moveTo(root);
      assertThrows(SirixUsageException.class, () -> writer.insertPIAsFirstChild("p", "a?>b"));
      writer.moveTo(instruction);
      writer.setValue("? >");
      writer.commit();
    }
    assertEquals("<r><?p ? >?></r>", print(1));
  }

  @Test
  @Verifies("TXN-921")
  void aRefusedNameOrNamespaceChangesNothing() {
    final String document = "<r xmlns:p=\"urn:p\" a=\"1\"><b/></r>";
    try (final XmlNodeTrx writer = session.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(document), XmlNodeTrx.Commit.No);
      final long root = writer.getNodeKey();
      final long records = writer.getMaxNodeKey();
      for (final String uri : new String[] {"urn:\u0001", "urn:\uD800", "urn:\uDC00x", "urn:\uFFFE"}) {
        final QNm name = new QNm(uri, "q", "n");
        assertThrows(RuntimeException.class, () -> writer.insertElementAsFirstChild(name));
        assertThrows(RuntimeException.class, () -> writer.insertElementAsLeftSibling(name));
        assertThrows(RuntimeException.class, () -> writer.insertElementAsRightSibling(name));
        assertThrows(RuntimeException.class, () -> writer.insertAttribute(name, "v"));
        assertThrows(RuntimeException.class, () -> writer.insertNamespace(new QNm(uri, "q", "")));
        assertThrows(RuntimeException.class, () -> writer.setName(name));
        assertEquals(root, writer.getNodeKey());
      }
      // The prefix is bound to another namespace already.
      assertThrows(SirixUsageException.class, () -> writer.insertNamespace(new QNm("urn:other", "p", "")));
      assertEquals(root, writer.getNodeKey());
      assertEquals(records, writer.getMaxNodeKey());
      writer.commit();
    }
    assertEquals(document, print(1));
  }
}
