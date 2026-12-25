package io.sirix.access.node.xml;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.node.xml.XmlTrees.Element;
import io.sirix.access.node.xml.XmlTrees.Instruction;
import io.sirix.access.node.xml.XmlTrees.Tree;
import io.sirix.api.Database;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.exception.SirixIOException;
import io.sirix.exception.SirixUsageException;
import io.sirix.service.xml.serialize.XmlSerializer;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * JAPI-308 and JAPI-309 on single values: what XML cannot write is refused by every call that would
 * store it and changes nothing, and a string is read with the characters it has.
 */
class XmlWritableContentTest {

  private static final Tree UNCHANGED = root(new Instruction("t", "data"));

  @TempDir
  Path directory;

  private Database<XmlResourceSession> database;
  private XmlResourceSession session;
  private XmlNodeTrx writer;

  @BeforeEach
  void open() {
    final Path location = directory.resolve("database");
    Databases.createXmlDatabase(new DatabaseConfiguration(location));
    database = Databases.openXmlDatabase(location);
    database.createResource(ResourceConfiguration.newBuilder("resource").build());
    session = database.beginResourceSession("resource");
    writer = session.beginNodeTrx();
  }

  @AfterEach
  void close() {
    writer.rollback();
    writer.close();
    session.close();
    database.close();
  }

  @Verifies("JAPI-308")
  @ParameterizedTest
  @ValueSource(strings = {"?>", "a?>b", "a??>", "?>-"})
  void dataThatWouldEndTheInstructionIsRefused(final String data) {
    assertRefused(trx -> trx.insertPIAsLeftSibling("t", data));
    assertRefused(trx -> trx.insertPIAsRightSibling("t", data));
    assertRefused(trx -> trx.insertPIAsFirstChild("t", data));
    assertRefused(trx -> trx.setValue(data));
  }

  @Verifies("JAPI-308")
  @ParameterizedTest
  @ValueSource(strings = {"xml", "XML", "xMl"})
  void theReservedTargetIsRefused(final String target) {
    assertRefused(trx -> trx.insertPIAsLeftSibling(target, "data"));
    assertRefused(trx -> trx.insertPIAsRightSibling(target, "data"));
    assertRefused(trx -> trx.insertPIAsFirstChild(target, "data"));
    assertRefused(trx -> trx.setName(new QNm(target)));
  }

  @Verifies("JAPI-308")
  @ParameterizedTest
  @ValueSource(strings = {"", "?", "a?b>c", "a? >", ">", "-->", "xml"})
  void dataThatOnlyLooksLikeAnEndIsWrittenAndReadBack(final String data) {
    insertInstruction();
    writer.setValue(data);
    writer.insertPIAsLeftSibling("before", data).insertPIAsLeftSibling("first", data);
    writer.moveToParent();
    writer.moveToLastChild();
    writer.insertPIAsRightSibling("xml-stylesheet", data);
    writer.setName(new QNm("xmlx"));
    final Tree expected = root(new Instruction("first", data), new Instruction("before", data),
        new Instruction("t", data), new Instruction("xmlx", data));
    assertEquals(XmlTrees.exact(expected), XmlTrees.exact(stored()));
    assertEquals(XmlTrees.exact(expected), XmlTrees.exact(XmlTrees.parse(written())));
  }

  /**
   * Only a processing instruction ends at {@code ?>}; every other value may hold the two characters.
   */
  @Verifies("JAPI-308")
  @Test
  void otherValuesMayHoldTheEndOfAnInstruction() {
    final Tree expected = new Element(new QNm("root"), List.of(), List.of(new XmlTrees.Attribute(new QNm("xml"), "?>")),
        List.of(new XmlTrees.Text("?>"), new XmlTrees.Comment("?>")));
    writer.insertElementAsFirstChild(new QNm("root"));
    writer.insertAttribute(new QNm("xml"), "").setValue("?>").moveToParent();
    writer.insertTextAsFirstChild("x").setValue("?>");
    writer.insertCommentAsRightSibling("").setValue("?>");
    assertEquals(XmlTrees.exact(expected), XmlTrees.exact(stored()));
    assertEquals(XmlTrees.exact(expected), XmlTrees.exact(XmlTrees.parse(written())));
  }

  @Verifies("JAPI-309")
  @ParameterizedTest
  @ValueSource(strings = {"", "\ufeff", "<?xml version='1.0' encoding='UTF-8'?>",
      "<?xml version='1.0' encoding='ISO-8859-1'?>", "<?xml version='1.0' encoding='US-ASCII'?>",
      "<?xml version='1.0' encoding='UTF-16'?>", "\ufeff<?xml version='1.0' encoding='UTF-16'?>"})
  void aStringIsReadWithTheCharactersItHas(final String prolog) {
    final String text = "\u00e9 \ufeff \u20ac \ud83d\ude00";
    writer.insertSubtreeAsFirstChild(
        XmlShredder.createStringReader(prolog + "<root a='" + text + "'>" + text + "</root>"), XmlNodeTrx.Commit.No);
    assertEquals(XmlTrees.exact(new Element(new QNm("root"), List.of(),
        List.of(new XmlTrees.Attribute(new QNm("a"), text)), List.of(new XmlTrees.Text(text)))),
        XmlTrees.exact(stored()));
  }

  /** Encoding it to bytes first would store a question mark instead. */
  @Verifies("JAPI-309")
  @Test
  void aStringWithHalfASurrogatePairIsRefused() {
    assertThrows(SirixIOException.class,
        () -> writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader("<root>a\ud83d</root>"),
            XmlNodeTrx.Commit.No));
  }

  private void assertRefused(final Consumer<XmlNodeTrx> call) {
    writer.rollback();
    writer.moveToDocumentRoot();
    insertInstruction();
    final long key = writer.getNodeKey();
    assertThrows(SirixUsageException.class, () -> call.accept(writer));
    assertEquals(key, writer.getNodeKey(), "the cursor of the refused call");
    assertEquals(XmlTrees.exact(UNCHANGED), XmlTrees.exact(stored()));
  }

  /** {@code <root><?t data?></root>} with the cursor on the instruction. */
  private void insertInstruction() {
    writer.insertElementAsFirstChild(new QNm("root")).insertPIAsFirstChild("t", "data");
  }

  private Tree stored() {
    writer.moveToDocumentRoot();
    assertTrue(writer.moveToFirstChild());
    return XmlTrees.read(writer, writer.getNodeKey());
  }

  private String written() {
    writer.commit();
    final var out = new ByteArrayOutputStream();
    try (final XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
      new XmlSerializer.XmlSerializerBuilder(session, out, reader.getRevisionNumber()).build().call();
    }
    return out.toString(StandardCharsets.UTF_8);
  }

  private static Tree root(final Tree... children) {
    return new Element(new QNm("root"), List.of(), List.of(), List.of(children));
  }
}
