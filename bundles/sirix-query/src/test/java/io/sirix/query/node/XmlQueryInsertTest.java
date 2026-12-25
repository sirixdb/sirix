package io.sirix.query.node;

import io.brackit.query.Query;
import io.brackit.query.jdm.DocumentException;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.node.xml.XmlTrees;
import io.sirix.access.node.xml.XmlTrees.Element;
import io.sirix.access.node.xml.XmlTrees.Place;
import io.sirix.access.node.xml.XmlTrees.Tree;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.service.xml.serialize.XmlSerializer;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * QRY-908 on single queries: empty comments, the removal of a default namespace and the namespaces
 * of attributes. Each result is compared with what is stored and with what a parser reads of the
 * serialized document.
 */
class XmlQueryInsertTest {

  @TempDir
  Path directory;

  private BasicXmlDBStore store;
  private SirixCompileChain chain;
  private SirixQueryContext context;
  private XmlResourceSession session;

  @BeforeEach
  void open() {
    store = BasicXmlDBStore.newBuilder().location(directory).build();
    chain = SirixCompileChain.createWithNodeStore(store);
    context = SirixQueryContext.createWithNodeStore(store);
  }

  @AfterEach
  void close() {
    context.close();
    chain.close();
    store.close();
  }

  @Verifies("QRY-908")
  @ParameterizedTest
  @ValueSource(strings = {"insert nodes %s into xn:doc('db','r')/r", "insert nodes %s as first into xn:doc('db','r')/r",
      "insert nodes %s as last into xn:doc('db','r')/r", "insert nodes %s before xn:doc('db','r')/r/k",
      "insert nodes %s after xn:doc('db','r')/r/k", "replace node xn:doc('db','r')/r/k with %s"})
  void anEmptyCommentInsideAnElementIsKept(final String update) {
    create("<r><k/></r>");
    run(String.format(update, "<a>x<!---->y<b>{comment {''}}</b><!-- --><!----></a>"));
    final String a = "<a>x<!---->y<b><!----></b><!-- --><!----></a>";
    assertResult(update.startsWith("replace")
        ? "<r>" + a + "</r>"
        : update.contains("first") || update.contains("before")
            ? "<r>" + a + "<k/></r>"
            : "<r><k/>" + a + "</r>");
  }

  @Verifies("QRY-908")
  @Test
  void anElementWithoutNamespaceRemovesTheDefaultNamespaceItWouldInherit() {
    create("<r><k/></r>");
    run("insert nodes element {QName('urn:e','e')} {element x {element y {}}, element {QName('urn:e','z')} "
        + "{element {QName('urn:p','p:q')} {element y {}}}, element x {}} into xn:doc('db','r')/r");
    assertResult("<r><k/><e xmlns='urn:e'><x xmlns=''><y/></x>"
        + "<z><p:q xmlns:p='urn:p'><y xmlns=''/></p:q></z><x xmlns=''/></e></r>");
  }

  /** A declaration is added once, where it is needed, and not to every element below. */
  @Verifies("QRY-908")
  @Test
  void onlyTheElementThatNeedsItDeclaresANamespace() {
    create("<r><k/></r>");
    run("insert nodes element {QName('urn:e','e')} {element x {element y {}}} into xn:doc('db','r')/r");
    final Element e = (Element) ((Element) stored()).children().get(1);
    final Element x = (Element) e.children().getFirst();
    final Element y = (Element) x.children().getFirst();
    assertEquals(List.of(1, 1, 0), List.of(e.namespaces().size(), x.namespaces().size(), y.namespaces().size()));
  }

  @Verifies("QRY-908")
  @ParameterizedTest
  @CsvSource(delimiter = '|', value = {
      // the element | the name of the attribute | the element afterwards
      "<r/>|QName('urn:x','p:a')|<r xmlns:p='urn:x' p:a='1'/>",
      "<r xmlns:p='urn:x'/>|QName('urn:x','p:a')|<r xmlns:p='urn:x' p:a='1'/>",
      "<r/>|QName('urn:x','a')|<r xmlns:ns_1='urn:x' ns_1:a='1'/>",
      "<r xmlns:ns_1='urn:x'/>|QName('urn:x','a')|<r xmlns:ns_1='urn:x' ns_1:a='1'/>",
      "<r xmlns:ns_1='urn:y'/>|QName('urn:x','a')|<r xmlns:ns_1='urn:y' xmlns:ns_2='urn:x' ns_2:a='1'/>",
      "<r xmlns='urn:x'/>|QName('urn:x','a')|<r xmlns='urn:x' xmlns:ns_1='urn:x' ns_1:a='1'/>",
      "<r xmlns='urn:x'/>|QName('','a')|<r xmlns='urn:x' a='1'/>",
      "<r/>|QName('http://www.w3.org/XML/1998/namespace','xml:lang')|<r xml:lang='1'/>"})
  void anInsertedAttributeKeepsItsNamespace(final String element, final String name, final String expected) {
    create(element);
    run("insert nodes attribute {" + name + "} {'1'} into xn:doc('db','r')/*");
    assertResult(expected);
    assertEquals(((Element) XmlTrees.parse(expected)).namespaces().size(), ((Element) stored()).namespaces().size(),
        "declarations");
  }

  @Verifies("QRY-908")
  @Test
  void anAttributeBelowTheDeclarationOfItsPrefixAddsNone() {
    create("<r xmlns:p='urn:x'><k/></r>");
    run("insert nodes attribute {QName('urn:x','p:a')} {'1'} into xn:doc('db','r')/r/k");
    assertResult("<r xmlns:p='urn:x'><k p:a='1'/></r>");
    assertEquals(List.of(), ((Element) ((Element) stored()).children().getFirst()).namespaces());
  }

  @Verifies("QRY-908")
  @Test
  void anAttributeThatReplacesAnotherKeepsItsNamespace() {
    create("<r><k a='1' b='2'/></r>");
    run("replace node xn:doc('db','r')/r/k/@a with attribute {QName('urn:x','p:a')} {''}");
    assertResult("<r><k xmlns:p='urn:x' b='2' p:a=''/></r>");
  }

  @Verifies("QRY-908")
  @Test
  void attributesConstructedWithoutAPrefixKeepTheirNamespaces() {
    create("<r><k/></r>");
    run("replace node xn:doc('db','r')/r/k with <k>{attribute {QName('urn:x','a')} {'1'}, "
        + "attribute {QName('urn:y','a')} {'2'}, attribute {QName('urn:x','b')} {'3'}, attribute a {'4'}}</k>");
    assertResult("<r><k xmlns:ns_1='urn:x' xmlns:ns_2='urn:y' ns_1:a='1' ns_2:a='2' ns_1:b='3' a='4'/></r>");
  }

  @Verifies("QRY-908")
  @ParameterizedTest
  @ValueSource(strings = {"insert nodes attribute {QName('urn:y','p:b')} {''} into xn:doc('db','r')/r/k",
      "insert nodes (attribute {QName('urn:x','q:b')} {''}, attribute {QName('urn:y','q:c')} {''}) into xn:doc('db','r')/r/k",
      "replace node xn:doc('db','r')/r/k/@a with attribute {QName('urn:y','p:b')} {''}"})
  void anAttributeWhosePrefixStandsForAnotherNamespaceIsRefused(final String update) {
    create("<r xmlns:p='urn:x'><k a='1'><p:l/></k></r>");
    assertThrows(DocumentException.class, () -> run(update));
    assertEquals(1, session.getMostRecentRevisionNumber());
    assertResult("<r xmlns:p='urn:x'><k a='1'><p:l/></k></r>");

    context.setUpdateList(null);
    run("insert nodes attribute {QName('urn:y','q:b')} {''} into xn:doc('db','r')/r/k");
    assertResult("<r xmlns:p='urn:x'><k a='1' xmlns:q='urn:y' q:b=''><p:l/></k></r>");
  }

  private void create(final String document) {
    final var database = store.create("db").getDatabase();
    database.createResource(ResourceConfiguration.newBuilder("r").build());
    session = database.beginResourceSession("r");
    try (final XmlNodeTrx writer = session.beginNodeTrx()) {
      XmlTrees.insert(writer, XmlTrees.parse(document), Place.FIRST_CHILD);
      writer.commit();
    }
  }

  private void run(final String query) {
    new Query(chain, query).execute(context);
  }

  private void assertResult(final String expected) {
    final Tree tree = XmlTrees.parse(expected);
    assertEquals(XmlTrees.inScope(tree, Map.of()), XmlTrees.inScope(stored(), Map.of()), "stored");
    final var written = new ByteArrayOutputStream();
    new XmlSerializer.XmlSerializerBuilder(session, written).build().call();
    assertEquals(XmlTrees.inScope(tree, Map.of()),
        XmlTrees.inScope(XmlTrees.parse(written.toString(StandardCharsets.UTF_8)), Map.of()), "written");
  }

  private Tree stored() {
    try (final XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
      assertTrue(reader.moveToFirstChild());
      return XmlTrees.read(reader, reader.getNodeKey());
    }
  }
}
