package io.sirix.query.node;

import io.brackit.query.Query;
import io.brackit.query.QueryException;
import io.brackit.query.atomic.QNm;
import io.brackit.query.atomic.Str;
import io.brackit.query.node.parser.DocumentParser;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.SirixQueryContext.CommitStrategy;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * XQuery Update 1.0 §3.2.2 for a stored document: the names of an element and its attributes are
 * checked against the state after all updates of a query, and a refused query adds no revision.
 */
final class StoredAttributeUpdateTest {
  @TempDir
  Path directory;

  /**
   * Checks the document after the updates, or the code of the error, after which nothing has changed.
   */
  private void assertUpdated(final String document, final String updates, final String expected) {
    try (final BasicXmlDBStore store = BasicXmlDBStore.newBuilder().location(directory).build();
        final SirixCompileChain chain = SirixCompileChain.createWithNodeStore(store);
        final SirixQueryContext context =
            SirixQueryContext.createWithNodeStoreAndCommitStrategy(store, CommitStrategy.AUTO)) {
      final XmlDBCollection collection = store.create("data", new DocumentParser(document));
      final String before = print(chain, context, collection.getDocument(1));
      context.setContextItem(collection.getDocument(1));
      String refused = null;
      try {
        new Query(chain, updates).execute(context);
      } catch (final QueryException e) {
        refused = e.getCode().getLocalName();
      }
      final XmlDBNode newest = collection.getDocument();
      assertEquals(refused == null
          ? 2
          : 1, newest.getTrx().getRevisionNumber(), updates);
      assertTrue(newest.getTrx().getResourceSession().getNodeTrx().isEmpty(), updates);
      assertEquals(before, print(chain, context, collection.getDocument(1)), updates);
      assertEquals(expected, refused == null
          ? print(chain, context, newest)
          : refused, updates);
    }
  }

  private static String print(final SirixCompileChain chain, final SirixQueryContext context,
      final XmlDBNode document) {
    context.setContextItem(document);
    final StringWriter out = new StringWriter();
    new Query(chain, "$$/*").serialize(context, new PrintWriter(out, true));
    return out.toString();
  }

  @ParameterizedTest
  @CsvSource(delimiter = '|', quoteCharacter = '~',
      value = {"delete node $$/e/@a, insert node attribute a {3} into $$/e | <e b=\"2\" a=\"3\"/>",
          "insert node attribute a {3} into $$/e, delete node $$/e/@a | <e b=\"2\" a=\"3\"/>",
          "rename node $$/e/@a as 'b', rename node $$/e/@b as 'a' | <e b=\"1\" a=\"2\"/>",
          "rename node $$/e/@a as 'b', rename node $$/e/@b as 'c' | <e b=\"1\" c=\"2\"/>",
          "rename node $$/e/@a as 'b', delete node $$/e/@b | <e b=\"1\"/>",
          "rename node $$/e/@b as 'a', delete node $$/e/@a | <e a=\"2\"/>",
          "rename node $$/e/@a as 'c', delete node $$/e/@a | <e b=\"2\"/>",
          "rename node $$/e/@a as 'c', insert node attribute a {3} into $$/e | <e c=\"1\" b=\"2\" a=\"3\"/>",
          "insert node attribute b {3} into $$/e, replace node $$/e/@b with () | <e a=\"1\" b=\"3\"/>",
          "replace node $$/e/@a with attribute b {3}, delete node $$/e/@b | <e b=\"3\"/>",
          "replace node $$/e/@a with attribute b {3}, replace node $$/e/@b with attribute a {4} | <e b=\"3\" a=\"4\"/>",
          "replace node $$/e/@a with attribute b {3}, rename node $$/e/@b as 'a' | <e a=\"2\" b=\"3\"/>",
          "replace node $$/e/@a with (attribute a {3}, attribute c {4}) | <e b=\"2\" a=\"3\" c=\"4\"/>",
          "replace node $$/e/@a with attribute c {3}, delete node $$/e/@a | <e b=\"2\" c=\"3\"/>",
          "replace node $$/e/@a with attribute c {3}, rename node $$/e/@a as 'b' | <e b=\"2\" c=\"3\"/>",
          "replace node $$/e/@a with attribute c {3}, replace value of node $$/e/@a with 4 | <e b=\"2\" c=\"3\"/>",
          "replace value of node $$/e/@a with 4, rename node $$/e/@a as 'c' | <e c=\"4\" b=\"2\"/>",
          "replace value of node $$/e/@a with 4, delete node $$/e/@b | <e a=\"4\"/>",
          "delete node $$/e/@a, delete node $$/e/@a | <e b=\"2\"/>",
          "rename node $$/e/@a as 'a' | <e a=\"1\" b=\"2\"/>", "insert node attribute a {3} into $$/e | XUDY0021",
          "rename node $$/e/@a as 'b' | XUDY0021", "rename node $$/e/@a as 'c', rename node $$/e/@b as 'c' | XUDY0021",
          "replace node $$/e/@a with attribute b {3} | XUDY0021",
          "replace node $$/e/@a with (attribute c {3}, attribute c {4}) | XUDY0021",
          "insert node attribute c {3} into $$/e, insert node attribute c {4} into $$/e | XUDY0021",
          "insert node (attribute c {3}, attribute c {4}) into $$/e | XUDY0021",
          "delete node $$/e/@b, rename node $$/e/@a as 'c', insert node attribute c {3} into $$/e | XUDY0021",
          "rename node $$/e/@a as 'x', rename node $$/e/@a as 'y' | XUDY0015",
          "replace node $$/e/@a with (), replace node $$/e/@a with () | XUDY0016"})
  void theLastStateCounts(final String updates, final String expected) {
    assertUpdated("<e a='1' b='2'/>", updates, expected);
  }

  @ParameterizedTest
  @CsvSource(delimiter = '|', quoteCharacter = '~',
      value = {"insert node attribute a {3} before $$/r/e | <r a=\"3\"><e a=\"1\"/></r>",
          "insert node attribute a {3} before $$/r/e, insert node attribute a {4} after $$/r/e | XUDY0021",
          "insert node attribute a {3} into $$/r, delete node $$/r/e/@a | <r a=\"3\"><e/></r>",
          "insert node (attribute a {3}, 'x') into $$/r, insert node attribute a {4} into $$/r/e | XUDY0021",
          "insert node <x/> into $$/r, rename node $$/r/e/@a as 'b' | <r><e b=\"1\"/><x xmlns=\"\"/></r>",
          "delete node $$/r/e, insert node attribute a {3} into $$/r/e | XUDY0021",
          "replace node $$/r/e with <f a='2'/>, rename node $$/r/e/@a as 'b' | <r><f xmlns=\"\" a=\"2\"/></r>"})
  void eachElementHasItsOwnNames(final String updates, final String expected) {
    assertUpdated("<r><e a='1'/></r>", updates, expected);
  }

  @ParameterizedTest
  @CsvSource(delimiter = '|', quoteCharacter = '~', value = {
      "insert node attribute {QName('v', 'p:x')} {3} into $$/r/e | XUDY0023",
      "rename node $$/r/e/@a as QName('v', 'p:x') | XUDY0023", "rename node $$/r/e as QName('v', 'p:x') | XUDY0023",
      "replace node $$/r/e/@a with attribute {QName('v', 'p:x')} {3} | XUDY0023",
      "insert node attribute {QName('v', 'p:x')} {3} before $$/r/e | XUDY0023",
      "insert node (attribute {QName('v', 'q:x')} {3}, attribute {QName('w', 'q:y')} {3}) into $$/r/e | XUDY0024",
      "rename node $$/r/e as QName('v', 'q:x'), insert node attribute {QName('w', 'q:y')} {3} into $$/r/e | XUDY0024",
      "rename node $$/r/e as QName('v', 'q:x'), rename node $$/r/e/@a as QName('w', 'q:y') | XUDY0024",
      "delete node $$/r/e/@a, rename node $$/r/e/@a as QName('v', 'q:y'), rename node $$/r/e as QName('w', 'q:y') | XUDY0024",
      "insert node attribute {QName('u', 'p:x')} {3} into $$/r/e | <r xmlns:p=\"u\"><e a=\"1\" p:x=\"3\"/></r>",
      "insert node (attribute {QName('v', 'q:x')} {3}, attribute {QName('v', 'q:y')} {4}) into $$/r/e | <r xmlns:p=\"u\"><e xmlns:q=\"v\" a=\"1\" q:x=\"3\" q:y=\"4\"/></r>",
      "insert node (attribute {QName('v', 'q:x')} {3}, attribute {QName('v', 's:x')} {4}) into $$/r/e | XUDY0021",
      "insert node attribute {QName('v', 'q:a')} {3} into $$/r/e | <r xmlns:p=\"u\"><e xmlns:q=\"v\" a=\"1\" q:a=\"3\"/></r>",
      "rename node $$/r/e/@a as QName('v', 'q:a'), rename node $$/r/e as QName('v', 'q:e') | <r xmlns:p=\"u\"><q:e xmlns:q=\"v\" q:a=\"1\"/></r>",
      "rename node $$/r/e/@a as QName('http://www.w3.org/XML/1998/namespace', 'xml:a') | <r xmlns:p=\"u\"><e xml:a=\"1\"/></r>",
      "rename node $$/r as QName('v', 'q:r'), rename node $$/r/e as QName('w', 'q:e') | <q:r xmlns:q=\"v\" xmlns:p=\"u\"><q:e xmlns:q=\"w\" a=\"1\"/></q:r>",
      "insert node attribute {QName('v', 'q:x')} {3} into $$/r, rename node $$/r/e as QName('w', 'q:e') | <r xmlns:q=\"v\" xmlns:p=\"u\" q:x=\"3\"><q:e xmlns:q=\"w\" a=\"1\"/></r>",
      "rename node $$/r as QName('v', 'q:r'), insert node attribute {QName('w', 'q:x')} {3} into $$/r/e | <q:r xmlns:q=\"v\" xmlns:p=\"u\"><e xmlns:q=\"w\" a=\"1\" q:x=\"3\"/></q:r>",
      "rename node $$/r as QName('v', 'q:r'), rename node $$/r/e/@a as QName('w', 'q:x') | <q:r xmlns:q=\"v\" xmlns:p=\"u\"><e xmlns:q=\"w\" q:x=\"1\"/></q:r>"})
  void aPrefixHasOneNamespace(final String updates, final String expected) {
    assertUpdated("<r xmlns:p='u'><e a='1'/></r>", updates, expected);
  }

  @ParameterizedTest
  @CsvSource(delimiter = '|', quoteCharacter = '~', value = {
      "rename node $$/r as QName('v', 'r') | <r xmlns=\"v\"><e xmlns=\"\" a=\"1\"><f/></e><g xmlns=\"w\"/>t</r>",
      "rename node $$/r/e as QName('v', 'x') | <r><x xmlns=\"v\" a=\"1\"><f xmlns=\"\"/></x><g xmlns=\"w\"/>t</r>",
      "rename node $$/r as QName('v', 'r'), rename node $$/r/e as QName('x', 'e') | <r xmlns=\"v\"><e xmlns=\"x\" a=\"1\"><f xmlns=\"\"/></e><g xmlns=\"w\"/>t</r>",
      "rename node $$/r as QName('v', 'r'), rename node $$/r/e as QName('v', 'e') | <r xmlns=\"v\"><e xmlns=\"v\" a=\"1\"><f xmlns=\"\"/></e><g xmlns=\"w\"/>t</r>",
      "rename node $$/r as QName('v', 'q:r') | <q:r xmlns:q=\"v\"><e a=\"1\"><f/></e><g xmlns=\"w\"/>t</q:r>",
      "rename node $$/r as 's' | <s><e a=\"1\"><f/></e><g xmlns=\"w\"/>t</s>",
      "rename node $$/r/w:g as QName('w', 'h') | <r><e a=\"1\"><f/></e><h xmlns=\"w\"/>t</r>",
      "rename node $$/r/w:g as QName('v', 'h') | XUDY0023", "rename node $$/r/w:g as 'h' | XUDY0023"})
  void theDefaultNamespaceOfARenamedElement(final String updates, final String expected) {
    assertUpdated("<r><e a='1'><f/></e><g xmlns='w'/>t</r>", "declare namespace w = 'w'; " + updates, expected);
  }

  /**
   * The state before a query is the one of the open writer, also for an item read from a revision.
   */
  @Test
  void theChangesOfAnOpenWriterCount() {
    try (final BasicXmlDBStore store = BasicXmlDBStore.newBuilder().location(directory).build();
        final SirixCompileChain chain = SirixCompileChain.createWithNodeStore(store);
        final SirixQueryContext context =
            SirixQueryContext.createWithNodeStoreAndCommitStrategy(store, CommitStrategy.EXPLICIT)) {
      final XmlDBCollection collection = store.create("data", new DocumentParser("<e a='1'/>"));
      final XmlDBNode first = collection.getDocument(1);
      context.setContextItem(first);
      new Query(chain, "(delete node $$/e/@a, insert node attribute b {2} into $$/e)").execute(context);
      context.setContextItem(first);
      new Query(chain, "insert node attribute a {3} into $$/e").execute(context);
      try (final XmlNodeTrx writer = first.getTrx().getResourceSession().getNodeTrx().orElseThrow()) {
        writer.commit();
      }
      assertEquals("<e b=\"2\" a=\"3\"/>", print(chain, context, collection.getDocument()));

      final XmlDBNode second = collection.getDocument(2);
      context.setContextItem(second);
      new Query(chain, "insert node attribute c {4} into $$/e").execute(context);
      context.setContextItem(second);
      final QueryException refused = assertThrows(QueryException.class,
          () -> new Query(chain, "insert node attribute c {5} into $$/e").execute(context));
      assertEquals("XUDY0021", refused.getCode().getLocalName());
      try (final XmlNodeTrx writer = second.getTrx().getResourceSession().getNodeTrx().orElseThrow()) {
        writer.rollback();
      }
      assertEquals(2, collection.getDocument().getTrx().getRevisionNumber());
    }
  }

  /** A node that the open writer no longer has takes no updates, and no other node gets them. */
  @ParameterizedTest
  @CsvSource(delimiter = '|', quoteCharacter = '~',
      value = {"rename node $$/e/@a as 'c'", "delete node $$/e/@a", "replace node $$/e/@a with attribute c {3}",
          "replace value of node $$/e/@a with 3", "insert node attribute c {3} into $$/e/f",
          "rename node $$/e/f as 'g'", "replace node $$/e/f with <g/>"})
  void aNodeThatTheWriterDeletedIsNotUpdated(final String update) {
    try (final BasicXmlDBStore store = BasicXmlDBStore.newBuilder().location(directory).build();
        final SirixCompileChain chain = SirixCompileChain.createWithNodeStore(store);
        final SirixQueryContext context =
            SirixQueryContext.createWithNodeStoreAndCommitStrategy(store, CommitStrategy.EXPLICIT)) {
      final XmlDBCollection collection = store.create("data", new DocumentParser("<e a='1' b='2'><f/><h/></e>"));
      final XmlDBNode first = collection.getDocument(1);
      context.setContextItem(first);
      new Query(chain, "(delete node $$/e/@a, delete node $$/e/f)").execute(context);
      context.setContextItem(first);
      new Query(chain, update).execute(context);
      try (final XmlNodeTrx writer = first.getTrx().getResourceSession().getNodeTrx().orElseThrow()) {
        writer.commit();
      }
      assertEquals("<e b=\"2\"><h/></e>", print(chain, context, collection.getDocument()));
    }
  }

  /** A name that a program gives to an item without a query declares its prefix, too. */
  @Test
  void aNameFromAProgramDeclaresItsPrefix() {
    try (final BasicXmlDBStore store = BasicXmlDBStore.newBuilder().location(directory).build();
        final SirixCompileChain chain = SirixCompileChain.createWithNodeStore(store);
        final SirixQueryContext context = SirixQueryContext.createWithNodeStore(store)) {
      final XmlDBCollection collection = store.create("data", new DocumentParser("<r><e/></r>"));
      final XmlDBNode root = collection.getDocument(1).getFirstChild();
      root.setName(new QNm("v", "p", "r"));
      root.getFirstChild().setAttribute(new QNm("w", "q", "a"), new Str("1"));
      try (final XmlNodeTrx writer = root.getTrx().getResourceSession().getNodeTrx().orElseThrow()) {
        writer.commit();
      }
      assertEquals("<p:r xmlns:p=\"v\"><e xmlns:q=\"w\" q:a=\"1\"/></p:r>",
          print(chain, context, collection.getDocument()));
    }
  }
}
