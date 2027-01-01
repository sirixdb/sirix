package io.sirix.query.node;

import io.brackit.query.Query;
import io.brackit.query.atomic.Str;
import io.brackit.query.jdm.DocumentException;
import io.brackit.query.jdm.Kind;
import io.brackit.query.node.parser.DocumentParser;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.exception.SecondRootElementException;
import io.sirix.exception.SirixException;
import io.sirix.exception.SirixUsageException;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.InOrder;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * TXN-315 for the calls of {@link XmlDBNode}, and what an updating query leaves behind when one of
 * its updates is refused: nothing.
 */
final class FailedContentOfAnOpenWriterTest {

  private static final String DOC = "xn:doc('db','r')";

  @TempDir
  Path directory;

  private BasicXmlDBStore store;

  private SirixCompileChain chain;

  @BeforeEach
  void setUp() {
    store = BasicXmlDBStore.newBuilder().location(directory).build();
    chain = SirixCompileChain.createWithNodeStore(store);
    update("xn:store('db','r',<r><a/></r>)");
  }

  @AfterEach
  void tearDown() {
    chain.close();
    store.close();
  }

  /** The comment is in place when the element behind it is refused as a second root element. */
  @ParameterizedTest
  @ValueSource(strings = {"append", "prepend", "insertBefore", "insertAfter"})
  @Verifies("TXN-315")
  void aParserWhoseElementIsRefusedLeavesNothingToCommit(final String call) {
    try (final XmlNodeTrx writer = session().beginNodeTrx()) {
      final XmlDBNode document = new XmlDBNode(writer, store.lookup("db"));
      final DocumentParser content = new DocumentParser("<!--x--><s/>");
      assertThrows(SecondRootElementException.class, () -> {
        switch (call) {
          case "append" -> document.append(content);
          case "prepend" -> document.prepend(content);
          case "insertBefore" -> document.getFirstChild().insertBefore(content);
          default -> document.getFirstChild().insertAfter(content);
        }
      });
      assertThrows(SirixUsageException.class, writer::commit);
      writer.rollback();
      writer.moveToDocumentRoot();
      writer.insertCommentAsFirstChild("next");
      writer.commit();
    }
    assertEquals("<!--next--><r><a/></r>", document());
  }

  /** A node that cannot be stored ends the writer, whose content is then unknown. */
  @Test
  @Verifies("TXN-308")
  void aSingleNodeThatCannotBeStoredEndsTheWriter() {
    final XmlNodeTrx writer = mock(XmlNodeTrx.class);
    when(writer.getResourceSession()).thenReturn(session());
    when(writer.moveTo(anyLong())).thenReturn(true);
    final SirixException cause = new SirixException("the node cannot be stored");
    when(writer.insertCommentAsFirstChild("v")).thenThrow(cause);
    final XmlDBNode node = new XmlDBNode(writer, store.lookup("db"));

    final DocumentException failure =
        assertThrows(DocumentException.class, () -> node.append(Kind.COMMENT, null, new Str("v")));

    assertSame(cause, failure.getCause());
    final InOrder order = inOrder(writer);
    order.verify(writer).rollback();
    order.verify(writer).close();
  }

  /** One replacement brings at most one root element, whatever stands beside the old one. */
  @ParameterizedTest
  @CsvSource(delimiter = '|', value = {"|", "<!--c-->|", "|<?q y?>", "<!--c-->|<!--d-->"})
  @Verifies("JAPI-304")
  void theRootElementIsNotReplacedByTwoElements(final String before, final String after) {
    if (before != null) {
      update("insert node " + before + " before " + DOC + "/r");
    }
    if (after != null) {
      update("insert node " + after + " after " + DOC + "/r");
    }
    assertRefused("replace node " + DOC + "/r with (<s/>, <t/>)");
  }

  /** JAPI-304, clause 4: a query applies its inserts before its deletes. */
  @ParameterizedTest
  @ValueSource(strings = {"delete node $doc/r, insert node <s/> after $doc/r",
      "insert node <s/> before $doc/r, delete node $doc/r", "delete node $doc/r, insert node <s/> into $doc"})
  @Verifies("JAPI-304")
  void anInsertBesideARootElementTheSameQueryDeletesIsRefused(final String updates) {
    assertRefused("(" + updates.replace("$doc", DOC) + ")");
  }

  private void assertRefused(final String query) {
    final String document = document();
    final int revision = session().getMostRecentRevisionNumber();
    final RuntimeException failure = assertThrows(RuntimeException.class, () -> update(query));
    Throwable cause = failure;
    while (cause != null && !(cause instanceof SecondRootElementException)) {
      cause = cause.getCause();
    }
    assertTrue(cause != null, () -> "refused for another reason: " + failure);
    assertEquals(revision, session().getMostRecentRevisionNumber());
    assertEquals(document, document());
  }

  private void update(final String query) {
    try (final SirixQueryContext context = SirixQueryContext.createWithNodeStore(store)) {
      new Query(chain, query).execute(context);
    }
  }

  private String document() {
    return XmlStoredDocument.text(session(), session().getMostRecentRevisionNumber());
  }

  private XmlResourceSession session() {
    return store.lookup("db").getDatabase().beginResourceSession("r");
  }
}
