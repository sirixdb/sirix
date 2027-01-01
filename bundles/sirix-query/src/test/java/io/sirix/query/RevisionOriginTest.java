package io.sirix.query;

import io.brackit.query.Query;
import io.brackit.query.atomic.QNm;
import io.brackit.query.compiler.optimizer.SourceRef;
import io.brackit.query.jdm.Item;
import io.brackit.query.jdm.Iter;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jdm.json.SplittableMembers;
import io.brackit.query.node.parser.DocumentParser;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.query.SirixQueryContext.CommitStrategy;
import io.sirix.query.compiler.expression.VectorizedPipelineExpr;
import io.sirix.query.compiler.optimizer.VectorizedRoutingStage;
import io.sirix.query.compiler.vectorized.ColumnType;
import io.sirix.query.compiler.vectorized.ComparisonOperator;
import io.sirix.query.compiler.vectorized.VectorizedPredicate;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.json.JsonDBItem;
import io.sirix.query.json.ThreadSafeJsonReadOnlyTrx;
import io.sirix.query.node.BasicXmlDBStore;
import io.sirix.query.scan.SirixVectorizedExecutor;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.StringJoiner;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** QRY-814: an item says whether its revision was asked for, whichever way it was reached. */
@Verifies("QRY-814")
final class RevisionOriginTest {

  @TempDir
  Path directory;

  private BasicJsonDBStore json;
  private BasicXmlDBStore xml;
  private SirixQueryContext context;

  @BeforeEach
  void twoRevisions() {
    json = BasicJsonDBStore.newBuilder().location(directory).build();
    xml = BasicXmlDBStore.newBuilder().location(directory).build();
    json.create("j", "r", "[{\"n\":1}]");
    xml.create("x", "r", new DocumentParser("<r/>")).close();
    xml.close();
    xml = BasicXmlDBStore.newBuilder().location(directory).build();
    context = SirixQueryContext.createWithJsonStoreAndNodeStoreAndCommitStrategy(xml, json, CommitStrategy.AUTO);
    new Query(SirixCompileChain.createWithNodeAndJsonStore(xml, json),
        "insert json {'n':2} into jn:doc('j','r')").evaluate(context);
  }

  @AfterEach
  void close() {
    context.close();
    json.close();
    xml.close();
  }

  @Test
  void aCollectionMarksTheRevisionItsCallerNames() {
    final var documents = json.lookup("j");
    assertTrue(documents.getDocument(1).getTrx().isRevisionRequested());
    assertTrue(documents.getDocument(2).getTrx().isRevisionRequested());
    assertTrue(documents.getDocument("r", 2).getTrx().isRevisionRequested());
    assertFalse(documents.getDocument(-1).getTrx().isRevisionRequested());
    assertFalse(documents.getDocument().getTrx().isRevisionRequested());
    assertFalse(documents.getDocument("r").getTrx().isRevisionRequested());
    final var nodes = xml.lookup("x");
    assertTrue(nodes.getDocument(1).getTrx().isRevisionRequested());
    assertFalse(nodes.getDocument(-1).getTrx().isRevisionRequested());
    assertFalse(nodes.getDocument("r").getTrx().isRevisionRequested());
  }

  /** The item of a scan outlives the reader it was made with, and shares the next one with others. */
  @Test
  void anItemKeepsItsOriginWhenItsReaderIsReplaced() {
    final JsonResourceSession session = json.lookup("j").getDatabase().beginResourceSession("r");
    final ThreadSafeJsonReadOnlyTrx named = new ThreadSafeJsonReadOnlyTrx(session.beginNodeReadOnlyTrx(1));
    final ThreadSafeJsonReadOnlyTrx other = new ThreadSafeJsonReadOnlyTrx(session.beginNodeReadOnlyTrx(1));
    assertFalse(named.isRevisionRequested());
    named.markRevisionRequested();
    named.detachOwner();
    other.detachOwner();
    assertTrue(named.isRevisionRequested());
    assertFalse(other.isRevisionRequested());
    final JsonNodeReadOnlyTrx marked = session.beginNodeReadOnlyTrx(1);
    marked.markRevisionRequested();
    assertTrue(new ThreadSafeJsonReadOnlyTrx(marked).isRevisionRequested());
    marked.close();
  }

  @Test
  void aNodeReaderMarksTheReaderBehindIt() {
    final var reader = xml.lookup("x").getDocument("r").getTrx();
    assertFalse(reader.isRevisionRequested());
    reader.markRevisionRequested();
    assertTrue(reader.isRevisionRequested());
  }

  @Test
  void aScanReadsTheRevisionItsSourceNames() {
    context.bind(new QNm("named"), json.lookup("j").getDocument("r", 1));
    context.bind(new QNm("newest"), json.lookup("j").getDocument("r"));
    context.setContextItem(json.lookup("j").getDocument("r", 1));
    assertTrue(RevisionOrigin.isRequested(SourceRef.document("j", "r", 1), context));
    assertFalse(RevisionOrigin.isRequested(SourceRef.document("j", "r", -1), context));
    assertTrue(RevisionOrigin.isRequested(SourceRef.variable(new QNm("named")), context));
    assertFalse(RevisionOrigin.isRequested(SourceRef.variable(new QNm("newest")), context));
    assertTrue(RevisionOrigin.isRequested(SourceRef.contextItem(), context));
    assertFalse(RevisionOrigin.isRequested(null, context));
  }

  /** What a columnar scan answers is as old as the revision it has read, unless that was named. */
  @Test
  void aColumnarScanNotesTheRevisionItReads() {
    final JsonResourceSession session = json.lookup("j").getDatabase().beginResourceSession("r");
    pipeline(1).evaluate(context, null);
    assertEquals(Integer.MAX_VALUE, RevisionOrigin.recordOf(context).oldest(session));
    pipeline(null).evaluate(context, null);
    assertEquals(2, RevisionOrigin.recordOf(context).oldest(session));
  }

  /** The pieces of an array that are read side by side come from the revision of the array. */
  @Test
  void aPieceOfAnArrayHasTheOriginOfTheArray() {
    for (final boolean named : new boolean[] {true, false}) {
      final var document = named
          ? json.lookup("j").getDocument("r", 2)
          : json.lookup("j").getDocument("r");
      final Sequence piece = ((SplittableMembers) document).memberSplit(0, 1);
      int members = 0;
      try (final Iter items = piece.iterate()) {
        for (Item item = items.next(); item != null; item = items.next()) {
          assertEquals(named, ((JsonDBItem) item).getTrx().isRevisionRequested());
          members++;
        }
      }
      assertEquals(2, members);
    }
  }

  /**
   * A descendant step answers in document order with items of the revision it starts from, wherever
   * the name stands: on one path or several, beside the start or below it.
   */
  @ParameterizedTest
  @CsvSource(delimiter = '|', quoteCharacter = '`',
      value = {"{\"c\":1}|1", "{\"a\":{\"b\":{\"c\":1}}}|1", "{\"a\":{\"c\":1},\"b\":{\"c\":2}}|1 2",
          "{\"c\":1,\"b\":{\"a\":{\"c\":2}}}|1 2", "[{\"b\":{\"c\":1}},{\"b\":{\"c\":2}}]|1 2",
          "[{\"c\":1},{\"b\":{\"c\":2}}]|1 2"})
  void anItemOfADescendantStepHasTheOriginOfItsStart(final String document, final String answer) {
    json.create("d", "r", document);
    for (final boolean named : new boolean[] {true, false}) {
      final String start = named
          ? "jn:doc('d','r',1)"
          : "jn:doc('d','r')";
      final Sequence found = new Query(SirixCompileChain.createWithJsonStore(json), start + "=>>c").execute(context);
      final StringJoiner values = new StringJoiner(" ");
      try (final Iter items = found.iterate()) {
        for (Item item = items.next(); item != null; item = items.next()) {
          values.add(item.toString());
          assertEquals(named, ((JsonDBItem) item).getTrx().isRevisionRequested(), document);
        }
      }
      assertEquals(answer, values.toString(), document);
    }
  }

  /** A scan answers in the place of the document it reads, and of no other one. */
  @Test
  void aScanNotesOnlyTheDocumentItAnswersFor() {
    final JsonResourceSession session = json.lookup("j").getDatabase().beginResourceSession("r");
    final SirixVectorizedExecutor executor = new SirixVectorizedExecutor(session, 2);
    assertFalse(executor.acceptsSource(SourceRef.document("j", "other", -1), context));
    assertTrue(executor.acceptsSource(SourceRef.document("j", "r", 2), context));
    assertEquals(Integer.MAX_VALUE, RevisionOrigin.recordOf(context).oldest(session));
    assertTrue(executor.acceptsSource(SourceRef.document("j", "r", -1), context));
    assertEquals(2, RevisionOrigin.recordOf(context).oldest(session));
  }

  private static VectorizedPipelineExpr pipeline(final Integer revision) {
    final Map<String, Object> properties =
        new HashMap<>(Map.of("databaseName", "j", "resourceName", "r", VectorizedRoutingStage.VECTORIZED_PREDICATES,
            List.of(new VectorizedPredicate("n", ComparisonOperator.EQ, 1L, ColumnType.INT64)),
            VectorizedRoutingStage.VECTORIZED_ROUTE, "columnar"));
    if (revision != null) {
      properties.put("revision", revision);
    }
    return new VectorizedPipelineExpr(properties);
  }
}
