package io.sirix.query;

import io.brackit.query.Query;
import io.brackit.query.QueryException;
import io.brackit.query.node.parser.DocumentParser;
import io.sirix.access.ResourceAccessScope;
import io.sirix.access.ResourceAccessScope.Policy;
import io.sirix.api.ResourceSession;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.query.SirixQueryContext.CommitStrategy;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.json.JsonDBArray;
import io.sirix.query.json.JsonDBItem;
import io.sirix.query.node.BasicXmlDBStore;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * QRY-814 for a writer that stays open: one the caller holds, and one an earlier part of the query
 * has left with uncommitted changes. {@code j/r}, {@code j/s} and {@code x/r} have the revisions 1
 * and 2.
 */
@Verifies("QRY-814")
final class HeldWriterUpdateTest {

  private static final String CONFLICT = "SIRIXDBF0008";
  private static final String MIXED = "SIRIXDBF0009";

  @TempDir
  Path directory;

  private BasicJsonDBStore json;
  private BasicXmlDBStore xml;
  private JsonResourceSession session;
  private XmlResourceSession xmlSession;

  @BeforeEach
  void twoRevisions() {
    json = BasicJsonDBStore.newBuilder().location(directory).build();
    xml = BasicXmlDBStore.newBuilder().location(directory).build();
    json.create("j", "r", "[1]");
    json.lookup("j").add("s", JsonShredder.createStringReader("[1]"));
    xml.create("x", "r", new DocumentParser("<r><a/></r>")).close();
    xml.close();
    xml = BasicXmlDBStore.newBuilder().location(directory).build();
    run("insert json 2 into jn:doc('j','r')");
    run("insert json 2 into jn:doc('j','s')");
    run("insert nodes <b/> as last into xn:doc('x','r')/r");
    session = json.lookup("j").getDatabase().beginResourceSession("r");
    xmlSession = xml.lookup("x").getDatabase().beginResourceSession("r");
  }

  @AfterEach
  void close() {
    json.close();
    xml.close();
  }

  /** What a refused query wanted to change is not left in the writer of the caller. */
  @Test
  void aChangeOfAnotherResourceIsRefusedBeforeTheHeldWriterIsChanged() {
    try (final JsonNodeTrx writer = session.beginNodeTrx()) {
      append(writer, 7);
      final JsonDBItem stale = json.lookup("j").getDocument("s");
      run("insert json 3 into jn:doc('j','s')");
      final SirixQueryContext context = context(CommitStrategy.AUTO);
      context.setContextItem(stale);
      assertRefused(CONFLICT, () -> run(context, "(insert json 9 into jn:doc('j','r'), insert json 9 into $$)"));
      assertSame(writer, session.getNodeTrx().orElseThrow());
      writer.commit();
    }
    assertEquals("[1,2,7]", serialized("jn:doc('j','r')"));
    assertEquals("[1,2,3]", serialized("jn:doc('j','s')"));
  }

  /** A named and a newest revision of another resource do not stand in the way. */
  @ParameterizedTest
  @ValueSource(strings = {"jn:doc('j','s')", "jn:doc('j','s',1)"})
  void aHeldWriterAndAnotherResourceAreChangedTogether(final String other) {
    try (final JsonNodeTrx writer = session.beginNodeTrx()) {
      append(writer, 7);
      run("(insert json 9 into jn:doc('j','r'), insert json 9 into " + other + ")");
    }
    assertEquals("[1,2,7,9]", serialized("jn:doc('j','r')"));
    assertEquals(other.endsWith(",1)")
        ? "[1,9]"
        : "[1,2,9]", serialized("jn:doc('j','s')"));
  }

  /**
   * TXN-315 comes first: a writer whose load failed takes no further change, neither one that
   * continues what it holds nor one that would start from another revision, until its owner rolls it
   * back.
   */
  @ParameterizedTest
  @ValueSource(strings = {"jn:doc('j','r')", "jn:doc('j','r',1)"})
  void aHeldWriterWhoseLoadFailedTakesNoChange(final String document) {
    try (final JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.moveToDocumentRoot();
      writer.moveToFirstChild();
      assertThrows(RuntimeException.class,
          () -> writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[7,[8,"), JsonNodeTrx.Commit.NO));
      assertThrows(RuntimeException.class, () -> run("insert json 9 into " + document));
      assertEquals(2, session.getMostRecentRevisionNumber());
      if (!writer.isClosed()) {
        writer.rollback();
      }
    }
    assertEquals("[1,2]", serialized("jn:doc('j','r')"));
    run("insert json 9 into " + document);
    assertEquals(document.endsWith(",1)")
        ? "[1,9]"
        : "[1,2,9]", serialized("jn:doc('j','r')"));
  }

  @Test
  void aHeldWriterStartsFromTheNamedRevision() {
    try (final JsonNodeTrx writer = session.beginNodeTrx(); final XmlNodeTrx xmlWriter = xmlSession.beginNodeTrx()) {
      run("insert json 9 into jn:doc('j','r',1)");
      run("insert nodes <n/> as last into xn:doc('x','r',1)/r");
      assertTrue(writer.isClosed() || session.getMostRecentRevisionNumber() == 3);
      assertTrue(xmlWriter.isClosed() || xmlSession.getMostRecentRevisionNumber() == 3);
    }
    assertEquals("[1,9]", serialized("jn:doc('j','r')"));
    assertEquals("<r><a/><n xmlns=\"\"/></r>", serialized("xn:doc('x','r')"));
  }

  /** The query names where its change starts, so what the writer held before is given up, in JSON. */
  @ParameterizedTest
  @ValueSource(strings = {"insert json 9 into jn:doc('j','r',1)",
      "let $i := jn:create-name-index(jn:doc('j','r',1),'a') return insert json 9 into jn:doc('j','r',1)"})
  void aNamedRevisionReplacesWhatAHeldJsonWriterHeld(final String query) {
    try (final JsonNodeTrx writer = session.beginNodeTrx()) {
      append(writer, 7);
      run(query);
    }
    assertEquals("[1,9]", serialized("jn:doc('j','r')"));
  }

  @Test
  void aHeldXmlWriterKeepsWhatItHeld() {
    try (final XmlNodeTrx writer = xmlSession.beginNodeTrx()) {
      writer.moveToDocumentRoot();
      writer.moveToFirstChild();
      writer.moveToFirstChild();
      writer.insertCommentAsRightSibling("held");
      run("insert nodes <n/> as last into xn:doc('x','r',1)/r");
    }
    assertEquals("<r><a/><!-- held --><b xmlns=\"\"/><n xmlns=\"\"/></r>", serialized("xn:doc('x','r')"));
  }

  @ParameterizedTest
  @ValueSource(strings = {"insert json 8 into jn:doc('j','r',1), insert json 9 into jn:doc('j','r',2)",
      "insert json 8 into jn:doc('j','r',1), insert json 9 into jn:doc('j','r')",
      "insert json 8 into jn:doc('j','r'), insert json 9 into jn:doc('j','r',1)"})
  void changesFromTwoRevisionsAreRefusedBeforeAHeldWriterIsChanged(final String changes) {
    run("insert json 3 into jn:doc('j','r')");
    try (final JsonNodeTrx writer = session.beginNodeTrx()) {
      assertRefused(MIXED, () -> run("(" + changes + ")"));
      append(writer, 7);
      writer.commit();
    }
    assertEquals("[1,2,3,7]", serialized("jn:doc('j','r')"));
  }

  /** What the query itself has changed is not given up for a change that starts elsewhere. */
  @ParameterizedTest
  @ValueSource(strings = {
      "let $e := bit:eval(\"insert json 8 into jn:doc('j','r')\") "
          + "return jn:create-name-index(jn:doc('j','r',1),'a')",
      "let $i := jn:create-name-index(jn:doc('j','r'),'a') return jn:create-path-index(jn:doc('j','r',1),'/[]')",
      "let $i := jn:create-name-index(jn:doc('j','r'),'a') return insert json 9 into jn:doc('j','r',1)"})
  void theChangesOfTheQueryAreNotGivenUp(final String query) {
    assertRefused(MIXED, () -> run(context(CommitStrategy.EXPLICIT), query));
    try (final JsonNodeTrx writer = session.getNodeTrx().orElseThrow()) {
      writer.commit();
    }
    assertEquals(query.contains("insert json 8")
        ? "[1,2,8]"
        : "[1,2]", serialized("jn:doc('j','r')"));
  }

  @Test
  void theXmlChangesOfTheQueryAreNotGivenUp() {
    assertRefused(MIXED,
        () -> run(context(CommitStrategy.EXPLICIT),
            "let $e := bit:eval(\"insert nodes <n/> as last into xn:doc('x','r')/r\") "
                + "return xn:create-name-index(xn:doc('x','r',1),())"));
    try (final XmlNodeTrx writer = xmlSession.getNodeTrx().orElseThrow()) {
      writer.commit();
    }
    assertEquals("<r><a/><b xmlns=\"\"/><n xmlns=\"\"/></r>", serialized("xn:doc('x','r')"));
  }

  /**
   * What a query saves through the writer its caller bound is a commit of its own, not a foreign one.
   */
  @Test
  void aCommitThroughTheItemOfAWriterDoesNotRefuseALaterChange() {
    try (final JsonNodeTrx writer = session.beginNodeTrx()) {
      append(writer, 7);
      writer.moveToDocumentRoot();
      writer.moveToFirstChild();
      final SirixQueryContext context = context(CommitStrategy.AUTO);
      context.setContextItem(new JsonDBArray(writer, json.lookup("j")));
      run(context, "let $n := count(jn:doc('j','r')[]) let $c := sdb:commit($$) "
          + "return insert json {'n':$n} into jn:doc('j','r')");
    }
    assertEquals("[1,2,7,{\"n\":2}]", serialized("jn:doc('j','r')"));
    assertEquals(4, session.getMostRecentRevisionNumber());
  }

  /** An index function sees what the writer of the query holds, before it is committed. */
  @Test
  void anIndexIsBuiltOnOneTheQueryHasJustCreated() {
    run("jn:store('p','rows','[{\"n\":1,\"from\":\"2020-01-01T00:00:00Z\",\"to\":\"2021-01-01T00:00:00Z\"}]',"
        + "{'validFromPath':'from','validToPath':'to'})");
    run("let $d := jn:doc('p','rows') "
        + "let $p := jn:create-projection-index($d,'/[]',('/[]/n','/[]/from','/[]/to'),('long','string','string')) "
        + "return jn:create-temporal-aggregate-index($d,'/[]','n','sum(n)')");
    run("sdb:commit(jn:doc('p','rows'))");
    assertEquals(2, json.lookup("p").getDatabase().beginResourceSession("rows").getMostRecentRevisionNumber());
  }

  /** Who may not write is told that, and not which revisions there are. */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void theRightToWriteComesBeforeTheConflict(final boolean held) {
    final JsonDBItem stale = json.lookup("j").getDocument("s");
    run("insert json 3 into jn:doc('j','s')");
    final SecurityException refusal = new SecurityException("read only");
    final Policy readOnly = new Policy() {
      @Override
      public void checkDatabase(final Path database, final boolean write) {}

      @Override
      public void checkResource(final Path database, final String resource, final boolean write) {
        if (write && resource.equals("s")) {
          throw refusal;
        }
      }

      @Override
      public void checkWrite() {}

      @Override
      public void checkWrite(final ResourceSession<?, ?> written) {
        if (written.getResourceConfig().getName().equals("s")) {
          throw refusal;
        }
      }
    };
    final SirixQueryContext context = context(CommitStrategy.AUTO);
    context.setContextItem(stale);
    final JsonNodeTrx writer = held
        ? session.beginNodeTrx()
        : null;
    final String query = held
        ? "(insert json 9 into jn:doc('j','r'), insert json 9 into $$)"
        : "let $v := $$[0] return insert json $v into jn:doc('j','s')";
    assertSame(refusal, assertThrows(SecurityException.class,
        () -> ResourceAccessScope.where(readOnly).run(() -> run(context, query))));
    if (writer != null) {
      writer.rollback();
      writer.close();
    }
    assertEquals("[1,2,3]", serialized("jn:doc('j','s')"));
  }

  /**
   * Whoever evaluates a refused query again is told every resource it writes to, not only the first.
   */
  @Test
  void aConflictNamesEveryResourceToTheWriteBoundary() {
    final JsonDBItem stale = json.lookup("j").getDocument("r");
    run("insert json 3 into jn:doc('j','r')");
    final List<String> asked = new ArrayList<>();
    final Policy policy = new Policy() {
      @Override
      public void checkDatabase(final Path database, final boolean write) {}

      @Override
      public void checkResource(final Path database, final String resource, final boolean write) {}

      @Override
      public void checkWrite() {}

      @Override
      public void checkWrite(final ResourceSession<?, ?> written) {
        final Path resource = written.getResourceConfig().getResource();
        asked.add(resource.getParent().getParent().getFileName() + "/" + resource.getFileName());
      }
    };
    final SirixQueryContext context = context(CommitStrategy.AUTO);
    context.setContextItem(stale);
    ResourceAccessScope.where(policy)
                       .run(() -> assertRefused(CONFLICT, () -> run(context,
                           "(insert json 9 into $$, insert json 9 into jn:doc('j','s'), insert nodes <n/> into xn:doc('x','r')/r)")));
    assertEquals(Set.of("j/r", "j/s", "x/r"), Set.copyOf(asked));
    assertEquals("[1,2]", serialized("jn:doc('j','s')"));
    assertEquals("<r><a/><b xmlns=\"\"/></r>", serialized("xn:doc('x','r')"));
  }

  /**
   * QRY-813: what a writer holds is not applied to it again by a nested evaluation or the next query.
   */
  @Test
  @Verifies("QRY-813")
  void anUpdateIsAppliedOnceBeforeItsCommit() {
    run(context(CommitStrategy.EXPLICIT), "let $e := bit:eval(\"insert json 8 into jn:doc('j','r')\") return 1");
    final SirixQueryContext context = context(CommitStrategy.EXPLICIT);
    for (final int value : new int[] {8, 9}) {
      run(context, "insert json " + value + " into jn:doc('j','s')");
      run(context, "insert nodes <n" + value + "/> as last into xn:doc('x','r')/r");
    }
    session.getNodeTrx().orElseThrow().commit();
    json.lookup("j").getDatabase().beginResourceSession("s").getNodeTrx().orElseThrow().commit();
    xmlSession.getNodeTrx().orElseThrow().commit();
    assertEquals("[1,2,8]", serialized("jn:doc('j','r')"));
    assertEquals("[1,2,8,9]", serialized("jn:doc('j','s')"));
    assertEquals("<r><a/><b xmlns=\"\"/><n8 xmlns=\"\"/><n9 xmlns=\"\"/></r>", serialized("xn:doc('x','r')"));
  }

  private static void append(final JsonNodeTrx writer, final int value) {
    writer.moveToDocumentRoot();
    writer.moveToFirstChild();
    writer.insertNumberValueAsLastChild(value);
  }

  private static void assertRefused(final String code, final Runnable query) {
    assertEquals(code, assertThrows(QueryException.class, query::run).getCode().getLocalName());
  }

  private SirixQueryContext context(final CommitStrategy strategy) {
    return SirixQueryContext.createWithJsonStoreAndNodeStoreAndCommitStrategy(xml, json, strategy);
  }

  private void run(final String query) {
    run(context(CommitStrategy.AUTO), query);
  }

  private void run(final SirixQueryContext context, final String query) {
    new Query(SirixCompileChain.createWithNodeAndJsonStore(xml, json), query).evaluate(context);
  }

  private String serialized(final String query) {
    final StringWriter out = new StringWriter();
    new Query(SirixCompileChain.createWithNodeAndJsonStore(xml, json), query).serialize(context(CommitStrategy.AUTO),
        new PrintWriter(out, true));
    return out.toString();
  }
}
