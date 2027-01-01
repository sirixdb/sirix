/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.json;

import io.brackit.query.Query;
import io.brackit.query.QueryException;
import io.brackit.query.atomic.QNm;
import io.brackit.query.util.serialize.StringSerializer;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.SirixQueryContext.CommitStrategy;
import io.sirix.query.function.jn.JNFun;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.file.Path;
import java.time.Duration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

/** Several updates in one query, on the newest and on an older revision of a stored document. */
@Verifies("QRY-950")
final class JsonUpdatesTest {

  private static final String DOCUMENT = "{\"p\":1,\"l\":[{\"p\":1},{\"p\":2}],\"o\":{\"p\":5,\"l\":[1,2]}}";

  @TempDir
  Path directory;

  private BasicJsonDBStore store;

  @BeforeEach
  void create() {
    store = BasicJsonDBStore.newBuilder().location(directory).build();
    run("jn:store('d','r','" + DOCUMENT + "')");
  }

  @AfterEach
  void close() {
    store.close();
  }

  private void run(final String query) {
    try (var context = SirixQueryContext.createWithJsonStore(store);
        var chain = SirixCompileChain.createWithJsonStore(store)) {
      new Query(chain, query).evaluate(context);
    }
  }

  private String text(final String query) {
    final StringWriter out = new StringWriter();
    try (var context = SirixQueryContext.createWithJsonStore(store);
        var chain = SirixCompileChain.createWithJsonStore(store);
        var serializer = new StringSerializer(new PrintWriter(out))) {
      serializer.serialize(new Query(chain, query).evaluate(context));
    }
    return out.toString();
  }

  private String revision(final int revision) {
    return text("jn:doc('d','r'," + revision + ")");
  }

  private int newestRevision() {
    return Integer.parseInt(text("sdb:revision(jn:doc('d','r'))"));
  }

  @ParameterizedTest
  @CsvSource(delimiter = '|', quoteCharacter = '`', value = {
      "insert json {\"x\":1} into $d, insert json {\"y\":2} into $d | {\"p\":1,\"l\":[{\"p\":1},{\"p\":2}],\"o\":{\"p\":5,\"l\":[1,2]},\"x\":1,\"y\":2}",
      "replace json value of $d.p with 7, insert json {\"y\":2} into $d | {\"p\":7,\"l\":[{\"p\":1},{\"p\":2}],\"o\":{\"p\":5,\"l\":[1,2]},\"y\":2}",
      "append json 7 into $d.l, append json 8 into $d.l | {\"p\":1,\"l\":[{\"p\":1},{\"p\":2},7,8],\"o\":{\"p\":5,\"l\":[1,2]}}",
      "delete json $d.o, rename json $d.p as \"q\" | {\"q\":1,\"l\":[{\"p\":1},{\"p\":2}]}",
      "delete json $d.l[1], delete json $d.o.l[0] | {\"p\":1,\"l\":[{\"p\":1}],\"o\":{\"p\":5,\"l\":[2]}}"})
  @DisplayName("all updates of a query on an older revision are in the new one")
  void updatesOfAnOlderRevision(final String updates, final String expected) {
    run("insert json {\"later\":1} into jn:doc('d','r')");
    run("let $d := jn:doc('d','r',1) return (" + updates + ")");

    assertEquals(3, newestRevision());
    assertEquals(expected, revision(3));
    assertEquals(DOCUMENT, revision(1));
  }

  @ParameterizedTest
  @CsvSource(delimiter = '|', quoteCharacter = '`', value = {
      "delete json $d.o, insert json {\"k\":2} into $d.o | {\"p\":1,\"l\":[{\"p\":1},{\"p\":2}]}",
      "delete json $d.o, delete json $d.o.l[0] | {\"p\":1,\"l\":[{\"p\":1},{\"p\":2}]}",
      "delete json $d.o, delete json $d.o.p | {\"p\":1,\"l\":[{\"p\":1},{\"p\":2}]}",
      "delete json $d.o, append json 3 into $d.o.l | {\"p\":1,\"l\":[{\"p\":1},{\"p\":2}]}",
      "delete json $d.o, rename json $d.o.p as \"q\" | {\"p\":1,\"l\":[{\"p\":1},{\"p\":2}]}",
      "delete json $d.l[0], delete json $d.l[0].p | {\"p\":1,\"l\":[{\"p\":2}],\"o\":{\"p\":5,\"l\":[1,2]}}",
      "replace json value of $d.o with {\"p\":9}, replace json value of $d.o.p with 2 | {\"p\":1,\"l\":[{\"p\":1},{\"p\":2}],\"o\":{\"p\":9}}",
      "replace json value of $d.o with [3], replace json value of $d.o.l[0] with 7 | {\"p\":1,\"l\":[{\"p\":1},{\"p\":2}],\"o\":[3]}",
      "replace json value of $d.l[0] with 1, replace json value of $d.l[0].p with 7 | {\"p\":1,\"l\":[1,{\"p\":2}],\"o\":{\"p\":5,\"l\":[1,2]}}"})
  @DisplayName("an update of an object or array that the same query removes changes nothing else")
  void updatesOfWhatTheQueryRemoves(final String updates, final String expected) {
    run("let $d := jn:doc('d','r') return (" + updates + ")");

    assertEquals(expected, revision(2));
  }

  @Test
  @DisplayName("sdb:select-item gives the targets of two updates of an older revision, too")
  void updatesOfSelectedItems() {
    run("insert json {\"later\":1} into jn:doc('d','r')");
    run("let $d := jn:doc('d','r',1) return (replace json value of sdb:select-item($d, sdb:nodekey($d.o)) with 6, "
        + "delete json sdb:select-item($d, sdb:nodekey($d.l[0])), "
        + "replace json value of sdb:select-item($d, sdb:nodekey($d.o.l)) with 8)");

    assertEquals("{\"p\":1,\"l\":[{\"p\":2}],\"o\":6}", revision(3));
  }

  @Test
  @DisplayName("updates of two revisions of a resource do not go into one")
  void updatesOfTwoRevisions() {
    run("insert json {\"later\":1} into jn:doc('d','r')");
    final String newest = revision(2);
    for (final String order : new String[] {"1,2", "2,1"}) {
      final String[] revisions = order.split(",");
      final QueryException refused =
          assertThrows(QueryException.class, () -> run("(insert json {\"x\":1} into jn:doc('d','r'," + revisions[0]
              + "), insert json {\"y\":2} into jn:doc('d','r'," + revisions[1] + "))"));

      assertEquals(JNFun.ERR_UPDATES_OF_TWO_REVISIONS, refused.getCode());
      assertEquals(2, newestRevision());
      assertEquals(newest, revision(2));
    }
  }

  @Test
  @DisplayName("queries with a commit of their own add to one revision, and none drops what is not committed")
  void updatesBeforeAnExplicitCommit() {
    run("insert json {\"later\":1} into jn:doc('d','r')");
    try (var context = SirixQueryContext.createWithJsonStoreAndCommitStrategy(store, CommitStrategy.EXPLICIT);
        var chain = SirixCompileChain.createWithJsonStore(store)) {
      new Query(chain, "insert json {\"x\":1} into jn:doc('d','r',1)").evaluate(context);
      new Query(chain, "insert json {\"y\":2} into jn:doc('d','r',1)").evaluate(context);
      final QueryException refused = assertThrows(QueryException.class,
          () -> new Query(chain, "insert json {\"z\":3} into jn:doc('d','r',2)").evaluate(context));
      assertEquals(JNFun.ERR_UPDATES_OF_TWO_REVISIONS, refused.getCode());
      final var session = ((JsonDBObject) store.lookup("d").getDocument("r")).getResourceSession();
      try (var writer = session.getNodeTrx().orElseThrow()) {
        writer.commit();
      }
    }

    assertEquals(3, newestRevision());
    assertEquals(DOCUMENT.substring(0, DOCUMENT.length() - 1) + ",\"x\":1,\"y\":2}", revision(3));
  }

  /** The query reads the item through the writer that stores the copy. */
  @ParameterizedTest
  @DisplayName("an item of an open writer is inserted into itself as a copy of what it was")
  @CsvSource(delimiter = '|', quoteCharacter = '~', textBlock = """
      append json $d into $d.l                            | {"l":[1,{"l":[1],"o":{"p":5}}],"o":{"p":5}}
      append json $d.l into $d.l                          | {"l":[1,[1]],"o":{"p":5}}
      insert json $d.l into $d.l at position 0            | {"l":[[1],1],"o":{"p":5}}
      insert json {"q":$d} into $d.o                      | {"l":[1],"o":{"p":5,"q":{"l":[1],"o":{"p":5}}}}
      append json {"q":$d.l} into $d.l                    | {"l":[1,{"q":[1]}],"o":{"p":5}}
      append json {"a":1,"q":[2,$d.o]} into $d.l          | {"l":[1,{"a":1,"q":[2,{"p":5}]}],"o":{"p":5}}
      insert json $d.o into $d                            | {"l":[1],"o":{"p":5},"p":5}
      replace json value of $d.o.p with $d.o              | {"l":[1],"o":{"p":{"p":5}}}
      replace json value of $d.o with [$d,$d.o]           | {"l":[1],"o":[{"l":[1],"o":{"p":5}},{"p":5}]}
      (append json $d into $d.l, append json 2 into $d.l) | {"l":[1,{"l":[1],"o":{"p":5}},2],"o":{"p":5}}
      """)
  void anItemOfAWriterIntoItself(final String updates, final String expected) {
    run("jn:store('d','s','{\"l\":[1],\"o\":{\"p\":4}}')");
    final var collection = store.lookup("d");
    final var session = ((JsonDBObject) collection.getDocument("s")).getResourceSession();
    try (var writer = session.beginNodeTrx();
        var context = SirixQueryContext.createWithJsonStoreAndCommitStrategy(store, CommitStrategy.EXPLICIT);
        var chain = SirixCompileChain.createWithJsonStore(store)) {
      // A change that is not committed is part of the item.
      writer.moveToDocumentRoot();
      writer.moveToFirstChild();
      writer.moveToLastChild();
      writer.moveToFirstChild();
      writer.setNumberValue(5);
      writer.moveToDocumentRoot();
      writer.moveToFirstChild();
      context.bind(new QNm("d"), new JsonDBObject(writer, collection));

      assertTimeoutPreemptively(Duration.ofSeconds(20),
          () -> new Query(chain, "declare variable $d external; " + updates).evaluate(context));

      writer.commit();
    }
    assertEquals(expected, text("jn:doc('d','s')"));
  }

  @Test
  @DisplayName("an item of an open writer is copied into an item of the committed revision")
  void anItemOfAWriterIntoACommittedItem() {
    final var collection = store.lookup("d");
    final var session = ((JsonDBObject) collection.getDocument("r")).getResourceSession();
    try (var writer = session.beginNodeTrx();
        var context = SirixQueryContext.createWithJsonStoreAndCommitStrategy(store, CommitStrategy.EXPLICIT);
        var chain = SirixCompileChain.createWithJsonStore(store)) {
      writer.moveToDocumentRoot();
      writer.moveToFirstChild();
      final var item = new JsonDBObject(writer, collection);
      context.bind(new QNm("o"), item.get(new QNm("o")));

      new Query(chain, "declare variable $o external; replace json value of jn:doc('d','r').l[0] with $o").evaluate(
          context);

      writer.commit();
    }
    assertEquals("{\"p\":1,\"l\":[{\"p\":5,\"l\":[1,2]},{\"p\":2}],\"o\":{\"p\":5,\"l\":[1,2]}}",
        text("jn:doc('d','r')"));
  }

  @Test
  @DisplayName("a writer without changes is taken to the revision that is updated")
  void anUnusedWriterIsReverted() {
    run("insert json {\"later\":1} into jn:doc('d','r')");
    final var session = ((JsonDBObject) store.lookup("d").getDocument("r")).getResourceSession();
    try (var writer = session.beginNodeTrx()) {
      run("insert json {\"x\":1} into jn:doc('d','r',1)");
    }

    assertEquals(DOCUMENT.substring(0, DOCUMENT.length() - 1) + ",\"x\":1}", revision(3));
  }

  @Test
  @DisplayName("a member without a value is stored as null, as it is printed")
  void aMemberWithoutAValueIsNull() {
    assertEquals("{\"x\":null}", text("{\"x\":()}"));
    run("let $d := jn:doc('d','r') return (insert json {\"x\":()} into $d, replace json value of $d.o with {\"y\":()}, "
        + "replace json value of $d.l with [{\"z\":(),\"u\":1}])");

    assertEquals("{\"p\":1,\"l\":[{\"z\":null,\"u\":1}],\"o\":{\"y\":null},\"x\":null}", revision(2));
  }
}
