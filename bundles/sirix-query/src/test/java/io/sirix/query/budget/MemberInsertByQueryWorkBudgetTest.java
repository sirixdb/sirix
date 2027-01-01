/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.budget;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.brackit.query.Query;
import io.brackit.query.QueryException;
import io.sirix.access.Databases;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.budget.EngineWorkCounters;
import io.sirix.budget.WorkCapture;
import io.sirix.budget.WorkCounter;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.spec.Verifies;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * A query that inserts a member has looked its name up, so the store reads no other member to find
 * out whether the name is there (TXN-915, clause 4). The control is the same insert by the cursor
 * of a transaction.
 */
@Isolated
@Verifies("TXN-915")
final class MemberInsertByQueryWorkBudgetTest {

  private static final int MEMBERS = 200;
  private static final WorkCounter READS = EngineWorkCounters.REPEATED_NAME_MEMBER_READS;
  private static final WorkCapture CAPTURE = WorkCapture.of(READS);

  @TempDir
  Path directory;

  private BasicJsonDBStore store;

  /** The names m0 to m199 in the first object, n0 to n199 in the second one. */
  @BeforeEach
  void open() {
    store = BasicJsonDBStore.newBuilder().location(directory).build();
    store.create("d", "r", "[" + object("m") + "," + object("n") + "]");
  }

  @AfterEach
  void close() {
    store.close();
  }

  private static String object(final String prefix) {
    return IntStream.range(0, MEMBERS)
                    .mapToObj(i -> "\"" + prefix + i + "\":" + i)
                    .collect(Collectors.joining(",", "{", "}"));
  }

  private String run(final String query) {
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    try (var context = SirixQueryContext.createWithJsonStore(store);
        var chain = SirixCompileChain.createWithJsonStore(store)) {
      new Query(chain, query).serialize(context, new PrintStream(out, true, StandardCharsets.UTF_8));
    }
    return out.toString(StandardCharsets.UTF_8);
  }

  @ParameterizedTest
  @ValueSource(strings = {"insert json {\"n7\":1} into jn:doc('d','r')[0]",
      "insert json {\"n7\":1,\"n8\":[1,2],\"n9\":{\"a\":1}} into jn:doc('d','r')[0]",
      "let $o := jn:doc('d','r')[0] return (insert json {\"n7\":1} into $o, insert json {\"n8\":1} into $o)",
      "for $o in jn:doc('d','r')[] return insert json {\"m7x\":1} into $o",
      "replace json value of jn:doc('d','r')[0].m7 with {\"m8\":1}"})
  void aQueryReadsNoMember(final String update) throws Exception {
    CAPTURE.run(() -> run(update)).assertExactly(READS, 0, "the query found no such member");
  }

  @Test
  void theCursorReadsTheMembers() throws Exception {
    try (var database = Databases.openJsonDatabase(directory.resolve("d"));
        var session = database.beginResourceSession("r");
        var writer = session.beginNodeTrx()) {
      CAPTURE.run(() -> {
        writer.moveToDocumentRoot();
        assertTrue(writer.moveToFirstChild());
        assertTrue(writer.moveToFirstChild());
        writer.insertObjectRecordAsLastChild("n7", new NumberValue(1));
      }).assertExactly(READS, MEMBERS, "the control: nobody knows whether the name is there");
      writer.rollback();
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"1", "\"t\"", "[1,{\"x\":2}]", "{\"x\":[3]}", "[]", "{}"})
  void theMemberHasItsValue(final String value) {
    run("insert json {\"n7\":" + value + "} into jn:doc('d','r')[0]");
    assertEquals(value, run("jn:doc('d','r')[0].n7"));
  }

  /**
   * What the query has looked up is right for that query only: the next one finds the member, and is
   * refused.
   */
  @Test
  void aNameThatIsThereIsNotInsertedTwice() {
    run("insert json {\"n7\":1} into jn:doc('d','r')[0]");
    final QueryException refused =
        assertThrows(QueryException.class, () -> run("insert json {\"n7\":2} into jn:doc('d','r')[0]"));
    assertEquals("JNUP0006", refused.getCode().getLocalName());
    assertEquals("1", run("jn:doc('d','r')[0].n7"));
    assertEquals(String.valueOf(MEMBERS + 1), run("count(bit:fields(jn:doc('d','r')[0])[])"));
  }
}
