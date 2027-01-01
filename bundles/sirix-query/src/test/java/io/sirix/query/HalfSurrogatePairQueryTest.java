/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.brackit.query.Query;
import io.sirix.JsonTestHelper;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.spec.Verifies;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Queries that store text refuse half a surrogate pair, and queries that look for one find no
 * {@code ?} (TXN-921).
 */
final class HalfSurrogatePairQueryTest {

  private static final String DOCUMENT = "[{\"a?\":1,\"b\":\"?\",\"c\":[\"?\"]}]";

  @TempDir
  Path directory;

  private BasicJsonDBStore store;
  private SirixQueryContext context;
  private SirixCompileChain chain;

  @BeforeEach
  void open() {
    store = BasicJsonDBStore.newBuilder().location(directory).build();
    context = SirixQueryContext.createWithJsonStore(store);
    chain = SirixCompileChain.createWithJsonStore(store);
    run("jn:store('db','data','" + DOCUMENT + "')");
  }

  @AfterEach
  void close() {
    chain.close();
    context.close();
    store.close();
    JsonTestHelper.closeEverything();
  }

  private String run(final String query) {
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    new Query(chain, query).serialize(context, new PrintStream(out, true, StandardCharsets.UTF_8));
    return out.toString(StandardCharsets.UTF_8).strip();
  }

  @ParameterizedTest
  @ValueSource(strings = {"insert json {\"x\uD800\":1} into $d[0]", "insert json {\"x\":\"y\uD800\"} into $d[0]",
      "insert json {\"x\":[1,{\"y\":\"z\uD800\"}]} into $d[0]", "replace json value of $d[0].b with \"b\uD800\"",
      "rename json $d[0].b as \"b\uD800\"", "append json \"b\uD800\" into $d[0].c",
      "insert json \"b\uD800\" into $d[0].c at position 0", "replace json value of $d[0].c[0] with \"b\uD800\""})
  @Verifies("TXN-921")
  void anUpdateIsRefusedAsAWhole(final String update) {
    final String query =
        "let $d := jn:doc('db','data') return (replace json value of $d[0].\"a?\" with 7, " + update + ")";
    final String message = messages(assertThrows(RuntimeException.class, () -> run(query)));
    assertTrue(message.contains("U+D800 at index "), message);

    // A context keeps the updates of a query that failed; the caller drops them.
    context.setUpdateList(null);
    assertEquals(DOCUMENT, run("jn:doc('db','data')"));
    run("let $d := jn:doc('db','data') return replace json value of $d[0].b with \"\uD83D\uDE00\"");
    assertEquals("\"\uD83D\uDE00\"", run("jn:doc('db','data')[0].b"));
  }

  @ParameterizedTest
  @ValueSource(strings = {"jn:store('db','new','[\"b\\uD800\"]')", "jn:store('db','new','[{\"b\\uD800\":1}]')",
      "jn:store('db','new','[\"b\uD800\"]')"})
  @Verifies("TXN-921")
  void aStoredTextIsRefused(final String query) {
    final String message = messages(assertThrows(RuntimeException.class, () -> run(query)));
    assertTrue(message.contains("U+D800 at index 1"), message);
    assertEquals(DOCUMENT, run("jn:doc('db','data')"));
  }

  /** A file is UTF-8 whatever the default charset of the machine, and other bytes are refused. */
  @Test
  @Verifies("TXN-921")
  void aLoadedFileIsUtf8OrRefused() throws IOException {
    final Path file = directory.resolve("input.json");
    Files.writeString(file, "[\"\u00E9\uD83D\uDE00\"]");
    run("jn:load('db','good','" + file + "')");
    assertEquals("[\"\u00E9\uD83D\uDE00\"]", run("jn:doc('db','good')"));

    Files.write(file, new byte[] {'[', '"', (byte) 0xE9, '"', ']'});
    assertThrows(RuntimeException.class, () -> run("jn:load('db','bad','" + file + "')"));
    // Nothing of the refused load stays, not even its name (TXN-407).
    assertThrows(RuntimeException.class, () -> run("jn:doc('db','bad')"));
    Files.writeString(file, "[1]");
    run("jn:load('db','bad','" + file + "')");
    assertEquals("[1]", run("jn:doc('db','bad')"));

    Files.writeString(file, "[1,\"b\\uD800\"]");
    final String message =
        messages(assertThrows(RuntimeException.class, () -> run("jn:load('db','half','" + file + "')")));
    assertTrue(message.contains("U+D800 at index 1"), message);
  }

  @ParameterizedTest
  @ValueSource(strings = {"count(for $r in jn:doc('db','data')[] where $r.b eq \"\uD800\" return $r)",
      "count(for $r in jn:doc('db','data')[] where $r.b eq \"\uD800\" and $r.\"a?\" eq 1 return $r)",
      "count(for $r in jn:doc('db','data')[] where $r.b eq \"\uDC00\" or $r.b eq \"\uDBFF\" return $r)"})
  @Verifies("TXN-921")
  void aSearchFindsNoQuestionMark(final String query) {
    assertEquals("0", run(query));
    assertEquals("1", run(query.replace('\uD800', '?').replace('\uDC00', '?')));
  }

  private static String messages(final Throwable refusal) {
    final StringBuilder messages = new StringBuilder();
    for (Throwable cause = refusal; cause != null; cause = cause.getCause()) {
      messages.append(cause.getMessage()).append('\n');
    }
    return messages.toString();
  }
}
