/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.json;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.google.gson.stream.JsonReader;
import io.brackit.query.Query;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.service.json.shredder.JacksonJsonShredder;
import io.sirix.spec.Verifies;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.io.StringReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/** TXN-922 for the ways in which a store and a query import a document. */
@Verifies("TXN-922")
final class JsonImportTextsTest {

  @TempDir
  Path directory;

  @FunctionalInterface
  private interface Import {
    void run(BasicJsonDBStore store, String text) throws IOException;
  }

  private List<Import> imports() {
    return List.of((store, text) -> store.create("d", "r", text),
        (store, text) -> store.create("d", "r", Files.writeString(directory.resolve("input.json"), text)),
        (store, text) -> store.create("d", "r", new JsonReader(new StringReader(text))),
        (store, text) -> store.create("d", "r", JacksonJsonShredder.createStringParser(text)),
        (store, text) -> store.createParallel("d", "r",
            new ByteArrayInputStream(text.getBytes(StandardCharsets.UTF_8))),
        (store, text) -> store.createParallel("d", "r", new StringReader(text)),
        (store, text) -> query(store, "jn:store('d','r','" + text.replace("&", "&amp;").replace("'", "''") + "')"),
        (store, text) -> {
          final Path file = Files.writeString(directory.resolve("input.json"), text);
          query(store, "jn:load('d','r','" + file + "')");
        });
  }

  private static String query(final BasicJsonDBStore store, final String query) {
    try (var context = SirixQueryContext.createWithJsonStore(store);
        var chain = SirixCompileChain.createWithJsonStore(store)) {
      final ByteArrayOutputStream out = new ByteArrayOutputStream();
      new Query(chain, query).serialize(context, new PrintStream(out, true, StandardCharsets.UTF_8));
      return out.toString(StandardCharsets.UTF_8);
    }
  }

  static Stream<String> refused() {
    return Stream.of("[{\"a\":}]", "[1][2]", "[1]x", "[1,]", "[1,,2]", "[1 2]", "[01]", "[1.]", "[TRUE]", "['a']",
        "[1] // end", "{\"a\":1}{\"b\":2}", "{\"a\":1,}", "1 2", "TRUE", "01", " ");
  }

  @ParameterizedTest
  @MethodSource("refused")
  void noImportTakesIt(final String text) throws IOException {
    int route = 0;
    for (final Import load : imports()) {
      final int number = route++;
      try (var store = BasicJsonDBStore.newBuilder().location(directory.resolve("s" + number)).build()) {
        assertThrows(RuntimeException.class, () -> load.run(store, text), () -> "route " + number + ": " + text);
      }
    }
  }

  static Stream<String> taken() {
    return Stream.of("[1,2] \n", " {\"a\" : [ {} , -0.5e1 ] }", "[\"\u00e9\",true,null]", " -2.50 ", "\"\u00e9\"",
        "true", "null");
  }

  @ParameterizedTest
  @MethodSource("taken")
  void everyImportTakesIt(final String text) throws IOException {
    int route = 0;
    String first = null;
    for (final Import load : imports()) {
      try (var store = BasicJsonDBStore.newBuilder().location(directory.resolve("s" + route)).build()) {
        load.run(store, text);
        final String stored = query(store, "jn:doc('d','r')");
        if (first == null) {
          first = stored;
        }
        assertEquals(first, stored, "route " + route++ + ": " + text);
      }
    }
  }
}
