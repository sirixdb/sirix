/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.json;

import io.brackit.query.Query;
import io.brackit.query.util.serialize.StringSerializer;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** Several updates of a stored document in one query. */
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
}
