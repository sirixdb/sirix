package io.sirix.query;

import io.brackit.query.Query;
import io.brackit.query.atomic.Int32;
import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jdm.json.Array;
import io.brackit.query.jdm.json.Object;
import io.brackit.query.jsonitem.array.DArray;
import io.brackit.query.jsonitem.object.ArrayObject;
import io.brackit.query.util.serialize.Serializer;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.io.StorageType;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * QRY-811: a JSON document node is printed as the value the document holds, by every serializer of
 * SirixDB.
 */
@Verifies("QRY-811")
final class JsonDocumentNodeOutputTest {

  private static final String DOCUMENT = "sdb:select-item($d, 0)";

  /**
   * What writes a query result: the shell, MCP and xn:serialize use the first two, REST and the CLI
   * the others.
   */
  private enum Output {
    TEXT {
      @Override
      String of(final BiFunction<Serializer, String, Void> run, final String query) {
        return text(run, query, false);
      }
    },
    PRETTY_TEXT {
      @Override
      String of(final BiFunction<Serializer, String, Void> run, final String query) {
        return text(run, query, true);
      }
    },
    JSON {
      @Override
      String of(final BiFunction<Serializer, String, Void> run, final String query) {
        return json(run, query, false);
      }
    },
    PRETTY_JSON {
      @Override
      String of(final BiFunction<Serializer, String, Void> run, final String query) {
        return json(run, query, true);
      }
    },
    XML {
      @Override
      String of(final BiFunction<Serializer, String, Void> run, final String query) {
        final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        final XmlDBSerializer serializer =
            new XmlDBSerializer(new PrintStream(bytes, true, StandardCharsets.UTF_8), false, false);
        run.apply(serializer, query);
        serializer.close();
        return bytes.toString(StandardCharsets.UTF_8);
      }
    };

    abstract String of(BiFunction<Serializer, String, Void> run, String query);

    private static String text(final BiFunction<Serializer, String, Void> run, final String query,
        final boolean format) {
      final StringWriter text = new StringWriter();
      run.apply(new SirixStringSerializer(new PrintWriter(text)).setFormat(format), query);
      return text.toString();
    }

    private static String json(final BiFunction<Serializer, String, Void> run, final String query,
        final boolean format) {
      final StringBuilder text = new StringBuilder();
      final JsonDBSerializer serializer = new JsonDBSerializer(text, format);
      run.apply(serializer, query);
      serializer.close();
      // The wrapper of a stored item names its revision and its time; they are the same for both items.
      return text.toString();
    }
  }

  @TempDir
  Path directory;

  /** Each query once with the document node and once with the value it holds. */
  @ParameterizedTest
  @EnumSource(Output.class)
  void aDocumentNodeIsPrintedAsItsValue(final Output output) {
    final String[] documents = {"{\"a\":[1,{\"b\":\"x\\\"y\"}],\"c\":null}", "[1,\"two\",[],{}]", "{}", "[]"};
    final String[] queries = {"%s", "[[%s], [[%s], 1], {\"a\": [%s]}]", "(%s, %s)", "(1, %s, \"x\", %s)", "{\"k\": %s}",
        "[%s, 2]", "{\"k\": {\"l\": [%s, {\"m\": %s}]}, \"n\": %s, \"o\": [[%s]]}",
        "for $i in (1, 2) return {\"i\": $i, \"d\": %s}", "{\"s\": (%s, 3, %s)}",
        "{\"s\": ([1, %s], [2, %s], {\"t\": (%s, [%s])})}", "({\"k\": [1, %s]}, [%s], %s, \"z\")"};
    final List<Consumer<JsonNodeTrx>> scalars = List.of(writer -> writer.insertStringValueAsFirstChild("te\"x t"),
        writer -> writer.insertNumberValueAsFirstChild(17),
        writer -> writer.insertNumberValueAsFirstChild(new BigDecimal("1.50")),
        writer -> writer.insertBooleanValueAsFirstChild(true), JsonNodeTrx::insertNullValueAsFirstChild);
    for (int i = 0; i < scalars.size(); i++) {
      write("db" + (documents.length + i), scalars.get(i));
    }
    try (final BasicJsonDBStore store = store()) {
      for (int i = 0; i < documents.length + scalars.size(); i++) {
        if (i < documents.length) {
          store.create("db" + i, "r", documents[i]);
        }
        for (final String query : queries) {
          assertEquals(print(store, output, "db" + i, query.replace("%s", "$d")),
              print(store, output, "db" + i, query.replace("%s", DOCUMENT)), "document " + i + " in " + query);
        }
      }
    }
  }

  @Test
  void theTextIsTheJsonOfTheDocument() {
    try (final BasicJsonDBStore store = store()) {
      store.create("db", "r", "{\"a\":[1,{\"b\":\"x\"}],\"c\":null}");
      assertEquals("{\"a\":[1,{\"b\":\"x\"}],\"c\":null}", print(store, Output.TEXT, "db", DOCUMENT));
      assertEquals("{\"k\":{\"a\":[1,{\"b\":\"x\"}],\"c\":null}}",
          print(store, Output.TEXT, "db", "{\"k\": " + DOCUMENT + "}"));
      assertEquals("{\"a\":[1,{\"b\":\"x\"}],\"c\":null}",
          print(store, Output.TEXT, "db", "xn:serialize(" + DOCUMENT + ", false(), ())"));
    }
  }

  @Test
  void anEmptyResultPrintsNothing() {
    try (final BasicJsonDBStore store = store()) {
      store.create("db", "r", "{}");
      assertEquals("", print(store, Output.TEXT, "db", "()"));
      assertEquals("", print(store, Output.PRETTY_TEXT, "db", "()"));
    }
  }

  /** What is shown in place of a constructed value is for the printer only. */
  @Test
  void aViewAnswersThePrinterOnly() {
    final DocumentValues values = new DocumentValues();
    final Object object = (Object) values.of(new ArrayObject(new QNm[] {new QNm("a")}, new Sequence[] {new Int32(1)}));
    assertThrows(UnsupportedOperationException.class, object::names);
    final Array array = (Array) values.of(new DArray(List.of(new Int32(1))));
    assertThrows(UnsupportedOperationException.class, array::values);
  }

  /** REST-203: a document that holds nothing is the JSON value null. */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aDocumentWithoutAValueIsNull(final boolean pretty) {
    write("empty", writer -> {
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"a\":1}"));
      writer.moveToDocumentRoot();
      writer.moveToFirstChild();
      writer.remove();
    });
    final Output output = pretty
        ? Output.PRETTY_TEXT
        : Output.TEXT;
    try (final BasicJsonDBStore store = store()) {
      final String root = "sdb:select-item(jn:doc('empty','r', 1), 0)";
      final String empty = "jn:future(" + root + ")";
      assertEquals("{\"a\":1}".replaceAll("\\s", ""), print(store, output, "empty", root).replaceAll("\\s", ""));
      assertEquals("null", print(store, output, "empty", empty));
      assertEquals("{\"k\":null}", print(store, output, "empty", "{\"k\": " + empty + "}").replaceAll("\\s", ""));
    }
  }

  /** A document node of an older revision is printed as it was there. */
  @Test
  void aDocumentNodeIsPrintedInItsRevision() {
    try (final BasicJsonDBStore store = store()) {
      store.create("db", "r", "{\"a\":1}");
      print(store, Output.TEXT, "db", "replace json value of $d.a with 2");
      assertEquals("{\"a\":2}", print(store, Output.TEXT, "db", DOCUMENT));
      assertEquals("{\"a\":1}", print(store, Output.TEXT, "db", "sdb:select-item(jn:doc('db','r',1), 0)"));
      assertEquals("[{\"a\":1},{\"a\":2}]",
          print(store, Output.TEXT, "db", "[sdb:select-item(jn:doc('db','r',1), 0), " + DOCUMENT + "]"));
      assertEquals("{\"a\":1} {\"a\":2}", print(store, Output.TEXT, "db", "jn:all-times(" + DOCUMENT + ")"));
    }
  }

  private void write(final String name, final Consumer<JsonNodeTrx> content) {
    final Path path = directory.resolve(name);
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final var database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("r").build());
      try (final var session = database.beginResourceSession("r"); final JsonNodeTrx writer = session.beginNodeTrx()) {
        content.accept(writer);
        writer.commit();
      }
    }
  }

  private BasicJsonDBStore store() {
    return BasicJsonDBStore.newBuilder().location(directory).storageType(StorageType.FILE_CHANNEL).build();
  }

  private static String print(final BasicJsonDBStore store, final Output output, final String database,
      final String expression) {
    try (final SirixQueryContext context = SirixQueryContext.createWithJsonStore(store);
        final SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store)) {
      return output.of((serializer, query) -> {
        new Query(chain, query).serialize(context, serializer);
        return null;
      }, database.equals("empty")
          ? expression
          : "let $d := jn:doc('" + database + "','r') return " + expression);
    }
  }
}
