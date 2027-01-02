package io.sirix.query;

import io.brackit.query.Query;
import io.brackit.query.QueryException;
import io.brackit.query.node.parser.DocumentParser;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.index.projection.XmlRandomEdits;
import io.sirix.query.node.BasicXmlDBStore;
import io.sirix.query.scan.XmlProjectionReader;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * QRY-912 over random histories: after each commit random queries give the same answer, or the same
 * error, with the indexes as from the document, for the new revision and for the older ones.
 */
@Verifies("QRY-912")
final class XmlProjectionQueryHistoryTest {

  private static final int HISTORIES = Integer.getInteger("sirix.test.xmlQueryHistories", 40);
  private static final long SEED = Long.getLong("sirix.test.xmlQuerySeed", 912_000L);
  private static final int COMMITS = 4;
  private static final int QUERIES = 40;

  private static final String[] RECORDS = {"/rs/r", "/rs/r", "//r", "/rs/r/d", "//d"};
  private static final String[] FIELDS = {"@id", "@s", "n", "s", "d", "d/e", "/n"};
  /** The types of an index, by the texts of its history; now and then they do not fit. */
  private static final String[][] TYPES =
      {{"long", "long", "double", "string"}, {"double", "double", "double", "string", "long"},
          {"string", "string", "string", "long"}, {"long", "double", "string", "boolean"}};
  private static final String[] NUMBERS = {"1", "2", "7", "0", "-1", "1.5", "3e0", "9007199254740993", "10"};
  private static final String[] STRINGS = {"\"1\"", "\"a b\"", "\"\"", "\"x\"", "\"10\"", "\" 3 \"", "\"1.50\""};
  private static final String[] GENERAL = {"=", "!=", "<", "<=", ">", ">="};
  private static final String[] VALUE = {"eq", "ne", "lt", "le", "gt", "ge"};

  /**
   * The texts of a history with tidy records: whole numbers, decimal numbers, or words among the
   * numbers.
   */
  private static final String[][] TEXTS =
      {{"1", "2", "7", "10", "-3", "0"}, {"1", "2.5", "0.1", "10", "-7"}, {"1", "2", "10", "a", "b", ""}};

  @TempDir
  Path directory;

  @Test
  void everyRevisionAnswersAsItsDocument() {
    final long before = XmlProjectionReader.servedCount();
    final long failed = XmlProjectionReader.failedCount();
    try (var store = BasicXmlDBStore.newBuilder().location(directory).buildPathSummary(true).build();
        var indexed = SirixCompileChain.createWithNodeStore(store);
        var document = SirixCompileChain.createWithNodeStoreWithoutAutoWiring(store);
        var ctx = SirixQueryContext.createWithNodeStore(store)) {
      for (int history = 0; history < HISTORIES; history++) {
        history(store, indexed, document, ctx, history);
      }
    }
    assertEquals(failed, XmlProjectionReader.failedCount(), "an index could not be read");
    final long served = XmlProjectionReader.servedCount() - before;
    assertTrue(served > HISTORIES * 50L, () -> "only " + served + " queries read an index");
  }

  private static void history(final BasicXmlDBStore store, final SirixCompileChain indexed,
      final SirixCompileChain document, final SirixQueryContext ctx, final int number) {
    final var random = new Random(SEED + number);
    final var edits = new XmlRandomEdits(random);
    final var history = new StringBuilder("history " + number + ": ");
    final String[] texts = number % 4 == 3
        ? null
        : TEXTS[number % 4];
    final String database = "db" + number;
    store.create(database, "r", new DocumentParser(texts == null
        ? edits.document(history)
        : tidyDocument(random, texts, history)));
    final List<String> records = new ArrayList<>(List.of(pick(random, RECORDS)));
    for (int index = random.nextInt(3); index >= 0; index--) {
      final String record = pick(random, RECORDS);
      final String create = index(record, TYPES[number % 4], random);
      for (int weight = 0; weight < 3; weight++) {
        records.add(record);
      }
      history.append(create).append(' ');
      new Query(document,
          "let $doc := xn:doc('" + database + "','r') let $i := " + create + " return sdb:commit($doc)").evaluate(ctx);
    }
    final XmlResourceSession session = store.lookup(database).getDatabase().beginResourceSession("r");
    compare(indexed, document, ctx, database, session.getMostRecentRevisionNumber(), records, random, history);
    final XmlNodeTrx trx = session.getNodeTrx().orElseThrow(); // the writer that sdb:commit leaves open
    for (int commit = 0; commit < COMMITS; commit++) {
      for (int edit = random.nextInt(4); edit >= 0; edit--) {
        if (texts == null) {
          edits.apply(trx, history);
        } else {
          tidyEdit(trx, random, texts, history);
        }
      }
      trx.commit();
      history.append("| ");
      compare(indexed, document, ctx, database, session.getMostRecentRevisionNumber(), records, random, history);
    }
    compare(indexed, document, ctx, database, 1 + random.nextInt(session.getMostRecentRevisionNumber()), records,
        random, history);
  }

  // ---------------- records that an index holds ----------------

  private static String tidyDocument(final Random random, final String[] texts, final StringBuilder history) {
    final StringBuilder xml = new StringBuilder("<rs>");
    for (int record = random.nextInt(9); record >= 0; record--) {
      xml.append(tidyRecord(random, texts));
    }
    history.append(xml.append("</rs>"));
    return xml.toString();
  }

  /** Each field once or not at all, and now and then a record in the record. */
  private static String tidyRecord(final Random random, final String[] texts) {
    final StringBuilder xml = new StringBuilder("<r");
    for (final String attribute : List.of("id", "s")) {
      if (random.nextInt(4) != 0) {
        xml.append(' ').append(attribute).append("=\"").append(pick(random, texts)).append('"');
      }
    }
    xml.append('>');
    for (final String field : List.of("n", "s")) {
      if (random.nextInt(4) != 0) {
        xml.append('<').append(field).append('>').append(pick(random, texts)).append("</").append(field).append('>');
      }
    }
    if (random.nextInt(3) == 0) {
      xml.append("<d>").append(pick(random, texts)).append("</d>");
    }
    if (random.nextInt(12) == 0) {
      xml.append(tidyRecord(random, texts));
    }
    return xml.append("</r>").toString();
  }

  /** Another text, or a record that comes, goes or moves. */
  private static void tidyEdit(final XmlNodeTrx trx, final Random random, final String[] texts,
      final StringBuilder history) {
    final List<Long> records = new ArrayList<>();
    final List<Long> values = new ArrayList<>();
    trx.moveToDocumentRoot();
    trx.moveToFirstChild();
    final long root = trx.getNodeKey();
    for (boolean record = trx.moveToFirstChild(); record; record = trx.moveToRightSibling()) {
      final long key = trx.getNodeKey();
      records.add(key);
      for (boolean field = trx.moveToFirstChild(); field; field = trx.moveToRightSibling()) {
        final long element = trx.getNodeKey();
        if (trx.moveToFirstChild() && trx.isText()) {
          values.add(trx.getNodeKey());
        }
        trx.moveTo(element);
      }
      trx.moveTo(key);
    }
    final int edit = random.nextInt(5);
    history.append(" edit ").append(edit);
    if (edit == 0 && !records.isEmpty()) {
      trx.moveTo(records.get(random.nextInt(records.size())));
      history.append(" remove ").append(trx.getNodeKey());
      trx.remove();
    } else if (edit == 1 && records.size() > 1) {
      final long moved = records.getLast();
      trx.moveTo(root);
      history.append(" first ").append(moved);
      trx.moveSubtreeToFirstChild(moved);
    } else if (edit < 4 && !values.isEmpty()) {
      trx.moveTo(values.get(random.nextInt(values.size())));
      final String text = pick(random, texts);
      history.append(" text ").append(trx.getNodeKey()).append(" '").append(text).append('\'');
      if (!text.isEmpty()) {
        trx.setValue(text);
      }
    } else {
      final String record = tidyRecord(random, texts);
      history.append(' ').append(record);
      trx.moveTo(root);
      trx.insertSubtreeAsFirstChild(XmlShredder.createStringReader(record), XmlNodeTrx.Commit.No);
    }
  }

  private static void compare(final SirixCompileChain indexed, final SirixCompileChain document,
      final SirixQueryContext ctx, final String database, final int revision, final List<String> records,
      final Random random, final StringBuilder history) {
    for (int number = 0; number < QUERIES; number++) {
      final String query = query(
          "xn:doc('" + database + "','r'," + revision + ")" + records.get(random.nextInt(records.size())), random);
      final String expected = run(document, ctx, query);
      final String read = run(indexed, ctx, query);
      assertEquals(expected, read, () -> query + " gives <" + read + "> and not <" + expected + ">\n of " + history);
    }
  }

  private static String run(final SirixCompileChain chain, final SirixQueryContext ctx, final String query) {
    final var out = new ByteArrayOutputStream();
    try {
      new Query(chain, query).serialize(ctx, new PrintStream(out, true, StandardCharsets.UTF_8));
    } catch (final QueryException failed) {
      assertTrue(!"err:XPST0003".equals(failed.getCode().toString()), query);
      return "error " + failed.getCode();
    }
    return out.toString(StandardCharsets.UTF_8);
  }

  private static String index(final String records, final String[] typed, final Random random) {
    final List<String> fields = new ArrayList<>();
    final List<String> types = new ArrayList<>();
    for (final String field : FIELDS) {
      if (random.nextInt(10) != 0) {
        fields.add("'" + records + "/" + field + "'");
        types.add("'" + pick(random, typed) + "'");
      }
    }
    if (fields.isEmpty()) {
      fields.add("'" + records + "/n'");
      types.add("'string'");
    }
    return "xn:create-projection-index($doc,'" + records + "',(" + String.join(",", fields) + "),("
        + String.join(",", types) + "))";
  }

  // ---------------- queries ----------------

  private static String query(final String records, final Random random) {
    if (random.nextInt(3) == 0) {
      final String filtered = records + "[?" + condition("", random) + "]" + (random.nextInt(4) == 0
          ? "[?" + condition("", random) + "]"
          : "");
      return switch (random.nextInt(4)) {
        case 0 -> filtered;
        case 1 -> filtered + "/" + step(random);
        case 2 -> "count(" + filtered + ")";
        default -> pick(random, "count", "sum", "avg", "min", "max") + "(" + (random.nextBoolean()
            ? filtered
            : records) + "/" + step(random) + ")";
      };
    }
    final String loop = "for $r in " + records + (random.nextInt(3) != 0
        ? " where " + condition("$r/", random)
        : "");
    return switch (random.nextInt(7)) {
      case 0 -> loop + " return " + result(random);
      case 1 -> loop + order(random) + " return " + result(random);
      case 2 -> "subsequence(" + loop + order(random) + " return " + result(random) + ", " + (1 + random.nextInt(2))
          + ", " + (1 + random.nextInt(3)) + ")";
      case 3 -> pick(random, "count", "sum", "avg", "min", "max") + "(" + loop + " return " + value(random) + ")";
      case 4 ->
        pick(random, "distinct-values", "string-join", "data", "count") + "(" + loop + " return " + field(random) + ")";
      default -> loop + " let $k := " + field(random) + " group by $k" + (random.nextInt(3) == 0
          ? " order by " + pick(random, "$k", "count($r)", "count($r) descending, $k")
          : "") + " return <g k=\"{$k}\">{"
          + pick(random, "count($r)", "sum(" + field(random) + ")", "avg(" + field(random) + ")",
              "min(" + field(random) + "), count($r)", "max(" + field(random) + ")",
              "string($k), count(" + field(random) + ")")
          + "}</g>";
    };
  }

  private static String order(final Random random) {
    final String key = field(random);
    return " order by " + pick(random, key, "xs:double(" + key + ")") + pick(random, "", " descending")
        + (random.nextInt(4) == 0
            ? ", " + field(random)
            : "");
  }

  private static String result(final Random random) {
    return switch (random.nextInt(8)) {
      case 0 -> "$r";
      case 1 -> field(random);
      case 2 -> "string(" + field(random) + ")";
      case 3 -> "<x a=\"{" + field(random) + "}\">{string(" + field(random) + ")}</x>";
      case 4 -> "{\"a\": " + value(random) + "}";
      case 5 -> "if (" + condition("$r/", random) + ") then data(" + field(random) + ") else \"no\"";
      case 6 -> field(random) + " || \"-\"";
      default -> value(random);
    };
  }

  private static String value(final Random random) {
    return switch (random.nextInt(5)) {
      case 0 -> field(random) + " + 1";
      case 1 -> "xs:double(" + field(random) + ")";
      case 2 -> field(random) + " * " + field(random);
      default -> field(random);
    };
  }

  private static String condition(final String from, final Random random) {
    return switch (random.nextInt(12)) {
      case 0 -> comparison(from, random) + " and " + comparison(from, random);
      case 1 -> comparison(from, random) + " or " + comparison(from, random);
      case 2 -> "not(" + comparison(from, random) + ")";
      case 3 ->
        comparison(from, random) + " and (" + comparison(from, random) + " or " + comparison(from, random) + ")";
      case 4 -> "exists(" + from + step(random) + ")";
      case 5 -> "contains(" + from + step(random) + ", \"1\")";
      default -> comparison(from, random);
    };
  }

  private static String comparison(final String from, final Random random) {
    final String field = from + step(random);
    return switch (random.nextInt(9)) {
      case 0 -> "xs:double(" + field + ") " + pick(random, VALUE) + " " + pick(random, NUMBERS);
      case 1 -> field + " " + pick(random, VALUE) + " " + pick(random, STRINGS);
      case 2 -> field + " " + pick(random, VALUE) + " " + pick(random, NUMBERS);
      case 3, 4 -> field + " " + pick(random, GENERAL) + " " + pick(random, STRINGS);
      case 5 -> field + " " + pick(random, GENERAL) + " " + from + step(random);
      default -> field + " " + pick(random, GENERAL) + " " + pick(random, NUMBERS);
    };
  }

  private static String field(final Random random) {
    return "$r/" + step(random);
  }

  /** A step from the record; {@code $r//n} where the field is any depth below it. */
  private static String step(final Random random) {
    final String field = pick(random, FIELDS);
    return field.startsWith("/")
        ? "descendant::n"
        : field;
  }

  private static String pick(final Random random, final String... from) {
    return from[random.nextInt(from.length)];
  }
}
