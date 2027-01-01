/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.query.function.jn.index;

import io.brackit.query.Query;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.json.BasicJsonDBStore;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * An index over dates, times, parts of dates or durations answers what the values answer (QRY-942).
 * Every probe is asked of the index, for one path and for the whole index, and of the values.
 */
final class CASMomentDifferentialTest {

  private static final int PROBES = 12;

  private static final int VALUES = 60;

  @TempDir
  Path directory;

  @ParameterizedTest(name = "{0}, ordered {1}")
  @DisplayName("equality and ranges of an index agree with the values")
  @CsvSource({"dateTime,true", "date,true", "time,true", "yearMonthDuration,true", "dayTimeDuration,true",
      "duration,false", "gYear,false", "gYearMonth,false", "gMonth,false", "gMonthDay,false", "gDay,false"})
  void theIndexAnswersWhatTheValuesAnswer(final String type, final boolean ordered) throws Exception {
    final Random random = new Random(20270101);
    final StringBuilder document = new StringBuilder("[");
    for (int i = 0; i < VALUES; i++) {
      document.append(i == 0
          ? ""
          : ",")
              .append("{\"a\":\"")
              .append(text(type, random))
              .append("\",\"b\":\"")
              .append(text(type, random))
              .append("\"}");
    }
    document.append(']');
    try (final BasicJsonDBStore store = BasicJsonDBStore.newBuilder().location(directory).build();
        final SirixQueryContext context = SirixQueryContext.createWithJsonStore(store);
        final SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store)) {
      run(chain, context, "jn:store('c','r','" + document + "')");
      run(chain, context, "let $d := jn:doc('c','r') let $i := jn:create-cas-index($d,'xs:" + type
          + "',('/[]/a','/[]/b')) return sdb:commit($d)");
      for (int probe = 0; probe < PROBES; probe++) {
        final String literal = "xs:" + type + "('" + text(type, random) + "')";
        for (final String[] operator : operators(ordered)) {
          for (final String field : new String[] {"a", "b", ""}) {
            final String condition = "xs:" + type + "($v) " + operator[1] + " " + literal;
            final String values = field.isEmpty()
                ? "($d[].a, $d[].b)"
                : "$d[]." + field;
            final String paths = field.isEmpty()
                ? ""
                : ",'/[]/" + field + "'";
            final String expected = run(chain, context,
                "let $d := jn:doc('c','r') return count(for $v in " + values + " where " + condition + " return $v)");
            final String actual = run(chain, context,
                "let $d := jn:doc('c','r') return count(jn:scan-cas-index($d,0," + literal + ",'" + operator[0] + "'"
                    + (paths.isEmpty()
                        ? ",()"
                        : paths)
                    + "))");
            assertEquals(expected, actual, field + ": " + condition);
          }
        }
      }
    }
  }

  private static List<String[]> operators(final boolean ordered) {
    final List<String[]> operators = new ArrayList<>();
    operators.add(new String[] {"==", "eq"});
    if (ordered) {
      operators.add(new String[] {"<", "lt"});
      operators.add(new String[] {"<=", "le"});
      operators.add(new String[] {">", "gt"});
      operators.add(new String[] {">=", "ge"});
    }
    return operators;
  }

  private static String run(final SirixCompileChain chain, final SirixQueryContext context, final String query)
      throws Exception {
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    try (final PrintStream printer = new PrintStream(out, false, StandardCharsets.UTF_8)) {
      new Query(chain, query).serialize(context, printer);
    }
    return out.toString(StandardCharsets.UTF_8);
  }

  /** A text of the type, from so few values that equal ones in different spellings are common. */
  private static String text(final String type, final Random random) {
    final String year = random.nextInt(10) == 0
        ? "32767"
        : String.valueOf(2019 + random.nextInt(2));
    final String month = random.nextBoolean()
        ? "12"
        : "01";
    final String day = random.nextBoolean()
        ? "31"
        : "01";
    final String time = switch (random.nextInt(4)) {
      case 0 -> "24:00:00";
      case 1 -> "00:00:00";
      case 2 -> "10:00:00.5";
      default -> "23:00:00";
    };
    final String zone = switch (random.nextInt(6)) {
      case 0 -> "";
      case 1 -> "Z";
      case 2 -> "+14:00";
      case 3 -> "-10:00";
      case 4 -> "-14:00";
      default -> "+01:00";
    };
    final String sign = random.nextBoolean()
        ? "-"
        : "";
    final int count = random.nextInt(3);
    return switch (type) {
      // The last midnight of the year 32767 is the first of a year that the type does not have.
      case "dateTime" -> year + "-" + month + "-" + (year.equals("32767") && time.startsWith("24")
          ? "01"
          : day) + "T" + time + zone;
      case "date" -> year + "-" + month + "-" + day + zone;
      case "time" -> time + zone;
      case "gYear" -> year + zone;
      case "gYearMonth" -> year + "-" + month + zone;
      case "gMonth" -> "--" + month + zone;
      case "gMonthDay" -> "--" + month + "-" + day + zone;
      case "gDay" -> "---" + day + zone;
      case "yearMonthDuration" -> sign + "P" + count + "Y" + 6 * random.nextInt(3) + "M";
      case "dayTimeDuration" -> sign + "P" + count + "DT" + 12 * random.nextInt(3) + "H";
      case "duration" -> sign + "P" + count + "Y" + 6 * random.nextInt(3) + "MT" + 12 * random.nextInt(3) + "H";
      default -> throw new IllegalArgumentException(type);
    };
  }
}
