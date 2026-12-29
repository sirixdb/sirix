/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonParser;
import io.brackit.query.Query;
import io.brackit.query.atomic.Atomic;
import io.brackit.query.atomic.Numeric;
import io.brackit.query.jdm.Type;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.spec.Verifies;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.SplittableRandom;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * A query stores exactly the value it computes or copies, and prints exactly the value stored
 * (TXN-921).
 */
final class ExactValueQueryTest {

  /** Values to copy: the queries below name them by {@code $s}. */
  private static final String SOURCE =
      "[7,0.10,\"s\",null,{\"n\":123456789012345678901234567890},true,3.5e50,-9223372036854775808,2.5E-40]";

  private static final String TARGET = "[0,{\"a\":0,\"s\":\"x\",\"b\":false,\"n\":null},\"t\",null,true]";

  @TempDir
  Path directory;

  private BasicJsonDBStore store;

  @BeforeEach
  void open() {
    store = BasicJsonDBStore.newBuilder().location(directory).build();
    run("jn:store('exact','source','" + SOURCE + "')");
    run("jn:store('exact','target','" + TARGET + "')");
  }

  @AfterEach
  void close() {
    store.close();
  }

  private String run(final String query) {
    try (final SirixQueryContext context = SirixQueryContext.createWithJsonStore(store);
        final SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store)) {
      final ByteArrayOutputStream out = new ByteArrayOutputStream();
      try (final PrintStream print = new PrintStream(out, false, StandardCharsets.UTF_8)) {
        new Query(chain, query).serialize(context, print);
      }
      return out.toString(StandardCharsets.UTF_8);
    }
  }

  private JsonElement stored() {
    return JsonParser.parseString(run("jn:doc('exact','target')"));
  }

  private int revision() {
    return Integer.parseInt(run("sdb:revision(jn:doc('exact','target'))"));
  }

  private static void assertExactly(final JsonElement expected, final JsonElement actual) {
    if (expected.isJsonPrimitive() && expected.getAsJsonPrimitive().isNumber()) {
      assertTrue(actual.isJsonPrimitive() && actual.getAsJsonPrimitive().isNumber(), actual.toString());
      assertEquals(0, new BigDecimal(expected.getAsString()).compareTo(new BigDecimal(actual.getAsString())),
          () -> expected + " became " + actual);
    } else {
      assertEquals(expected, actual);
    }
  }

  /** A value of a query, and the JSON it is stored as. */
  private static final List<String> VALUES = List.of("5|5", "0.10|0.1", "1.50E0|1.5", "1e10|1e10", "1e23|1e23",
      "-3.5E-50|-3.5e-50", "2147483648|2147483648", "9223372036854775807|9223372036854775807",
      "-9223372036854775809|-9223372036854775809", "xs:unsignedLong(\"18446744073709551615\")|18446744073709551615",
      "xs:byte(3)|3", "xs:float(0.41459957)|0.41459957", "xs:decimal(\"1.500\")|1.5", "\"text\"|\"text\"",
      "true()|true", "null|null", "xs:date(\"2020-01-02\")|\"2020-01-02\"", "xs:dayTimeDuration(\"P1D\")|\"P1D\"",
      "xs:anyURI('u')|\"u\"", "$s[0]|7", "$s[1]|0.1", "$s[2]|\"s\"", "$s[3]|null",
      "$s[4]|{\"n\":123456789012345678901234567890}", "$s[4].n|123456789012345678901234567890", "$s[5]|true",
      "$s[6]|3.5e50", "$s[7]|-9223372036854775808", "$s[8]|2.5E-40", "{\"d\":1e10}|{\"d\":1e10}",
      "[1,xs:date(\"2020-01-02\"),1e10,$s[6]]|[1,\"2020-01-02\",1e10,3.5e50]");

  /** Each value, given to a place and to an item that was bound to a variable before. */
  static Stream<Arguments> updates() {
    return VALUES.stream()
                 .map(value -> value.split("\\|"))
                 .flatMap(value -> Stream.of(Arguments.of(value[0], value[1], "replace json value of %s with %s"),
                     Arguments.of(value[0], value[1], "let $item := %s return replace json value of $item with %s")));
  }

  @ParameterizedTest
  @MethodSource("updates")
  @Verifies("TXN-921")
  void everyUpdateStoresTheValueGiven(final String value, final String json, final String replace) {
    final String source = "let $s := jn:doc('exact','source') let $d := jn:doc('exact','target') return ";
    final List<String> places = List.of("$d[0]", "$d[1].a", "$d[1].s", "$d[1].b", "$d[1].n", "$d[2]", "$d[3]", "$d[4]");
    final int before = revision();
    run(source + "append json " + value + " into $d");
    run(source + "insert json {\"m\": " + value + "} into $d[1]");
    for (final String place : places) {
      run(source + replace.formatted(place, value));
    }
    final JsonElement wanted = JsonParser.parseString(json);
    final JsonArray array = stored().getAsJsonArray();
    assertEquals(6, array.size(), array.toString());
    for (int i = 0; i < 6; i++) {
      if (i == 1) {
        assertEquals(List.of("a", "s", "b", "n", "m"), List.copyOf(array.get(1).getAsJsonObject().keySet()));
        array.get(1).getAsJsonObject().asMap().values().forEach(member -> check(wanted, member));
      } else {
        check(wanted, array.get(i));
      }
    }
    // One query is one revision, none for null in the place of null.
    assertTrue(revision() - before <= places.size() + 2);

    run(source + "jn:import('exact','target',{\"m\": " + value + "})");
    check(wanted, stored().getAsJsonObject().get("m"));
  }

  private static void check(final JsonElement wanted, final JsonElement actual) {
    if (wanted.isJsonPrimitive()) {
      assertExactly(wanted, actual);
    } else {
      // Gson compares the numbers of a tree as doubles, so the texts that are no double are looked at
      // too.
      assertEquals(wanted, actual);
      assertEquals(wanted.toString().contains("123456789012345678901234567890"),
          actual.toString().contains("123456789012345678901234567890"));
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"xs:double(\"NaN\")", "xs:double(\"INF\")", "xs:float(\"-INF\")", "[xs:double(\"NaN\")]"})
  @Verifies("TXN-921")
  void aNumberWithoutJsonTextIsRefusedByEveryUpdate(final String value) {
    final int before = revision();
    for (final String update : List.of("append json " + value + " into $d",
        "insert json {\"m\": " + value + "} into $d[1]", "replace json value of $d[0] with " + value,
        "replace json value of $d[1].a with " + value, "replace json value of $d[1].s with " + value,
        "replace json value of $d[2] with " + value, "jn:import('exact','target',{\"m\": " + value + "})")) {
      Throwable failure = assertThrows(RuntimeException.class,
          () -> run("let $d := jn:doc('exact','target') return " + update), update);
      while (failure.getCause() != null) {
        failure = failure.getCause();
      }
      assertTrue(String.valueOf(failure.getMessage()).startsWith("JSON has no text for the number"),
          failure.toString());
    }
    assertEquals(JsonParser.parseString(TARGET), stored());
    assertEquals(before, revision());
  }

  /** Doubles and floats of every size, stored and printed by a query as an array and one by one. */
  @Test
  @Verifies("TXN-921")
  void everyDoubleAndFloatIsPrintedExactly() {
    final SplittableRandom random = new SplittableRandom(921);
    final double[] numbers = new double[3_000];
    final StringBuilder json = new StringBuilder("[");
    for (int i = 0; i < numbers.length; i++) {
      double number;
      do {
        number = switch (i % 5) {
          case 0 -> Double.longBitsToDouble(random.nextLong());
          case 1 -> Float.intBitsToFloat(random.nextInt());
          case 2 -> random.nextInt(1, 100) * Math.pow(10, random.nextInt(-30, 30));
          case 3 -> random.nextDouble(-2e7, 2e7);
          default -> random.nextDouble() * Math.pow(10, -random.nextInt(9));
        };
      } while (!Double.isFinite(number) || number == 0);
      numbers[i] = number;
      json.append(i == 0
          ? ""
          : ",").append(number);
    }
    run("jn:store('exact','numbers','" + json + "]')");
    final JsonArray whole = JsonParser.parseString(run("jn:doc('exact','numbers')")).getAsJsonArray();
    final String[] single = run("for $n in jn:doc('exact','numbers')[] return $n").split(" ");
    assertEquals(numbers.length, whole.size());
    assertEquals(numbers.length, single.length);
    for (int i = 0; i < numbers.length; i++) {
      assertEquals(numbers[i], Double.parseDouble(whole.get(i).getAsString()));
      assertEquals(numbers[i], Double.parseDouble(single[i]));
    }
  }

  /** The texts XPath prescribes, which a query printed before as well. */
  @ParameterizedTest
  @CsvSource({"1.5e0,1.5", "100.0e0,100", "1e5,100000", "1234567.0e0,1.234567E6", "1e6,1.0E6", "2e6,2.0E6",
      "-1200000e0,-1.2E6", "9999999e0,9.999999E6", "1.25e7,1.25E7", "1e-6,0.000001", "5e-7,5.0E-7", "-0.5e0,-0.5",
      "999999.5e0,999999.5", "0.001e0,0.001"})
  @Verifies("TXN-921")
  void aStoredDoubleKeepsTheFormOfXPath(final String number, final String printed) {
    run("jn:store('exact','one','[" + number + "]')");
    assertEquals(printed, run("jn:doc('exact','one')[0]"));
    assertEquals(printed, run("fn:string(jn:doc('exact','one')[0])"));
    assertEquals(printed + "!", run("concat(jn:doc('exact','one')[0], '!')"));
  }

  /** A cast is another way to the text than fn:string. */
  @ParameterizedTest
  @CsvSource({"1.5e0,1.5", "1e6,1.0E6", "1.25e7,1.25E7", "5e-7,5.0E-7"})
  @Verifies("TXN-921")
  void aCastOfAStoredDoubleGivesItsText(final String number, final String printed) {
    run("jn:store('exact','one','[" + number + "]')");
    run("append json xs:float('" + number + "') into jn:doc('exact','one')");
    for (final String type : List.of("xs:string", "xs:normalizedString", "xs:untypedAtomic")) {
      assertEquals(printed, run("jn:doc('exact','one')[0] cast as " + type), type);
      assertEquals(printed, run("let $n := jn:doc('exact','one')[0] return " + type + "($n)"), type);
      assertEquals(printed, run("jn:doc('exact','one')[1] cast as " + type), type + " of a float");
    }
    try (final SirixQueryContext context = SirixQueryContext.createWithJsonStore(store);
        final SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store)) {
      for (int position = 0; position < 2; position++) {
        final Atomic item = (Atomic) new Query(chain, "jn:doc('exact','one')[" + position + "]").evaluate(context);
        for (final Type type : List.of(Type.STR, Type.UNA, Type.DBL)) {
          final Atomic cast = item.asType(type);
          assertEquals(type, cast.type());
          if (type == Type.DBL) {
            assertEquals(((Numeric) item).doubleValue(), ((Numeric) cast).doubleValue());
          } else {
            assertEquals(printed, cast.stringValue());
          }
        }
      }
    }
    assertEquals("true", run("(jn:doc('exact','one')[0] cast as xs:double) eq xs:double('" + number + "')"));
  }

  @Test
  @Verifies("TXN-921")
  void aSequenceIsAnArrayInAnImportAndNoValueOfAMember() {
    run("jn:import('exact','target',{\"m\": (1,\"a\",1e10)})");
    check(JsonParser.parseString("{\"m\":[1,\"a\",1e10]}"), stored());
    final int before = revision();
    final RuntimeException refusal = assertThrows(RuntimeException.class,
        () -> run("let $d := jn:doc('exact','target') return replace json value of $d.m with fn:data(())"));
    assertTrue(refusal.getMessage().contains("empty sequence"), refusal.getMessage());
    assertEquals(before, revision());
    check(JsonParser.parseString("{\"m\":[1,\"a\",1e10]}"), stored());
  }
}
