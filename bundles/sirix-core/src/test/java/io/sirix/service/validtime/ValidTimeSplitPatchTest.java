package io.sirix.service.validtime;

import static io.sirix.service.validtime.ValidTimeSplitError.VTP0006;
import static io.sirix.service.validtime.ValidTimeSplitError.VTP0007;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;

/** The patch for JSON records: every operation, every refusal, and what is compared and written. */
@Verifies("VTP-203")
final class ValidTimeSplitPatchTest {
  /** The first record of the array that every test stores. */
  private static final long RECORD = 2;

  @TempDir
  Path directory;

  private JsonRecords store(final String... records) {
    return new JsonRecords(directory.resolve("database"), "[" + String.join(",", records) + "]");
  }

  /** The record {@code before} after {@code patch}; both, like the patch, with ' for ". */
  private String patched(final String before, final String patch) {
    try (JsonRecords records = store(json(before))) {
      ValidTimeSplitPatch.forJson(json(patch)).applyTo(records.wtx, RECORD);
      return StoredJson.read(records.wtx, RECORD).toString();
    }
  }

  private static String json(final String text) {
    return text.replace('\'', '"');
  }

  private static ValidTimeSplitException refusal(final ValidTimeSplitError code, final Runnable call) {
    final ValidTimeSplitException refusal = assertThrows(ValidTimeSplitException.class, call::run);
    assertEquals(code, refusal.getCode());
    return refusal;
  }

  // Operations

  @ParameterizedTest
  @CsvSource(delimiter = '|', quoteCharacter = '`',
      textBlock = """
          # replace sets an existing value and keeps its place
          {'a':1,'b':2,'c':3}   | [{'op':'replace','path':'/b','value':'x'}]       | {'a':1,'b':'x','c':3}
          {'a':1,'b':2}         | [{'op':'replace','path':'/a','value':null}]      | {'a':null,'b':2}
          {'o':{'p':{'q':1}}}   | [{'op':'replace','path':'/o/p/q','value':true}]  | {'o':{'p':{'q':true}}}
          # add creates the last step as the last member, or replaces it in place
          {'a':1}               | [{'op':'add','path':'/b','value':2}]             | {'a':1,'b':2}
          {}                    | [{'op':'add','path':'/b','value':2}]             | {'b':2}
          {'a':1,'b':2}         | [{'op':'add','path':'/a','value':3}]             | {'a':3,'b':2}
          {'o':{},'a':1}        | [{'op':'add','path':'/o/n','value':{'x':[]}}]    | {'o':{'n':{'x':[]}},'a':1}
          # remove takes a member with everything in it
          {'a':1,'o':{'x':[1]}} | [{'op':'remove','path':'/o'}]                    | {'a':1}
          {'o':{'x':1,'y':2}}   | [{'op':'remove','path':'/o/x'}]                  | {'o':{'y':2}}
          # test changes nothing
          {'a':1}               | [{'op':'test','path':'/a','value':1}]            | {'a':1}
          # the operations run in order, each on the result of the ones before it
          {'a':1}               | [{'op':'add','path':'/o','value':{}},{'op':'add','path':'/o/x','value':1},{'op':'test','path':'/o','value':{'x':1}},{'op':'remove','path':'/a'}] | {'o':{'x':1}}
          {'a':1}               | [{'op':'remove','path':'/a'},{'op':'add','path':'/a','value':2},{'op':'replace','path':'/a','value':3}] | {'a':3}
          # members of a patch operation in any order
          {'a':1}               | [{'value':2,'path':'/a','op':'replace'}]         | {'a':2}
          """)
  void eachOperationHasItsEffect(final String before, final String patch, final String after) {
    assertEquals(json(after), patched(before, patch));
  }

  @ParameterizedTest
  @CsvSource(delimiter = '|', quoteCharacter = '`', textBlock = """
      {'':1}      | /     | the empty name
      {'a/b':1}   | /a~1b | a slash
      {'a~b':1}   | /a~0b | a tilde
      {'a~1b':1}  | /a~01b | a tilde before 1
      {'a:b':1}   | /a:b  | a colon
      {'0':1}     | /0    | a digit is a name
      {'Aa':0,'BB':1} | /BB | a name with the hash of another one
      {'o':{'':1}} | /o/  | the empty name as the last step
      """)
  void aPathNamesMembersByTheirExactName(final String record, final String path, final String what) {
    final String patch =
        "[{'op':'test','path':'" + path + "','value':1},{'op':'replace','path':'" + path + "','value':2}]";
    assertEquals(json(record.replace(":1", ":2")), patched(record, patch), what);
  }

  /** Every kind of value, over every kind and as a new member, with its number text and order. */
  @ParameterizedTest
  @ValueSource(strings = {"'x'", "''", "'\\u0000\\n\\u00e9\\ud83d\\ude00'", "7", "-7", "2147483648",
      "12345678901234567890", "0.10", "-0.5", "true", "false", "null", "{}", "[]",
      "{'z':1,'a':{'n':null,'l':[{}]},'':'e'}", "[1,'s',true,null,[],[2,[3]],{'k':{'v':0.50}},{}]"})
  void aValueIsWrittenAsItStandsInThePatch(final String value) {
    final String record = "{'s':'t','n':1,'b':true,'u':null,'o':{'x':1},'l':[1,2]}";
    final StringBuilder patch = new StringBuilder("[");
    for (final String name : new String[] {"s", "n", "b", "u", "o", "l", "new"}) {
      patch.append("{'op':'add','path':'/").append(name).append("','value':").append(value).append("},");
    }
    patch.setCharAt(patch.length() - 1, ']');
    final String expected = "{'s':#,'n':#,'b':#,'u':#,'o':#,'l':#,'new':#}".replace("#", value);
    assertEquals(StoredJson.parse(json(expected)).toString(), patched(record, patch.toString()));
  }

  @Test
  void aCompiledPatchServesManyRecords() {
    try (JsonRecords records = store("{\"a\":1}", "{\"a\":{\"b\":[1]}}")) {
      final ValidTimeSplitPatch patch =
          ValidTimeSplitPatch.forJson("[{\"op\":\"replace\",\"path\":\"/a\",\"value\":{\"c\":[2,3]}}]");
      patch.applyTo(records.wtx, 2);
      patch.applyTo(records.wtx, 4);
      assertEquals("[{\"a\":{\"c\":[2,3]}},{\"a\":{\"c\":[2,3]}}]", StoredJson.read(records.wtx, 1).toString());
    }
  }

  // Identity, and what counts as a change

  @ParameterizedTest
  @CsvSource(delimiter = '|', quoteCharacter = '`', textBlock = """
      'x'  | 'y'
      1    | 2.5
      true | false
      """)
  void aValueOfTheSameTypeKeepsItsNode(final String before, final String after) {
    assertEquals(keyOfReplaced(before, before), keyOfReplaced(before, after));
  }

  @Test
  void aValueOfAnotherTypeGetsANewNode() {
    assertNotEquals(keyOfReplaced("null", "null"), keyOfReplaced("null", "'x'"));
  }

  private long keyOfReplaced(final String before, final String after) {
    try (JsonRecords records = new JsonRecords(directory.resolve(before.hashCode() + "-" + after.hashCode()),
        json("[{'a':0,'b':" + before + ",'c':0}]"))) {
      ValidTimeSplitPatch.forJson(json("[{'op':'replace','path':'/b','value':" + after + "}]"))
                         .applyTo(records.wtx, RECORD);
      return StoredJson.key(records.wtx, RECORD, "/b");
    }
  }

  @ParameterizedTest
  @CsvSource(delimiter = '|', quoteCharacter = '`', textBlock = """
      'x'                     | 'x'                     | false
      1.50                    | 1.50                    | false
      1.50                    | 1.5                     | true
      1                       | 1.0                     | true
      1e3                     | 1000.0                  | false
      null                    | null                    | false
      true                    | true                    | false
      {'a':[1,{'b':null}]}    | {'a':[1,{'b':null}]}    | false
      {'a':1,'b':2}           | {'b':2,'a':1}           | true
      {'a':1,'b':2}           | {'a':1}                 | true
      {'a':1}                 | {'a':1,'b':2}           | true
      {'a':1}                 | {'b':1}                 | true
      [1,2]                   | [1]                     | true
      [1]                     | [1,2]                   | true
      [1,2]                   | [2,1]                   | true
      [[1]]                   | [[1.0]]                 | true
      {}                      | []                      | true
      """)
  void onlyAnotherJsonTextIsAChange(final String stored, final String value, final boolean changes) {
    try (JsonRecords records = store(json("{'v':" + stored + "}"))) {
      final long before = records.wtx.getMutationSequence();
      ValidTimeSplitPatch.forJson(json("[{'op':'replace','path':'/v','value':" + value + "}]"))
                         .applyTo(records.wtx, RECORD);
      assertEquals(changes, records.wtx.getMutationSequence() != before);
      assertEquals(StoredJson.parse(json("{'v':" + value + "}")).toString(),
          StoredJson.read(records.wtx, RECORD).toString());
    }
  }

  // Equality

  @ParameterizedTest
  @CsvSource(delimiter = '|', quoteCharacter = '`', textBlock = """
      1                         | 1.0                       | true
      1e2                       | 100                       | true
      100                       | 1E+2                      | true
      0.0                       | -0                        | true
      1E400                     | 10E399                    | true
      1E400                     | 2E400                     | false
      12345678901234567890      | 12345678901234567891      | false
      0.1                       | 0.10000000000000001       | false
      1                         | '1'                       | false
      'a'                       | 'A'                       | false
      'true'                    | true                      | false
      true                      | false                     | false
      null                      | false                     | false
      'null'                    | null                      | false
      {'a':1,'b':{'c':[1,2]}}   | {'b':{'c':[1.0,2]},'a':1} | true
      {'a':1,'b':2}             | {'a':1}                   | false
      {'a':1}                   | {'a':1,'b':2}             | false
      {'a':1}                   | {'a':2}                   | false
      {'a':1}                   | {'b':1}                   | false
      {}                        | {}                        | true
      {}                        | []                        | false
      []                        | {}                        | false
      []                        | []                        | true
      [1,2]                     | [2,1]                     | false
      [1,2]                     | [1]                       | false
      [1]                       | [1,2]                     | false
      [{'a':1},{'b':2}]         | [{'a':1},{'b':2}]         | true
      [1]                       | 1                         | false
      """)
  void aTestComparesStructure(final String stored, final String value, final boolean equal) {
    final String patch = "[{'op':'test','path':'/v','value':" + value + "}]";
    final String record = "{'v':" + stored + "}";
    if (equal) {
      assertDoesNotThrow(() -> patched(record, patch));
    } else {
      refusal(VTP0007, () -> patched(record, patch));
    }
  }

  /** The Java writer accepts numbers that JSON cannot express. */
  @ParameterizedTest
  @ValueSource(doubles = {Double.NaN, Double.POSITIVE_INFINITY})
  void noJsonNumberEqualsAStoredNonNumber(final double stored) {
    try (JsonRecords records = store("{\"v\":1}")) {
      records.wtx.moveTo(3);
      records.wtx.setNumberValue(stored);
      final ValidTimeSplitPatch patch = ValidTimeSplitPatch.forJson("[{\"op\":\"test\",\"path\":\"/v\",\"value\":1}]");
      refusal(VTP0007, () -> patch.applyTo(records.wtx, RECORD));
    }
  }

  @Test
  void aStoredObjectWithARepeatedNameEqualsNoValue() {
    try (JsonRecords records = store("{\"o\":{\"a\":1,\"a\":1}}")) {
      for (final String value : new String[] {"{\"a\":1}", "{\"a\":1,\"b\":1}"}) {
        final ValidTimeSplitPatch patch =
            ValidTimeSplitPatch.forJson("[{\"op\":\"test\",\"path\":\"/o\",\"value\":" + value + "}]");
        refusal(VTP0007, () -> patch.applyTo(records.wtx, RECORD));
      }
    }
  }

  // An operation that does not apply

  @ParameterizedTest
  @CsvSource(delimiter = '|', quoteCharacter = '`',
      textBlock = """
          {'a':1}        | [{'op':'replace','path':'/zip','value':1}]  | operation 1 of the patch (replace /zip) does not apply to the record with node key 2: there is no member "zip"
          {'a':1}        | [{'op':'test','path':'/zip','value':null}]  | there is no member "zip"
          {'a':1}        | [{'op':'remove','path':'/zip'}]             | there is no member "zip"
          {'a':1}        | [{'op':'add','path':'/o/x','value':1}]      | there is no member "o"
          {'a':1}        | [{'op':'add','path':'/a/x','value':1}]      | the parent of "x" is not an object
          {'a':null}     | [{'op':'add','path':'/a/x','value':1}]      | the parent of "x" is not an object
          {'l':[{'x':1}]} | [{'op':'replace','path':'/l/0','value':1}] | the parent of "0" is not an object
          {'l':[{'x':1}]} | [{'op':'replace','path':'/l/0/x','value':1}] | the parent of "0" is not an object
          {'a':1}        | [{'op':'test','path':'/a','value':2}]       | operation 1 of the patch (test /a) does not apply to the record with node key 2: the value is another one
          {'a':1}        | [{'op':'remove','path':'/a'},{'op':'remove','path':'/a'}] | operation 2 of the patch (remove /a)
          {'a':1,'a':2}  | [{'op':'replace','path':'/a','value':1}]    | the member "a" occurs more than once
          {'a':1,'a':2}  | [{'op':'add','path':'/a','value':1}]        | the member "a" occurs more than once
          {'o':{},'o':{}} | [{'op':'add','path':'/o/x','value':1}]     | the member "o" occurs more than once
          """)
  void anOperationThatDoesNotApplyIsRefused(final String record, final String patch, final String message) {
    final ValidTimeSplitException refusal = refusal(VTP0007, () -> patched(record, patch));
    assertTrue(String.valueOf(refusal.getMessage()).contains(message), refusal.getMessage());
  }

  @Test
  void aRefusedOperationWritesNothingItself() {
    try (JsonRecords records = store("{\"a\":1,\"o\":{\"b\":2}}")) {
      final long before = records.wtx.getMutationSequence();
      for (final String patch : new String[] {"[{'op':'test','path':'/o/b','value':3}]",
          "[{'op':'remove','path':'/o/c'}]", "[{'op':'add','path':'/a/c','value':{}}]"}) {
        refusal(VTP0007, () -> ValidTimeSplitPatch.forJson(json(patch)).applyTo(records.wtx, RECORD));
      }
      assertEquals(before, records.wtx.getMutationSequence());
    }
  }

  // A malformed patch

  @ParameterizedTest
  @CsvSource(delimiter = '|', quoteCharacter = '`',
      textBlock = """
          ``                                                     | the patch is not an array
          ` `                                                    | the patch is not an array
          {}                                                     | the patch is not an array
          {'op':'remove','path':'/a'}                            | the patch is not an array
          null                                                   | the patch is not an array
          []                                                     | the patch has no operation
          [                                                      | the patch is not JSON
          [{'op':'remove','path':'/a'}                           | the patch is not JSON
          [{'op':'remove','path':'/a'}] []                       | the patch goes on after the array
          [{'op':'remove','path':'/a'}] x                        | the patch is not JSON
          [{'op':'remove','path':'/a'},]                         | the patch is not JSON
          [1]                                                    | operation 1 of the patch is not an object
          [null]                                                 | operation 1 of the patch is not an object
          [[]]                                                   | operation 1 of the patch is not an object
          [{}]                                                   | operation 1 of the patch has no "op"
          [{'path':'/a'}]                                        | operation 1 of the patch has no "op"
          [{'op':'remove'}]                                      | operation 1 of the patch has no "path"
          [{'op':1,'path':'/a'}]                                 | operation 1 of the patch has a "op" that is not a string
          [{'op':null,'path':'/a'}]                              | operation 1 of the patch has a "op" that is not a string
          [{'op':'remove','path':['a']}]                         | operation 1 of the patch has a "path" that is not a string
          [{'op':'move','path':'/a','value':1}]                  | operation 1 of the patch has the unknown "op" "move"
          [{'op':'Remove','path':'/a'}]                          | operation 1 of the patch has the unknown "op" "Remove"
          [{'op':'remove','path':'/a','from':'/b'}]              | operation 1 of the patch has the unknown member "from"
          [{'op':'remove','path':'/a','value':null}]             | operation 1 of the patch removes a member and takes no "value"
          [{'op':'replace','path':'/a'}]                         | operation 1 of the patch has no "value"
          [{'op':'test','path':'/a'}]                            | operation 1 of the patch has no "value"
          [{'op':'add','path':'/a'}]                             | operation 1 of the patch has no "value"
          [{'op':'remove','op':'remove','path':'/a'}]            | the patch is not JSON: Duplicate field 'op'
          [{'op':'add','path':'/a','value':{'x':1,'x':1}}]       | the patch is not JSON: Duplicate field 'x'
          [{'op':'remove','path':''}]                            | operation 1 of the patch has an empty path
          [{'op':'remove','path':'a'}]                           | operation 1 of the patch has a path that does not start with "/"
          [{'op':'remove','path':'/a~'}]                         | operation 1 of the patch has a path with "~"
          [{'op':'remove','path':'/~0/~2'}]                      | operation 1 of the patch has a path with "~"
          [{'op':'remove','path':'/a'},{'op':'remove','path':''}] | operation 2 of the patch has an empty path
          """)
  void aMalformedPatchIsRefused(final String patch, final String message) {
    final ValidTimeSplitException refusal =
        refusal(VTP0006, () -> ValidTimeSplitPatch.forJson(patch.replace('\'', '"')));
    assertTrue(String.valueOf(refusal.getMessage()).startsWith("VTP0006: " + message), refusal.getMessage());
  }

  @ParameterizedTest
  @ValueSource(strings = {"1e99999999999", "-1E-99999999999"})
  void aNumberBeyondEveryExponentIsMalformed(final String number) {
    refusal(VTP0006,
        () -> ValidTimeSplitPatch.forJson("[{\"op\":\"add\",\"path\":\"/a\",\"value\":[" + number + "]}]"));
  }

  @Test
  @SuppressWarnings("NullAway") // null on purpose
  void aMissingPatchIsAnArgumentError() {
    assertThrows(NullPointerException.class, () -> ValidTimeSplitPatch.forJson(null));
  }

  @ParameterizedTest
  @ValueSource(strings = {"{'op':'test','path':'/validTo','value':null}",
      "{'op':'replace','path':'/validFrom','value':'x'}", "{'op':'add','path':'/validTo','value':'x'}",
      "{'op':'remove','path':'/validFrom'}", "{'op':'add','path':'/validTo/x','value':1}"})
  void aPatchThatNamesABoundIsRefused(final String operation) {
    final ValidTimeSplitPatch patch =
        ValidTimeSplitPatch.forJson(json("[{'op':'remove','path':'/a'}," + operation + "]"));
    final String message =
        String.valueOf(refusal(VTP0006, () -> patch.refuseBounds("validFrom", "validTo")).getMessage());
    assertTrue(message.contains("operation 2 of the patch names a bound: /valid"), message);
  }

  @Test
  void aNameThatOnlyResemblesABoundIsNone() {
    final ValidTimeSplitPatch patch = ValidTimeSplitPatch.forJson(json(
        "[{'op':'remove','path':'/validT'},{'op':'remove','path':'/o/validTo'},{'op':'remove','path':'/validto'}]"));
    assertDoesNotThrow(() -> patch.refuseBounds("validFrom", "validTo"));
  }

  /** A step can carry any escaped name, so a bound cannot be reached by writing it differently. */
  @Test
  void anEscapedBoundIsStillABound() {
    final ValidTimeSplitPatch patch = ValidTimeSplitPatch.forJson("[{\"op\":\"remove\",\"path\":\"/from~1valid\"}]");
    refusal(VTP0006, () -> patch.refuseBounds("from/valid", "to"));
  }
}
