package io.sirix.service.validtime;

import static io.sirix.service.validtime.JsonSplitExample.expand;
import static io.sirix.service.validtime.JsonSplitExample.portion;
import static io.sirix.service.validtime.JsonSplitExample.setCity;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.service.validtime.ValidTimeSplitResult.AffectedRecord;
import io.sirix.service.validtime.ValidTimeSplitResult.Operation;
import io.sirix.service.validtime.ValidTimeSplitResult.Role;
import io.sirix.spec.Verifies;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/** The JSON examples of the chapter with their exact keys and responses, and every refusal. */
final class JsonValidTimeSplitTest {
  private static final String R1 = "{'id':'r1','validFrom':'Jan','validTo':'Jul','city':'Berlin'}";

  @TempDir
  Path directory;

  static List<JsonSplitExample> examples() {
    return JsonSplitExample.all();
  }

  private JsonRecords store(final String records) {
    return new JsonRecords(directory.resolve("database"), expand("[" + records + "]"));
  }

  private static ValidTimeSplitResult update(final JsonRecords records, final @Nullable String from,
      final @Nullable String to, final String city, final long... nodeKeys) {
    return ValidTimeSplit.update(records.wtx, nodeKeys, 0, nodeKeys.length, portion(from, to), setCity(city));
  }

  private static ValidTimeSplitResult delete(final JsonRecords records, final @Nullable String from,
      final @Nullable String to, final long... nodeKeys) {
    return ValidTimeSplit.delete(records.wtx, nodeKeys, 0, nodeKeys.length, portion(from, to));
  }

  private static void assertRecords(final String expected, final JsonNodeReadOnlyTrx rtx) {
    assertEquals(expand("[" + expected + "]"), StoredJson.read(rtx, 1).toString());
  }

  // The examples

  @ParameterizedTest(name = "{0}")
  @MethodSource("examples")
  @Verifies("VTP-301")
  @Verifies("VTP-302")
  @Verifies("VTP-305")
  void anExampleHasItsResultItsKeysAndItsResponse(final JsonSplitExample example) {
    try (JsonRecords records = store(example.before())) {
      final ValidTimeSplitResult result = example.run(records.wtx);

      final boolean isUpdate = example.city() != null;
      final int affected = example.records().isEmpty()
          ? 0
          : example.records().split("'portion'").length - 1;
      final int created = example.records().split("'role':'leading'|'role':'trailing'", -1).length - 1;
      assertEquals(expand("{'operation':'" + (isUpdate
          ? "update"
          : "delete") + "','baseRevision':1,'revision':"
          + (affected == 0
              ? 1
              : 2)
          + ",'committed':false,'selected':" + example.selected().length + ",'affected':" + affected + ",'created':"
          + created + ",'deleted':" + (isUpdate
              ? 0
              : affected)
          + ",'records':[" + example.records() + "]}"), result.toJson());

      records.wtx.commit();
      try (JsonNodeReadOnlyTrx before = records.session.beginNodeReadOnlyTrx(1);
          JsonNodeReadOnlyTrx after = records.session.beginNodeReadOnlyTrx()) {
        assertRecords(example.before(), before);
        assertRecords(example.after(), after);
        assertEquals(example.keys(), StoredJson.childKeys(after, 1));
        assertEquals(isUpdate || affected == 0, after.moveTo(2));
      }
    }
  }

  /** The node key of every member of every piece, in the examples that give them. */
  @ParameterizedTest
  @CsvSource(delimiter = '|', quoteCharacter = '`',
      textBlock = """
          {'id':'r1','validFrom':'Jan','validTo':'Jul','city':'Berlin'} | {/0=7, /0/city=11, /0/id=8, /0/validFrom=9, /0/validTo=10, /1=2, /1/city=6, /1/id=3, /1/validFrom=4, /1/validTo=5, /2=12, /2/city=16, /2/id=13, /2/validFrom=14, /2/validTo=15, =1}
          {'id':'r1','validFrom':'Jan','validTo':null,'city':'Berlin'}  | {/0=7, /0/city=11, /0/id=8, /0/validFrom=9, /0/validTo=12, /1=2, /1/city=6, /1/id=3, /1/validFrom=4, /1/validTo=18, /2=13, /2/city=17, /2/id=14, /2/validFrom=15, /2/validTo=16, =1}
          {'id':'r1','validFrom':'Jan','city':'Berlin'}                 | {/0=6, /0/city=9, /0/id=7, /0/validFrom=8, /0/validTo=10, /1=2, /1/city=5, /1/id=3, /1/validFrom=4, /1/validTo=15, /2=11, /2/city=14, /2/id=12, /2/validFrom=13, =1}
          """)
  @Verifies("VTP-301")
  void theChangedPieceKeepsTheNodeOfEveryMember(final String record, final String keys) {
    try (JsonRecords records = store(record)) {
      update(records, "Mar", "Jun", "Munich", 2);
      final Map<String, Long> actual = new TreeMap<>();
      StoredJson.read(records.wtx, 1, "", actual);
      assertEquals(new TreeMap<>(parse(keys)).toString(), actual.toString());
    }
  }

  private static Map<String, Long> parse(final String map) {
    final Map<String, Long> keys = new TreeMap<>();
    for (final String entry : map.substring(1, map.length() - 1).split(", ")) {
      final int equals = entry.indexOf('=');
      keys.put(entry.substring(0, equals), Long.valueOf(entry.substring(equals + 1)));
    }
    return keys;
  }

  /** Example 10. */
  @Test
  @Verifies("VTP-301")
  @Verifies("VTP-104")
  void allPiecesCanBeSplitAgain() {
    try (JsonRecords records = store(R1)) {
      update(records, "Mar", "Jun", "Munich", 2);
      records.wtx.commit();

      final ValidTimeSplitResult result = update(records, "Apr", "May", "Hamburg", 7, 2, 12);
      records.wtx.commit();

      assertEquals(List.of(7L, 17L, 2L, 22L, 12L), StoredJson.childKeys(records.wtx, 1));
      assertRecords("{'id':'r1','validFrom':'Jan','validTo':'Mar','city':'Berlin'},"
          + "{'id':'r1','validFrom':'Mar','validTo':'Apr','city':'Munich'},"
          + "{'id':'r1','validFrom':'Apr','validTo':'May','city':'Hamburg'},"
          + "{'id':'r1','validFrom':'May','validTo':'Jun','city':'Munich'},"
          + "{'id':'r1','validFrom':'Jun','validTo':'Jul','city':'Berlin'}", records.wtx);
      assertEquals(2, result.getBaseRevision());
      assertEquals(3, result.getRevision());
      assertEquals(3, result.getSelected());
      assertEquals(1, result.getRecords().size());
      assertEquals(2, result.getCreated());
    }
  }

  /**
   * The largest record so far is created by the call; it starts inside the portion of the next one.
   */
  @Test
  @Verifies("VTP-104")
  void aPieceOfTheCallIsNotSplitAgain() {
    try (JsonRecords records = store(R1 + "," + R1)) {
      final ValidTimeSplitResult result = delete(records, "Mar", "Jun", 2, 7);
      assertEquals(4, result.getCreated());
      assertEquals(List.of(2L, 7L), result.getRecords().stream().map(AffectedRecord::getNodeKey).toList());
      assertEquals(4, StoredJson.childKeys(records.wtx, 1).size());
    }
  }

  @Test
  @Verifies("VTP-104")
  void aRecordNamedTwiceIsSplitOnceAndOnlyTheNamedPartOfTheArrayCounts() {
    try (JsonRecords records = store(R1 + "," + R1)) {
      final ValidTimeSplitResult result = ValidTimeSplit.update(records.wtx, new long[] {99, 2, 2, 2, 7}, 1, 3,
          portion("Mar", "Jun"), setCity("Munich"));
      assertEquals(1, result.getSelected());
      assertEquals(1, result.getRecords().size());
      assertEquals(4, StoredJson.childKeys(records.wtx, 1).size());
    }
  }

  @Test
  @Verifies("VTP-305")
  void theResultHasTheSameContentForJava() {
    try (JsonRecords records = store("{'validTo':'Jul','city':'Berlin'}")) {
      final ValidTimeSplitResult result = update(records, "Mar", null, "Munich", 2);

      assertEquals(Operation.UPDATE, result.getOperation());
      assertFalse(result.isCommitted());
      assertEquals(0, result.getDeleted());
      final AffectedRecord record = result.getRecords().getFirst();
      assertEquals(2, record.getNodeKey());
      assertNull(record.getValidity().getStart());
      assertEquals(Instant.parse("2026-07-01T00:00:00Z"), record.getValidity().getEnd());
      assertEquals(Instant.parse("2026-03-01T00:00:00Z"), record.getPortion().getStart());
      assertEquals(Instant.parse("2026-07-01T00:00:00Z"), record.getPortion().getEnd());
      assertEquals(List.of(Role.LEADING, Role.CHANGED),
          record.getPieces().stream().map(ValidTimeSplitResult.Piece::getRole).toList());
      assertEquals(5, record.getPieces().getFirst().getNodeKey());
      assertNull(record.getPieces().getFirst().getValidity().getStart());
      assertEquals(result.toJson(), result.toString());

      final ValidTimeSplitResult committed = result.asCommitted();
      assertTrue(committed.isCommitted());
      assertEquals(result.toJson().replace("\"committed\":false", "\"committed\":true"), committed.toJson());
    }
  }

  @Test
  @Verifies("VTP-305")
  void nothingIsCommittedIfNothingWasAffected() {
    try (JsonRecords records = store(R1)) {
      final ValidTimeSplitResult result = delete(records, "Jul", null, 2);
      assertSame(result, result.asCommitted());
      assertFalse(result.asCommitted().isCommitted());
    }
  }

  @Test
  void anEmptySelectionAffectsNothing() {
    try (JsonRecords records = store(R1)) {
      final ValidTimeSplitResult result = delete(records, null, null);
      assertEquals("{\"operation\":\"delete\",\"baseRevision\":1,\"revision\":1,\"committed\":false,"
          + "\"selected\":0,\"affected\":0,\"created\":0,\"deleted\":0,\"records\":[]}", result.toJson());
    }
  }

  // Bounds

  /** A stored form is kept unless the edge moves; a new edge is canonical. */
  @ParameterizedTest
  @CsvSource(delimiter = '|', quoteCharacter = '`',
      textBlock = """
          {'validFrom':'2026-01-01T01:00:00+01:00','validTo':null}           | {'validFrom':'2026-01-01T01:00:00+01:00','validTo':'Mar'}, {'validFrom':'Mar','validTo':'Jun'}, {'validFrom':'Jun','validTo':null}
          {'validFrom':null,'validTo':'2026-07-01T00:00:00.000Z'}            | {'validFrom':null,'validTo':'Mar'}, {'validFrom':'Mar','validTo':'Jun'}, {'validFrom':'Jun','validTo':'2026-07-01T00:00:00.000Z'}
          {'validTo':'Jul'}                                                  | {'validTo':'Mar'}, {'validTo':'Jun','validFrom':'Mar'}, {'validTo':'Jul','validFrom':'Jun'}
          {'validTo':'Jul','validFrom':'Jan','x':null}                       | {'validTo':'Mar','validFrom':'Jan','x':null}, {'validTo':'Jun','validFrom':'Mar','x':null}, {'validTo':'Jul','validFrom':'Jun','x':null}
          """)
  @Verifies("VTP-103")
  void onlyAnEdgeThatMovesIsWritten(final String record, final String pieces) {
    try (JsonRecords records = store(record)) {
      ValidTimeSplit.update(records.wtx, new long[] {2}, 0, 1, portion("Mar", "Jun"), ValidTimeSplitPatch.forJson(
          "[{\"op\":\"add\",\"path\":\"/n\",\"value\":1},{\"op\":\"remove\",\"path\":\"/n\"}]"));
      assertRecords(pieces.replace("}, {", "},{"), records.wtx);
      records.wtx.rollback();
      delete(records, "Mar", "Jun", 2);
      final String[] each = pieces.split("(?<=}), ");
      assertRecords(each[0] + "," + each[2], records.wtx);
    }
  }

  @Test
  @Verifies("VTP-103")
  void aNewEdgeKeepsItsMicroseconds() {
    try (JsonRecords records = store(R1)) {
      ValidTimeSplit.delete(records.wtx, new long[] {2}, 0, 1,
          ValidTimeRange.parse("2026-03-01T01:00:00.000100+01:00", "2026-05-31T23:59:59.999999Z"));
      assertRecords("{'id':'r1','validFrom':'Jan','validTo':'2026-03-01T00:00:00.0001Z','city':'Berlin'},"
          + "{'id':'r1','validFrom':'2026-05-31T23:59:59.999999Z','validTo':'Jul','city':'Berlin'}", records.wtx);
    }
  }

  @ParameterizedTest
  @CsvSource(delimiter = '|', quoteCharacter = '`', textBlock = """
      {'validFrom':'Jan','validTo':'soon'}              | has an end that is not an instant
      {'validFrom':'2026-01-01','validTo':'Jul'}        | has a start that is not an instant
      {'validFrom':'Jan','validTo':''}                  | has an end that is not an instant
      {'validFrom':'Jan','validTo':1767225600}          | has a validTo that is neither a string nor null
      {'validFrom':true,'validTo':'Jul'}                | has a validFrom that is neither a string nor null
      {'validFrom':{},'validTo':'Jul'}                  | has a validFrom that is neither a string nor null
      {'validFrom':'Jan','validTo':['Jul']}             | has a validTo that is neither a string nor null
      {'validFrom':'Jan','validTo':'Jan'}               | has a start that is not before its end
      {'validFrom':'Jul','validTo':'Jan'}               | has a start that is not before its end
      {}                                                | has no finite bound
      {'a':1}                                           | has no finite bound
      {'validFrom':null,'validTo':null}                 | has no finite bound
      {'validTo':null}                                  | has no finite bound
      {'validFrom':'Jan','validFrom':'Jan'}             | has more than one validFrom
      {'validFrom':null,'validFrom':'Jan'}              | has more than one validFrom
      {'validFrom':'Jan','validTo':null,'validTo':null} | has more than one validTo
      {'validFrom':'Jan','validTo':'Jul','validTo':1}   | has more than one validTo
      """)
  @Verifies("VTP-103")
  void aRecordWithoutAStrictValidityIsRefused(final String record, final String reason) {
    try (JsonRecords records = store(R1 + "," + record)) {
      for (final String from : new String[] {"Jan", "Sep"}) { // whether or not the portion touches a record
        final ValidTimeSplitException refusal =
            assertRefused(records, ValidTimeSplitError.VTP0003, () -> update(records, from, null, "Munich", 2, 7));
        assertEquals("VTP0003: the record with node key 7 " + reason, refusal.getMessage());
      }
      // A record that was not selected is not checked.
      assertEquals(1, update(records, "Jan", null, "Munich", 2).getRecords().size());
    }
  }

  // Which records

  @Test
  @Verifies("VTP-101")
  void recordsInArraysAtAnyDepthAreSplitInTheirPlace() {
    final String record = "{'validFrom':'Jan','city':'Berlin'}";
    try (JsonRecords records = store("[0," + record + ",1],{'a':[" + record + ",{'b':[" + record + "]}]}")) {
      final ValidTimeSplitResult result = update(records, "Mar", null, "Munich", StoredJson.key(records.wtx, 1, "/0/1"),
          StoredJson.key(records.wtx, 1, "/1/a/0"), StoredJson.key(records.wtx, 1, "/1/a/1/b/0"));
      assertEquals(3, result.getRecords().size());
      final String pieces = "{'validFrom':'Jan','city':'Berlin','validTo':'Mar'},{'validFrom':'Mar','city':'Munich'}";
      assertRecords("[0," + pieces + ",1],{'a':[" + pieces + ",{'b':[" + pieces + "]}]}", records.wtx);
    }
  }

  @ParameterizedTest
  @CsvSource(delimiter = '|', quoteCharacter = '`', textBlock = """
      /0/o   | is not an object in an array
      /0/l   | is not an object in an array
      /0/s   | is not an object in an array
      /1     | is not an object in an array
      /2     | is not an object in an array
      ``     | is not an object in an array
      """)
  @Verifies("VTP-101")
  void aNodeThatIsNoRecordIsRefused(final String pointer, final String reason) {
    final String record = "{'validFrom':'Jan','o':{'validFrom':'Jan'},'l':[1],'s':'Jan'}";
    try (JsonRecords records = store(record + ",'x',[" + R1 + "]")) {
      final long node = StoredJson.key(records.wtx, 1, pointer);
      final ValidTimeSplitException refusal =
          assertRefused(records, ValidTimeSplitError.VTP0004, () -> delete(records, "Sep", null, node));
      assertEquals("VTP0004: the node with node key " + node + " " + reason, refusal.getMessage());
    }
  }

  @Test
  @Verifies("VTP-101")
  void neitherTheDocumentNorItsOnlyObjectIsARecord() {
    try (JsonRecords records = new JsonRecords(directory.resolve("database"), expand(R1))) {
      assertRefused(records, ValidTimeSplitError.VTP0004, () -> delete(records, "Jan", null, 0));
      assertRefused(records, ValidTimeSplitError.VTP0004, () -> delete(records, "Jan", null, 1));
    }
  }

  @Test
  @Verifies("VTP-101")
  void aRecordInsideAnotherSelectedOneIsRefused() {
    try (JsonRecords records = store("{'validFrom':'Jan','l':[{'a':[{'validFrom':'Jan'}]}]}," + R1 + "," + R1)) {
      final long inner = StoredJson.key(records.wtx, 1, "/0/l/0/a/0");
      final long next = StoredJson.key(records.wtx, 1, "/1");
      final long last = StoredJson.key(records.wtx, 1, "/2");
      final ValidTimeSplitException refusal =
          assertRefused(records, ValidTimeSplitError.VTP0004, () -> delete(records, "Sep", null, last, next, inner, 2));
      assertEquals("VTP0004: the node with node key 2 contains the selected node with the node key " + inner,
          refusal.getMessage());
      // Each of them alone, and siblings together, can be split.
      delete(records, "Mar", null, inner, next, last);
    }
  }

  @Test
  @Verifies("VTP-603")
  void theLowestNodeKeyAtFaultIsNamed() {
    try (JsonRecords records = store("{'validFrom':'Jan','l':[{'validFrom':'Jan'}]},'x','y'")) {
      final long inner = StoredJson.key(records.wtx, 1, "/0/l/0");
      final long x = StoredJson.key(records.wtx, 1, "/1");
      final long y = StoredJson.key(records.wtx, 1, "/2");
      assertMessage("node key " + x + " is not",
          assertRefused(records, ValidTimeSplitError.VTP0004, () -> delete(records, "Jan", null, y, x)));
      assertMessage("node key 2 contains",
          assertRefused(records, ValidTimeSplitError.VTP0004, () -> delete(records, "Jan", null, y, inner, x, 2)));
      // The array itself has a lower key than the record inside it.
      assertMessage("node key 1 ",
          assertRefused(records, ValidTimeSplitError.VTP0004, () -> delete(records, "Jan", null, 2, 1)));
    }
  }

  /**
   * A container has a lower key than its records, or a higher one after a record was moved into it.
   */
  @Test
  @Verifies("VTP-101")
  void aContainerThatIsNoRecordIsRefusedForThat() {
    try (JsonRecords records = store(R1 + ",{'l':[]}")) {
      final long list = StoredJson.key(records.wtx, 1, "/1/l");
      records.wtx.moveTo(list);
      records.wtx.moveSubtreeToFirstChild(2);
      records.wtx.commit();
      for (final long container : new long[] {1, list}) {
        final ValidTimeSplitException refusal =
            assertRefused(records, ValidTimeSplitError.VTP0004, () -> delete(records, "Jan", null, 2, container));
        assertEquals("VTP0004: the node with node key " + container + " is not an object in an array",
            refusal.getMessage());
      }
    }
  }

  @ParameterizedTest
  @CsvSource({"meta.validFrom,validTo", "validFrom,meta.validTo", "$.a.b,$.c", "'',validTo"})
  @Verifies("VTP-101")
  void aBoundThatIsNoDirectMemberIsRefused(final String from, final String to) {
    try (JsonRecords records = new JsonRecords(directory.resolve("database"), expand("[" + R1 + "]"),
        builder -> builder.validTimePaths(from, to))) {
      assertRefused(records, ValidTimeSplitError.VTP0005, () -> delete(records, "Jan", null, 2));
    }
  }

  @Test
  @Verifies("VTP-101")
  void aResourceWithoutValidTimeIsRefusedAndOtherNamesWork() {
    try (JsonRecords records = new JsonRecords(directory.resolve("plain"), expand("[" + R1 + "]"),
        builder -> ResourceConfiguration.newBuilder(JsonRecords.RESOURCE))) {
      assertRefused(records, ValidTimeSplitError.VTP0005, () -> delete(records, "Jan", null, 2));
      assertRefused(records, ValidTimeSplitError.VTP0005, () -> update(records, "Jan", null, "Munich", 2));
    }
    try (JsonRecords records = new JsonRecords(directory.resolve("other"), expand("[{'von':'Jan','bis':'Jul'}]"),
        builder -> builder.validTimePaths("$.von", "bis"))) {
      delete(records, "Mar", null, 2);
      assertRecords("{'von':'Jan','bis':'Mar'}", records.wtx);
    }
  }

  @Test
  @Verifies("VTP-203")
  void aPatchThatNamesABoundIsRefusedEvenIfNoRecordIsAffected() {
    try (JsonRecords records = store(R1)) {
      final ValidTimeSplitPatch patch = ValidTimeSplitPatch.forJson("[{\"op\":\"remove\",\"path\":\"/validTo\"}]");
      assertRefused(records, ValidTimeSplitError.VTP0006,
          () -> ValidTimeSplit.update(records.wtx, new long[] {2}, 0, 1, portion("Sep", null), patch));
    }
  }

  /** Every pair of errors that can meet: the one that comes first in VTP-603 is reported. */
  @Test
  @Verifies("VTP-603")
  void theFirstErrorOfTheOrderIsReported() {
    final ValidTimeSplitPatch namesABound = ValidTimeSplitPatch.forJson("[{\"op\":\"remove\",\"path\":\"/validTo\"}]");
    try (JsonRecords records = store("{'validFrom':'soon'},'x'")) {
      final long text = StoredJson.key(records.wtx, 1, "/1");
      assertRefused(records, ValidTimeSplitError.VTP0004, () -> delete(records, "Jan", null, 2, text));
      assertThrows(IllegalArgumentException.class, () -> delete(records, "Jan", null, 2, text, 99));
      records.wtx.moveTo(1);
      records.wtx.insertObjectAsFirstChild();
      assertEquals(ValidTimeSplitError.VTP0008,
          assertThrows(ValidTimeSplitException.class, () -> delete(records, "Jan", null, 99)).getCode());
      assertEquals(ValidTimeSplitError.VTP0006,
          assertThrows(ValidTimeSplitException.class, () -> ValidTimeSplit.update(records.wtx, new long[] {99}, 0, 1,
              portion("Jan", null), namesABound)).getCode());
    }
    try (JsonRecords records =
        new JsonRecords(directory.resolve("plain"), "[1]", builder -> builder.validTimePaths("a.b", "c"))) {
      assertThrows(IllegalArgumentException.class, () -> delete(records, "Jan", null, 99));
      assertRefused(records, ValidTimeSplitError.VTP0005, () -> delete(records, "Jan", null, 2));
    }
  }

  // Arguments

  @Test
  @Verifies("VTP-601")
  @SuppressWarnings("NullAway") // null on purpose
  void theArgumentsAreChecked() {
    try (JsonRecords records = store(R1)) {
      final ValidTimeRange all = ValidTimeRange.unbounded();
      final long[] keys = {2};
      assertThrows(NullPointerException.class, () -> ValidTimeSplit.delete((JsonNodeTrx) null, keys, 0, 1, all));
      assertThrows(NullPointerException.class, () -> ValidTimeSplit.delete(records.wtx, null, 0, 1, all));
      assertThrows(NullPointerException.class, () -> ValidTimeSplit.delete(records.wtx, keys, 0, 1, null));
      assertThrows(NullPointerException.class, () -> ValidTimeSplit.update(records.wtx, keys, 0, 1, all, null));
      assertThrows(IndexOutOfBoundsException.class, () -> ValidTimeSplit.delete(records.wtx, keys, 0, 2, all));
      assertThrows(IndexOutOfBoundsException.class, () -> ValidTimeSplit.delete(records.wtx, keys, -1, 1, all));
      assertThrows(IndexOutOfBoundsException.class, () -> ValidTimeSplit.delete(records.wtx, keys, 1, -1, all));
      for (final long missing : new long[] {99, -1, -7}) {
        final IllegalArgumentException refusal = assertThrows(IllegalArgumentException.class,
            () -> ValidTimeSplit.delete(records.wtx, new long[] {100, 2, missing}, 0, 3, all));
        assertEquals("There is no node with node key " + missing, refusal.getMessage());
      }
      records.wtx.commit();
      assertEquals(1, delete(records, "Mar", null, 2).getRecords().size());
    }
  }

  // Copies

  /** Every value type, odd names, number text and order, in the leading and in the trailing piece. */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  @Verifies("VTP-204")
  void aCopySaysExactlyWhatTheRecordSaid(final boolean deweyIds) {
    final String content = "'i':1,'l':2147483648,'n':12345678901234567890,'d':0.10,'x':1.0,'t':true,'f':false,'u':null,"
        + "'s':'\\u0000\\n\\u00e9\\ud83d\\ude00','e':'','':'empty','a:b':1,'a/b':2,'~':3,'o':{},'a':[],"
        + "'deep':{'z':[[],{},null,[1,{'validFrom':'inner','validTo':7}]],'a':{'b':{'c':[true,false,'x']}}}";
    final String record = "{" + content + ",'validFrom':'Jan','validTo':'Jul','Aa':1,'BB':2}";
    try (JsonRecords records = new JsonRecords(directory.resolve("database"), expand("[" + record + "]"),
        builder -> builder.useDeweyIDs(deweyIds).hashType(HashType.NONE))) {
      ValidTimeSplit.update(records.wtx, new long[] {2}, 0, 1, portion("Mar", "Jun"), ValidTimeSplitPatch.forJson(
          expand("[{'op':'replace','path':'/deep','value':0},{'op':'remove','path':'/i'}]")));
      records.wtx.commit();
      final String changed =
          record.replace("'i':1,", "").replaceAll("'deep':.*,'validFrom':'Jan'", "'deep':0,'validFrom':'Jan'");
      assertRecords(StoredJson.parse(expand(record)).toString().replace(expand("'Jul'"), expand("'Mar'")) + ","
          + StoredJson.parse(expand(changed))
                      .toString()
                      .replace(expand("'Jan'"), expand("'Mar'"))
                      .replace(expand("'Jul'"), expand("'Jun'"))
          + "," + StoredJson.parse(expand(record)).toString().replace(expand("'Jan'"), expand("'Jun'")), records.wtx);
    }
  }

  private static void assertMessage(final String part, final ValidTimeSplitException refusal) {
    assertTrue(String.valueOf(refusal.getMessage()).contains(part), refusal.getMessage());
  }

  /** Runs a call that is refused before the first change and checks that the writer is as it was. */
  private static ValidTimeSplitException assertRefused(final JsonRecords records, final ValidTimeSplitError code,
      final Runnable call) {
    final String before = StoredJson.readLoosely(records.wtx);
    final long mutations = records.wtx.getMutationSequence();
    final long cursor = records.wtx.getNodeKey();
    final ValidTimeSplitException refusal = assertThrows(ValidTimeSplitException.class, call::run);
    assertEquals(code, refusal.getCode());
    assertEquals(mutations, records.wtx.getMutationSequence());
    assertEquals(cursor, records.wtx.getNodeKey());
    assertEquals(before, StoredJson.readLoosely(records.wtx));
    records.wtx.moveTo(cursor);
    return refusal;
  }
}
