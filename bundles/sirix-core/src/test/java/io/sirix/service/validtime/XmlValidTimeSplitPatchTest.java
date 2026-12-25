package io.sirix.service.validtime;

import static io.sirix.service.validtime.ValidTimeSplitError.VTP0006;
import static io.sirix.service.validtime.ValidTimeSplitError.VTP0007;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;

/** The patch for XML records: every operation, every refusal, names and what is written. */
@Verifies("VTP-203")
final class XmlValidTimeSplitPatchTest {

  @TempDir
  Path directory;

  /** The first element {@code c} of the document {@code before} after {@code patch}. */
  private String patched(final String before, final String patch) {
    try (XmlRecords records = new XmlRecords(directory.resolve("database"), before)) {
      final long record = StoredXml.key(records.wtx, "c");
      ValidTimeSplitPatch.forXml(json(patch)).applyTo(records.wtx, record);
      return StoredXml.read(records.wtx, record);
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
          # replace sets the value of an attribute or of a text-only element, in place
          <c a='1' b='2'/>                | [{'op':'replace','path':'@a','value':'x'}]       | <c a='x' b='2'/>
          <c><a>1</a><b>2</b></c>         | [{'op':'replace','path':'a','value':'x'}]        | <c><a>x</a><b>2</b></c>
          <c><o><p>1</p></o></c>          | [{'op':'replace','path':'o/p','value':'x'}]      | <c><o><p>x</p></o></c>
          <c><o p='1'/></c>               | [{'op':'replace','path':'o/@p','value':'x'}]     | <c><o p='x'/></c>
          <c><a z='1'>1</a></c>           | [{'op':'replace','path':'a','value':'x'}]        | <c><a z='1'>x</a></c>
          <c><a/></c>                     | [{'op':'replace','path':'a','value':'x'}]        | <c><a>x</a></c>
          <c><a>1</a></c>                 | [{'op':'replace','path':'a','value':''}]         | <c><a/></c>
          <c a='1'/>                      | [{'op':'replace','path':'@a','value':''}]        | <c a=''/>
          <c>t<a>1</a>u</c>               | [{'op':'replace','path':'a','value':' x '}]      | <c>t<a> x </a>u</c>
          # add creates an attribute, or an element as the last child, or replaces what is there
          <c a='1'/>                      | [{'op':'add','path':'@b','value':'2'}]           | <c a='1' b='2'/>
          <c/>                            | [{'op':'add','path':'b','value':'2'}]            | <c><b>2</b></c>
          <c>t<a/>u</c>                   | [{'op':'add','path':'b','value':'2'}]            | <c>t<a/>u<b>2</b></c>
          <c/>                            | [{'op':'add','path':'b','value':''}]             | <c><b/></c>
          <c><a>1</a><b/></c>             | [{'op':'add','path':'a','value':'2'}]            | <c><a>2</a><b/></c>
          <c a='1'/>                      | [{'op':'add','path':'@a','value':'2'}]           | <c a='2'/>
          <c><o/></c>                     | [{'op':'add','path':'o/n','value':'1'}]          | <c><o><n>1</n></o></c>
          # an attribute and an element of one name are two things
          <c a='1'><a>2</a></c>           | [{'op':'replace','path':'a','value':'3'}]        | <c a='1'><a>3</a></c>
          # remove takes an attribute, or any single element with everything in it
          <c a='1' b='2'/>                | [{'op':'remove','path':'@a'}]                    | <c b='2'/>
          <c><a><x/>t<y z='1'/></a><b/></c> | [{'op':'remove','path':'a'}]                   | <c><b/></c>
          <c>one<a/>two</c>               | [{'op':'remove','path':'a'}]                     | <c>onetwo</c>
          <c><o><p/><q/></o></c>          | [{'op':'remove','path':'o/p'}]                   | <c><o><q/></o></c>
          # test changes nothing; an element without a text has the empty value
          <c a='1'><b>2</b><e/></c>       | [{'op':'test','path':'@a','value':'1'},{'op':'test','path':'b','value':'2'},{'op':'test','path':'e','value':''}] | <c a='1'><b>2</b><e/></c>
          # the operations run in order, each on the result of the ones before it
          <c><a>1</a></c>                 | [{'op':'add','path':'o','value':''},{'op':'add','path':'o/@x','value':'1'},{'op':'add','path':'o/p','value':'2'},{'op':'test','path':'o/p','value':'2'},{'op':'remove','path':'a'}] | <c><o x='1'><p>2</p></o></c>
          """)
  void eachOperationHasItsEffect(final String before, final String patch, final String after) {
    assertEquals(after, patched("<r>" + before + "</r>", patch));
  }

  /** Every character that XML can hold arrives as it stands in the patch. */
  @Test
  void aValueIsWrittenAsItStandsInThePatch() {
    final String value = "<&>\"' \\t\\n\\u00e9\\ud83d\\ude00]]>";
    final String stored = "<&>\"' \t\n\u00e9\ud83d\ude00]]>";
    try (XmlRecords records = new XmlRecords(directory.resolve("other"), "<r><c><b>1</b></c></r>")) {
      ValidTimeSplitPatch.forXml(
          json("[{'op':'add','path':'@a','value':'V'},{'op':'replace','path':'b','value':'V'}]").replace("V",
              value.replace("\"", "\\\""))).applyTo(records.wtx, 2);
      assertEquals("<c a='" + stored + "'><b>" + stored + "</b></c>", StoredXml.read(records.wtx, 2));
    }
  }

  // Names

  @ParameterizedTest
  @CsvSource(delimiter = '|', quoteCharacter = '`',
      textBlock = """
          # the URI and the local name decide, whatever the prefix is
          <r xmlns:p='u:p'><c p:a='1' a='2'/></r>                | [{'op':'remove','path':'@Q{u:p}a'}]              | <c a='2'/>
          <r xmlns:p='u:p'><c p:a='1' a='2'/></r>                | [{'op':'remove','path':'@a'}]                    | <c p:a='1'/>
          <r xmlns:p='u:p'><c p:a='1' a='2'/></r>                | [{'op':'remove','path':'@Q{}a'}]                 | <c p:a='1'/>
          <r xmlns:p='u:p'><c><p:a>1</p:a><a>2</a></c></r>       | [{'op':'replace','path':'Q{u:p}a','value':'3'}]  | <c><p:a>3</p:a><a>2</a></c>
          <r xmlns:p='u:p'><c><p:a>1</p:a><a>2</a></c></r>       | [{'op':'replace','path':'a','value':'3'}]        | <c><p:a>1</p:a><a>3</a></c>
          <r xmlns='u:d'><c><a>1</a></c></r>                     | [{'op':'replace','path':'Q{u:d}a','value':'3'}]  | <c><a>3</a></c>
          # a URI with slashes in a longer path
          <r xmlns:p='http://e.org/a/b'><c><p:o><p:q p:k='1'/></p:o></c></r> | [{'op':'replace','path':'Q{http://e.org/a/b}o/Q{http://e.org/a/b}q/@Q{http://e.org/a/b}k','value':'2'}] | <c><p:o><p:q p:k='2'/></p:o></c>
          # a new name takes the prefix of the nearest declaration in scope
          <r xmlns:p='u:p'><c/></r>                              | [{'op':'add','path':'Q{u:p}a','value':'1'}]      | <c><p:a>1</p:a></c>
          <r xmlns:p='u:p'><c/></r>                              | [{'op':'add','path':'@Q{u:p}a','value':'1'}]     | <c p:a='1'/>
          <r xmlns:p='u:p'><x xmlns:q='u:p'><c/></x></r>         | [{'op':'add','path':'Q{u:p}a','value':'1'}]      | <c><q:a>1</q:a></c>
          <r xmlns:p='u:p'><x xmlns:p='u:o' xmlns:q='u:p'><c/></x></r> | [{'op':'add','path':'Q{u:p}a','value':'1'}] | <c><q:a>1</q:a></c>
          <r xmlns='u:d'><c/></r>                                | [{'op':'add','path':'Q{u:d}a','value':'1'}]      | <c><a>1</a></c>
          <r xmlns='u:d' xmlns:p='u:d'><x xmlns='u:o'><y/><p:c/></x></r> | [{'op':'add','path':'Q{u:d}a','value':'1'}] | <p:c><p:a>1</p:a></p:c>
          <r xmlns='u:d'><x xmlns:p='u:d'><c/></x></r>           | [{'op':'add','path':'@Q{u:d}a','value':'1'}]     | <c p:a='1'/>
          <r xmlns='u:d'><c/></r>                                | [{'op':'add','path':'@a','value':'1'}]           | <c a='1'/>
          <r xmlns='u:d'><x xmlns=''><c/></x></r>                | [{'op':'add','path':'a','value':'1'}]            | <c><a>1</a></c>
          <r><c><p:o xmlns:p='u:p'/></c></r>                     | [{'op':'add','path':'Q{u:p}o/@Q{u:p}k','value':'1'}] | <c><p:o xmlns:p='u:p' p:k='1'/></c>
          # the prefix xml needs no declaration
          <r><c/></r>                                            | [{'op':'add','path':'@Q{http://www.w3.org/XML/1998/namespace}lang','value':'de'}] | <c xml:lang='de'/>
          """)
  void aNameIsItsNamespaceAndItsLocalName(final String document, final String patch, final String after) {
    assertEquals(after, patched(document, patch));
  }

  /** The new name says its namespace, not only its prefix. */
  @Test
  void aNewNameIsInItsNamespace() {
    try (XmlRecords records = new XmlRecords(directory.resolve("database"), "<r xmlns:p='u:p'><c/></r>")) {
      final long record = StoredXml.key(records.wtx, "c");
      ValidTimeSplitPatch.forXml(
          json("[{'op':'add','path':'Q{u:p}a','value':'1'}," + "{'op':'add','path':'Q{u:p}a/@Q{u:p}k','value':'2'}]"))
                         .applyTo(records.wtx, record);
      records.wtx.moveTo(StoredXml.key(records.wtx, "a"));
      assertEquals("u:p", records.wtx.getNamespaceURI());
      records.wtx.moveToAttribute(0);
      assertEquals("u:p", records.wtx.getNamespaceURI());
    }
  }

  // Identity, and what counts as a change

  @Test
  void aReplacedValueKeepsItsNodesAndAnEqualOneIsNotWritten() {
    try (XmlRecords records = new XmlRecords(directory.resolve("database"), "<r><c a='1'><b k='1'>x</b><e/></c></r>")) {
      final String before = StoredXml.nodes(records.wtx);
      final long mutations = records.wtx.getMutationSequence();
      ValidTimeSplitPatch.forXml(json("[{'op':'replace','path':'@a','value':'1'},{'op':'add','path':'b','value':'x'},"
          + "{'op':'replace','path':'e','value':''},{'op':'test','path':'b','value':'x'}]")).applyTo(records.wtx, 2);
      assertEquals(mutations, records.wtx.getMutationSequence());

      ValidTimeSplitPatch.forXml(json("[{'op':'replace','path':'@a','value':'2'},{'op':'add','path':'b','value':'y'}]"))
                         .applyTo(records.wtx, 2);
      assertEquals(before.replace("{}a 1", "{}a 2").replace("TEXT x", "TEXT y"), StoredXml.nodes(records.wtx));
    }
  }

  @Test
  void aCompiledPatchServesManyRecords() {
    try (XmlRecords records = new XmlRecords(directory.resolve("database"), "<r><c a='1'/><c a='2'><b/></c></r>")) {
      final ValidTimeSplitPatch patch = ValidTimeSplitPatch.forXml(json("[{'op':'replace','path':'@a','value':'3'}]"));
      patch.applyTo(records.wtx, 2);
      patch.applyTo(records.wtx, 4);
      assertEquals("<c a='3'/><c a='3'><b/></c>", StoredXml.readRecords(records.wtx));
    }
  }

  // An operation that does not apply

  @ParameterizedTest
  @CsvSource(delimiter = '|', quoteCharacter = '`',
      textBlock = """
          <c/>                        | {'op':'replace','path':'a','value':'1'}    | there is no a
          <c a='1'/>                  | {'op':'replace','path':'a','value':'1'}    | there is no a
          <c><a/></c>                 | {'op':'replace','path':'@a','value':'1'}   | there is no @a
          <c><a/></c>                 | {'op':'remove','path':'b'}                 | there is no b
          <c/>                        | {'op':'remove','path':'@b'}                | there is no @b
          <c/>                        | {'op':'test','path':'a','value':''}        | there is no a
          <c/>                        | {'op':'test','path':'@a','value':''}       | there is no @a
          <c><o/></c>                 | {'op':'add','path':'p/a','value':'1'}      | there is no p
          <c><o/></c>                 | {'op':'add','path':'o/p/@a','value':'1'}   | there is no p
          <c><t:a>1</t:a></c>         | {'op':'remove','path':'a'}                 | there is no a
          <c><a/></c>                 | {'op':'remove','path':'Q{urn:t}a'}         | there is no Q{urn:t}a
          <c><a/><b/><a/></c>         | {'op':'remove','path':'a'}                 | there is more than one a
          <c><a/><a/></c>             | {'op':'add','path':'a','value':'1'}        | there is more than one a
          <c><o/><o/></c>             | {'op':'add','path':'o/a','value':'1'}      | there is more than one o
          <c a='1'/>                  | {'op':'test','path':'@a','value':'2'}      | the value is another one
          <c><a>1</a></c>             | {'op':'test','path':'a','value':'1 '}      | the value is another one
          <c><a/></c>                 | {'op':'test','path':'a','value':'1'}       | the value is another one
          <c><a><b/></a></c>          | {'op':'replace','path':'a','value':'1'}    | the element has children other than one text
          <c><a><b/></a></c>          | {'op':'add','path':'a','value':'1'}        | the element has children other than one text
          <c><a>1<b/></a></c>         | {'op':'test','path':'a','value':'1'}       | the element has children other than one text
          <c><a><!--1--></a></c>      | {'op':'test','path':'a','value':''}        | the element has children other than one text
          <c><a><b/>1</a></c>         | {'op':'replace','path':'a','value':'1'}    | the element has children other than one text
          <c/>                        | {'op':'add','path':'Q{urn:o}a','value':''}  | no prefix for the namespace of Q{urn:o}a is in scope
          <c/>                        | {'op':'add','path':'@Q{urn:o}a','value':''} | no prefix for the namespace of @Q{urn:o}a is in scope
          <t:c xmlns='urn:o'/>        | {'op':'add','path':'@Q{urn:o}a','value':''} | no prefix for the namespace of @Q{urn:o}a is in scope
          <t:c xmlns='urn:o'/>        | {'op':'add','path':'a','value':''}         | no prefix for the namespace of a is in scope
          <c xmlns:t='urn:o'/>        | {'op':'add','path':'Q{urn:t}a','value':''} | no prefix for the namespace of Q{urn:t}a is in scope
          """)
  void anOperationThatDoesNotApplyIsRefused(final String record, final String operation, final String reason) {
    try (XmlRecords records = new XmlRecords(directory.resolve("database"), "<r xmlns:t='urn:t'>" + record + "</r>")) {
      final long key = StoredXml.key(records.wtx, "c");
      final String before = StoredXml.nodes(records.wtx);
      final ValidTimeSplitPatch patch = ValidTimeSplitPatch.forXml(json("[" + operation + "]"));
      final String message = refusal(VTP0007, () -> patch.applyTo(records.wtx, key)).getMessage();
      final String[] parts = operation.split("'");
      assertEquals("VTP0007: operation 1 of the patch (" + parts[3] + " " + parts[7]
          + ") does not apply to the record with node key " + key + ": " + reason, message);
      assertEquals(before, StoredXml.nodes(records.wtx));
    }
  }

  // A malformed patch

  @ParameterizedTest
  @CsvSource(delimiter = '|', quoteCharacter = '`',
      textBlock = """
          {}                                               | the patch is not an array
          []                                               | the patch has no operation
          [{'op':'remove','path':'a'}] []                  | the patch goes on after the array
          [{'path':'a'}]                                   | operation 1 of the patch has no "op"
          [{'op':'remove'}]                                | operation 1 of the patch has no "path"
          [{'op':'move','path':'a','value':'1'}]           | operation 1 of the patch has the unknown "op" "move"
          [{'op':'remove','path':'a','from':'b'}]          | operation 1 of the patch has the unknown member "from"
          [{'op':'remove','path':'a','value':'1'}]         | operation 1 of the patch removes a member and takes no "value"
          [{'op':'add','path':'a'}]                        | operation 1 of the patch has no "value"
          [{'op':'remove','op':'remove','path':'a'}]       | the patch is not JSON: Duplicate field 'op'
          [{'op':'add','path':'a','value':1}]              | operation 1 of the patch has a "value" that is not a string
          [{'op':'add','path':'a','value':null}]           | operation 1 of the patch has a "value" that is not a string
          [{'op':'add','path':'a','value':{'a':'b'}}]      | operation 1 of the patch has a "value" that is not a string
          [{'op':'add','path':'a','value':'\\u0000'}]      | operation 1 of the patch has a "value" with a character that XML cannot hold
          [{'op':'add','path':'@a','value':'x\\u0008y'}]   | operation 1 of the patch has a "value" with a character that XML cannot hold
          [{'op':'add','path':'@a','value':'\\ud800'}]     | operation 1 of the patch has a "value" with a character that XML cannot hold
          [{'op':'remove','path':''}]                      | operation 1 of the patch has an empty path
          [{'op':'remove','path':'a'},{'op':'test','path':'b/','value':''}] | operation 2 of the patch has a path with the step "", which is no name
          """)
  void aMalformedPatchIsRefused(final String patch, final String message) {
    final ValidTimeSplitException refusal = refusal(VTP0006, () -> ValidTimeSplitPatch.forXml(json(patch)));
    assertTrue(String.valueOf(refusal.getMessage()).startsWith("VTP0006: " + message), refusal.getMessage());
  }

  @ParameterizedTest
  @CsvSource(delimiter = '|', quoteCharacter = '`', textBlock = """
      /a                | ``
      a//b              | ``
      a/                | ``
      p:a               | p:a
      @p:a              | @p:a
      *                 | *
      a[1]              | a[1]
      .                 | .
      a/..              | ..
      text()            | text()
      @                 | @
      @@a               | @@a
      1a                | 1a
      Q{urn:t           | Q{urn:t
      a/Q{urn:t/b       | Q{urn:t/b
      Q{urn:t}          | Q{urn:t}
      Q{u{n}a           | Q{u{n}a
      Q{urn:t}@a        | Q{urn:t}@a
      a~1b              | a~1b
      """)
  void aStepThatIsNoNameIsMalformed(final String path, final String step) {
    final ValidTimeSplitException refusal =
        refusal(VTP0006, () -> ValidTimeSplitPatch.forXml("[{\"op\":\"remove\",\"path\":\"" + path + "\"}]"));
    assertEquals("VTP0006: operation 1 of the patch has a path with the step \"" + step + "\", which is no name",
        refusal.getMessage());
  }

  @ParameterizedTest
  @ValueSource(strings = {"@a/b", "a/@b/c", "@a/@b", "@Q{u/v}a/b"})
  void anAttributeCanOnlyBeTheLastStep(final String path) {
    assertTrue(String.valueOf(refusal(VTP0006,
        () -> ValidTimeSplitPatch.forXml("[{\"op\":\"remove\",\"path\":\"" + path + "\"}]")).getMessage())
                     .endsWith("has a path that goes on after an attribute"));
  }

  @ParameterizedTest
  @ValueSource(
      strings = {"@xmlns", "a/@xmlns", "@Q{http://www.w3.org/2000/xmlns/}t", "Q{http://www.w3.org/2000/xmlns/}t"})
  void aNamespaceDeclarationIsNoAttribute(final String path) {
    assertTrue(String
                     .valueOf(refusal(VTP0006,
                         () -> ValidTimeSplitPatch.forXml(
                             "[{\"op\":\"add\",\"path\":\"" + path + "\",\"value\":\"urn:x\"}]")).getMessage())
                     .endsWith("has a path that names a namespace declaration"));
  }

  /** Only as an attribute is the name special. */
  @Test
  void anElementCanHaveTheNameXmlns() {
    assertEquals("<c><xmlns>1</xmlns></c>", patched("<r><c/></r>", "[{'op':'add','path':'xmlns','value':'1'}]"));
  }

  @Test
  @SuppressWarnings("NullAway") // null on purpose
  void aMissingPatchIsAnArgumentError() {
    assertThrows(NullPointerException.class, () -> ValidTimeSplitPatch.forXml(null));
  }

  @Test
  void aRefusedOperationWritesNothingItself() {
    try (XmlRecords records = new XmlRecords(directory.resolve("database"), "<r><c a='1'/></r>")) {
      final ValidTimeSplitPatch patch =
          ValidTimeSplitPatch.forXml(json("[{'op':'replace','path':'@a','value':'2'},{'op':'remove','path':'b'}]"));
      assertTrue(
          String.valueOf(refusal(VTP0007, () -> patch.applyTo(records.wtx, 2)).getMessage()).contains("operation 2 "));
      assertEquals("<c a='2'/>", StoredXml.read(records.wtx, 2));
    }
  }
}
