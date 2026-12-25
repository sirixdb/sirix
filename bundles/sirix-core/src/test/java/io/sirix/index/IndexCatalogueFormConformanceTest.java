package io.sirix.index;

import io.brackit.query.jdm.DocumentException;
import io.brackit.query.jdm.Type;
import io.sirix.access.trx.node.json.JsonIndexController;
import io.sirix.access.trx.node.IndexController;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestFactory;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** CONF-115: a catalogue holds the names of its version and nothing else. */
@Verifies("CONF-115")
final class IndexCatalogueFormConformanceTest {

  /** Every element and every attribute of the table, written by hand. */
  private static final String CATALOGUE =
      """
          <indexes version="1">
            <index type="PATH" dbType="XML" id="0">
              <path>
                <step axis="CHILD" uri="" prefix="" local="cg=="/>
                <step axis="SELF"/>
              </path>
              <path>
                <step axis="CHILD" uri="" prefix="" local="cw=="/>
              </path>
            </index>
            <index type="CAS" dbType="JSON" id="1" keyType="xs:long" numericValuesOnly="true" completeNumericCoverage="false" unique="true">
              <path>/[]/a</path>
            </index>
            <index type="NAME" dbType="JSON" id="2">
              <excluding>
                <name uri="" prefix="" local="YQ=="/>
              </excluding>
              <including>
                <name uri="" prefix="" local="Yg=="/>
                <name uri="" prefix="" local="Yw=="/>
              </including>
            </index>
            <index type="VALIDTIME" dbType="JSON" id="3" validTimeFormat="6" keyType="xs:string">
              <path>/[]/from</path>
              <path>/[]/to</path>
            </index>
            <index type="VECTOR" dbType="JSON" id="4" dimension="8" distanceType="L2" hnswM="16" hnswEfConstruction="200" hnswEfSearch="50">
              <path>/[]/v</path>
            </index>
            <index type="PROJECTION" dbType="JSON" id="5">
              <path>/[]</path>
              <projectionFields>
                <projectionField contentType="xs:string">/[]/k</projectionField>
                <projectionField contentType="xs:long">/[]/n</projectionField>
              </projectionFields>
              <projectionSort>
                <keyColumn column="0"/>
              </projectionSort>
            </index>
            <index type="TEMPORAL_AGGREGATE" dbType="JSON" id="6">
              <path>/[]</path>
              <temporalAggregate projection="5">
                <group left="0"/>
                <lane left="1" right="-1" operations="14"/>
              </temporalAggregate>
            </index>
          </indexes>
          """;

  /** An element's name, everything up to its closing bracket, and whether it is empty. */
  private static final Pattern TAG = Pattern.compile("<([A-Za-z]+)([^>]*?)(/?)>");

  private static final Pattern ATTRIBUTE = Pattern.compile(" ([A-Za-z]+)=\"([^\"]*)\"");

  private static final Set<String> OPTIONAL =
      Set.of("unique", "numericValuesOnly", "completeNumericCoverage", "validTimeFormat");

  private static final Set<String> TRUTH = Set.of("unique", "numericValuesOnly", "completeNumericCoverage");

  private static final Set<String> NUMBERS = Set.of("id", "dimension", "hnswM", "hnswEfConstruction", "hnswEfSearch",
      "column", "projection", "left", "right", "operations");

  /** Elements that may stand once in their parent. */
  private static final Set<String> SINGLE =
      Set.of("excluding", "including", "projectionFields", "projectionSort", "temporalAggregate");

  @Test
  @DisplayName("a catalogue made by hand is read with its definitions")
  void handMadeCatalogue() {
    final Indexes indexes = parse(CATALOGUE);
    assertEquals(7, indexes.getIndexDefsInOrder().size());
    final IndexDef path = indexes.getIndexDef(0, IndexType.PATH);
    assertEquals(2, path.getPaths().size());
    final IndexDef cas = indexes.getIndexDef(1, IndexType.CAS);
    assertEquals(Type.LON, cas.getContentType());
    assertTrue(cas.isUnique());
    assertTrue(cas.hasNumericValuesOnly());
    final IndexDef name = indexes.getIndexDef(2, IndexType.NAME);
    assertEquals(1, name.getExcluded().size());
    assertEquals(2, name.getIncluded().size());
    assertEquals(2, indexes.getIndexDef(3, IndexType.VALIDTIME).getPaths().size());
    assertEquals(8, indexes.getIndexDef(4, IndexType.VECTOR).getDimension());
    final IndexDef projection = indexes.getIndexDef(5, IndexType.PROJECTION);
    assertEquals(List.of(Type.STR, Type.LON), projection.getProjectionFieldTypes());
    assertNotNull(projection.getProjectionSortedSpec());
    assertEquals(5, indexes.getIndexDef(6, IndexType.TEMPORAL_AGGREGATE).getTemporalAggregateSpec().projectionId());
  }

  @Test
  @DisplayName("the writer emits the hand-made catalogue again, and an empty one")
  void writerEmitsTheForm() {
    final JsonIndexController controller = new JsonIndexController();
    assertEquals("<indexes version=\"1\"/>", write(controller).strip());
    controller.getIndexes().init(IndexController.deserialize(bytes(CATALOGUE)).getFirstChild());
    assertEquals(tags(CATALOGUE), tags(write(controller)));
  }

  @TestFactory
  @DisplayName("every renamed, removed, added, repeated or malformed part is refused")
  List<DynamicTest> everyChangeIsRefused() {
    final List<DynamicTest> tests = new ArrayList<>();
    final Matcher tag = TAG.matcher(CATALOGUE);
    while (tag.find()) {
      final String element = tag.group(1);
      final String at = element + "@" + tag.start();
      refused(tests, at + " unknown attribute", insert(tag.end(2), " more=\"1\""), "more");
      refused(tests, at + " renamed", rename(tag), element + "X");
      if (tag.group(3).isEmpty()) {
        refused(tests, at + " unknown element", insert(tag.end(), "<more/>"), "more");
        if (!element.equals("path") && !element.equals("projectionField")) {
          refused(tests, at + " text", insert(tag.end(), "text"), "text");
        }
      }
      if (SINGLE.contains(element)) {
        refused(tests, at + " repeated", repeat(tag), element);
      }
      final Matcher attribute = ATTRIBUTE.matcher(CATALOGUE).region(tag.start(), tag.end());
      while (attribute.find()) {
        final String name = attribute.group(1);
        final String where = at + " " + name;
        refused(tests, where + " renamed", insert(attribute.end(1), "X"), name);
        final String without = CATALOGUE.substring(0, attribute.start()) + CATALOGUE.substring(attribute.end());
        if (OPTIONAL.contains(name) || element.equals("step") && !name.equals("axis")) {
          continue;
        }
        refused(tests, where + " removed", without, name);
      }
      attribute.region(tag.start(), tag.end());
      while (attribute.find()) {
        final String name = attribute.group(1);
        final List<String> values = TRUTH.contains(name)
            ? List.of("TRUE", "1", "yes", "")
            : NUMBERS.contains(name)
                ? List.of("01", "+1", "x", "", "2147483648", name.equals("right")
                    ? "-01"
                    : "-1")
                : List.of();
        for (final String value : values) {
          refused(tests, at + " " + name + " '" + value + "'",
              CATALOGUE.substring(0, attribute.start(2)) + value + CATALOGUE.substring(attribute.end(2)), name);
        }
      }
    }
    for (final String version : List.of("", " version=\"0\"", " version=\"2\"", " version=\"01\"")) {
      refused(tests, "version" + version, CATALOGUE.replace(" version=\"1\"", version), "version");
    }
    for (final String type : List.of("CHANGE_LOG", "DOCUMENT", "path", "")) {
      refused(tests, "type '" + type + "'", CATALOGUE.replace("\"PATH\"", "\"" + type + "\""), "type");
    }
    for (final String type : List.of("PROJECTION", "TEMPORAL_AGGREGATE")) {
      final int start = CATALOGUE.indexOf("<path>", CATALOGUE.indexOf(type));
      refused(tests, "second path of " + type, insert(start, "<path>/[]</path>"), "path");
    }
    assertTrue(tests.size() > 200, "the changes cover the catalogue: " + tests.size());
    return tests;
  }

  @TestFactory
  @DisplayName("every optional attribute may be missing")
  List<DynamicTest> optionalAttributes() {
    return OPTIONAL.stream()
                   .map(name -> DynamicTest.dynamicTest(name,
                       () -> assertDoesNotThrow(() -> parse(CATALOGUE.replaceAll(" " + name + "=\"[^\"]*\"", "")))))
                   .toList();
  }

  private static void refused(final List<DynamicTest> tests, final String name, final String catalogue,
      final String named) {
    tests.add(DynamicTest.dynamicTest(name, () -> {
      final DocumentException refusal = assertThrows(DocumentException.class, () -> parse(catalogue));
      assertTrue(refusal.getMessage().contains(named), refusal.getMessage());
    }));
  }

  private static String insert(final int position, final String text) {
    return CATALOGUE.substring(0, position) + text + CATALOGUE.substring(position);
  }

  private static String rename(final Matcher tag) {
    final String renamed = insert(tag.end(1), "X");
    return tag.group(3).isEmpty()
        ? renamed.substring(0, tag.end())
            + renamed.substring(tag.end()).replaceFirst("</" + tag.group(1) + ">", "</" + tag.group(1) + "X>")
        : renamed;
  }

  private static String repeat(final Matcher tag) {
    final String end = "</" + tag.group(1) + ">";
    final int stop = CATALOGUE.indexOf(end, tag.end()) + end.length();
    return insert(stop, CATALOGUE.substring(tag.start(), stop));
  }

  private static Indexes parse(final String catalogue) {
    final Indexes indexes = new Indexes();
    indexes.init(IndexController.deserialize(bytes(catalogue)).getFirstChild());
    return indexes;
  }

  private static String write(final JsonIndexController controller) {
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    controller.serialize(out);
    return out.toString(StandardCharsets.UTF_8);
  }

  /**
   * The tags and attributes in sorted order: sets of paths and names have no order in a catalogue.
   */
  private static List<String> tags(final String catalogue) {
    final List<String> tags = new ArrayList<>();
    final Matcher tag = TAG.matcher(catalogue);
    while (tag.find()) {
      final List<String> parts = new ArrayList<>();
      final Matcher attribute = ATTRIBUTE.matcher(tag.group(2));
      while (attribute.find()) {
        parts.add(attribute.group());
      }
      parts.sort(null);
      tags.add(tag.group(1) + parts);
    }
    tags.sort(null);
    return tags;
  }

  private static ByteArrayInputStream bytes(final String catalogue) {
    return new ByteArrayInputStream(catalogue.getBytes(StandardCharsets.UTF_8));
  }
}
