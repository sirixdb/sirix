/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.function.xml.diff;

import io.sirix.access.ResourceConfiguration;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.service.validtime.ValidTimeRange;
import io.sirix.service.validtime.ValidTimeSplit;
import io.sirix.service.validtime.ValidTimeSplitPatch;
import io.sirix.spec.Verifies;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * VTP-304: the script of {@code xn:diff} for a split of an element's valid time. It has the
 * operations of the examples 16 to 20, names only nodes of the old revision, and gives the new one.
 */
@Verifies("VTP-304")
final class XmlDiffValidTimeSplitTest {
  private static final String RESOURCE = "resource";
  private static final String C1 = "<c id='1' validFrom='2026-01-01T00:00:00Z' validTo='2026-07-01T00:00:00Z'>"
      + "<city>Berlin</city>note<b>x</b><!--k--></c>";
  /**
   * The first word of an operation, and the last node key it names: an inserted text can look like
   * one.
   */
  private static final Pattern OPERATION =
      Pattern.compile("(?m)^  (insert nodes|replace value of node|replace node|delete nodes?)(.*)$");
  private static final Pattern NODE = Pattern.compile("(before|after|into|)\\s*sdb:select-item\\(\\$doc, (\\d+)\\)");

  @TempDir
  Path directory;

  private XmlDiffReplay replay;

  @BeforeEach
  void open() {
    replay = new XmlDiffReplay(directory);
  }

  @AfterEach
  void close() {
    replay.close();
  }

  private static @Nullable String instant(final String month) {
    return month.equals("-")
        ? null
        : "2026-" + month + "-01T00:00:00Z";
  }

  /** Splits the record and answers its script. */
  private @Nullable String script(final XmlResourceSession session, final long record, final String from,
      final String to, final boolean isUpdate) {
    final ValidTimeRange portion = ValidTimeRange.parse(instant(from), instant(to));
    try (XmlNodeTrx writer = session.beginNodeTrx()) {
      if (isUpdate) {
        ValidTimeSplit.update(writer, new long[] {record}, 0, 1, portion,
            ValidTimeSplitPatch.forXml("[{\"op\":\"replace\",\"path\":\"city\",\"value\":\"Munich\"}]"));
      } else {
        ValidTimeSplit.delete(writer, new long[] {record}, 0, 1, portion);
      }
      writer.commit();
    }
    return replay.diff(RESOURCE, 1, session.getMostRecentRevisionNumber());
  }

  private XmlResourceSession create(final String document, final String prefix) {
    return replay.create(
        ResourceConfiguration.newBuilder(RESOURCE).validTimePaths(prefix + "validFrom", prefix + "validTo").build(),
        RESOURCE, document);
  }

  private void assertReplays(final XmlResourceSession session, final String script) {
    try (XmlNodeReadOnlyTrx before = session.beginNodeReadOnlyTrx(1)) {
      for (final Matcher node = NODE.matcher(script); node.find();) {
        assertTrue(before.moveTo(Long.parseLong(node.group(2))), script);
      }
    }
    assertEquals(3, replay.run(RESOURCE, script), script);
    assertEquals(XmlDiffReplay.nodes(session, 2), XmlDiffReplay.nodes(session, 3));
  }

  /**
   * Each operation as its kind, its place and the node it names; {@code into} is as the first child.
   */
  private static List<String> operations(final String script) {
    final List<String> operations = new ArrayList<>();
    for (final Matcher operation = OPERATION.matcher(script); operation.find();) {
      String place = "";
      for (final Matcher node = NODE.matcher(operation.group(2)); node.find();) {
        place = (node.group(1) + " " + node.group(2)).strip();
        if (!operation.group(1).startsWith("insert")) {
          break;
        }
      }
      operations.add(operation.group(1).replace(" nodes", "").replace(" node", "") + " " + place);
    }
    return operations;
  }

  @ParameterizedTest(name = "example {0}")
  @CsvSource(delimiter = '|', textBlock = """
      16 | <crm>{c}</crm>   | 2 | 01 03 | true  | replace value of 5, replace value of 7, insert after 2
      17 | <crm>{c}</crm>   | 2 | 03 06 | true  | insert into 1, replace value of 4, replace value of 5, \
      replace value of 7, insert after 2
      19 | <crm>a{c}b</crm> | 3 | 03 06 | false | insert before 3, replace 3
      20 | <crm>a{c}b</crm> | 3 | - -   | false | replace value of 2, delete 3, delete 13
      """)
  void aSplitHasTheOperationsOfItsExample(final int example, final String document, final long record,
      final String portion, final boolean isUpdate, final String operations) {
    final XmlResourceSession session = create(document.replace("{c}", C1), "@");
    final String[] ends = portion.split(" ");
    final String script = script(session, record, ends[0], ends[1], isUpdate);
    assertEquals(operations, String.join(", ", operations(script)), script);
    assertReplays(session, script);
  }

  @Test
  void example18DeclaresNoNamespaceAgain() {
    final XmlResourceSession session = create("<crm xmlns:o='urn:o' xmlns:t='urn:t'>"
        + "<t:c validFrom='2026-01-01T00:00:00Z' t:k='1'><city>Berlin</city></t:c></crm>", "@");
    final String script = script(session, 4, "03", "-", true);
    final List<String> operations = operations(script);
    assertEquals(3, operations.size(), script);
    assertEquals("insert into 1", operations.getFirst());
    assertTrue(operations.get(1).matches("replace value of [56]"), script); // the parser orders the attributes
    assertEquals("replace value of 8", operations.getLast());
    assertReplays(session, script);
    try (XmlNodeReadOnlyTrx after = session.beginNodeReadOnlyTrx(2)) {
      for (final long piece : new long[] {9, 4}) {
        after.moveTo(piece);
        assertEquals(0, after.getNamespaceCount());
      }
    }
  }

  @ParameterizedTest
  @CsvSource({"01,03,true", "03,06,true", "06,-,true", "01,07,true", "-,-,true", "-,03,false", "03,06,false",
      "06,-,false", "-,-,false"})
  void aSplitWithBoundsInChildElementsReplays(final String from, final String to, final boolean isUpdate) {
    final XmlResourceSession session = create("<crm>a<c><validFrom>2026-01-01T00:00:00Z</validFrom>"
        + "<city>Berlin</city>x<validTo>2026-07-01T00:00:00Z</validTo></c>b<c/></crm>", "");
    assertReplays(session, script(session, 3, from, to, isUpdate));
  }

  @ParameterizedTest
  @CsvSource({"true", "false"})
  void aSplitThatAffectsNothingHasNoScript(final boolean isUpdate) {
    final XmlResourceSession session = create("<crm>" + C1 + "</crm>", "@");
    assertNull(script(session, 2, "07", "-", isUpdate));
  }
}
