/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.spec.Verifies;
import io.sirix.access.ResourceConfiguration;
import io.sirix.index.IndexType;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.node.json.StringNode;
import io.sirix.settings.Constants;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-314: which texts of a page the symbol table is made from. All that are not encoded: the records
 * which wait on the page to be written, those the caller has read back from overflow pages, and the
 * written ones, each once, until the bound is reached. The page stays as it is.
 */
@Verifies("TXN-314")
final class SymbolTableSamplesOfAPageTest {
  private static final long PAGE_KEY = 3L;
  private static final ResourceConfiguration CONFIG = new ResourceConfiguration.Builder("samples").build();

  private final KeyValueLeafPage page = new KeyValueLeafPage(PAGE_KEY, IndexType.DOCUMENT, CONFIG, 2, null, null, false);

  @AfterEach
  void closeThePage() {
    page.close();
  }

  @Test
  void waitingRecordsAreSampledWithoutAnyRecordReadBack() {
    page.setRecord(text(2, "waits", false));
    page.setRecord(text(9, "waits too", false));
    assertEquals(List.of("waits", "waits too"), samples(100, null));
  }

  @Test
  void recordsReadBackAreSampledOnAPageWithoutWaitingRecords() {
    assertEquals(List.of("long text"), samples(100, readBack(text(5, "long text", false))));
    assertTrue(page.getReferencesMap().isEmpty(), "the page took nothing over");
    assertEquals(List.of(), samples(100, null), "what was read back is not kept");
  }

  @Test
  void waitingWrittenAndReadBackRecordsAreEachSampledOnce() {
    page.setRecord(text(1, "written", false));
    page.materializePendingRecords(CONFIG);
    page.setRecord(text(7, "waits", false));
    // Slot 7 waits with a newer state than the one that was read back; slot 1 lies on the page.
    assertEquals(List.of("long text", "waits", "written"),
        samples(100, readBack(text(4, "long text", false), text(7, "older state", false))));
  }

  @Test
  void anEncodedTextAndAnEmptyOneAreNoSamples() {
    page.setRecord(text(1, "encoded", true));
    page.setRecord(text(2, "", false));
    page.setRecord(text(3, "text", false));
    assertEquals(List.of("text"), samples(100, readBack(text(4, "encoded too", true))));
  }

  @ParameterizedTest
  @ValueSource(ints = {0, 1, 2, 3, 4})
  void theBoundEndsTheSampling(final int cap) {
    page.setRecord(text(1, "written", false));
    page.materializePendingRecords(CONFIG);
    page.setRecord(text(2, "waits", false));
    assertEquals(List.of("waits", "read back", "written").subList(0, Math.min(cap, 3)),
        samples(cap, readBack(text(3, "read back", false))));
  }

  private List<String> samples(final int cap, final DataRecord[] readBack) {
    final List<byte[]> samples = new ArrayList<>();
    page.collectFsstStringSamples(samples, cap, readBack);
    return samples.stream().map(sample -> new String(sample, StandardCharsets.UTF_8)).toList();
  }

  private static DataRecord[] readBack(final StringNode... records) {
    final DataRecord[] bySlot = new DataRecord[Constants.NDP_NODE_COUNT];
    for (final StringNode record : records) {
      bySlot[(int) (record.getNodeKey() & Constants.NDP_NODE_COUNT - 1)] = record;
    }
    return bySlot;
  }

  private static StringNode text(final int slot, final String text, final boolean encoded) {
    return new StringNode((PAGE_KEY << Constants.NDP_NODE_COUNT_EXPONENT) + slot, 0L, 0, 0, 0L, 0L, 0L,
        text.getBytes(StandardCharsets.UTF_8), CONFIG.nodeHashFunction, (byte[]) null, encoded, null);
  }
}
