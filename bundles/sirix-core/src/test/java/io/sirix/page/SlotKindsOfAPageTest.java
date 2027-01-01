/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.index.IndexType;
import io.sirix.node.Bytes;
import io.sirix.node.NodeKind;
import io.sirix.page.pax.ObjectKeyNameKeyRegion;
import io.sirix.page.pax.RegionTable;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.Constants;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.lang.foreign.MemorySegment;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * QRY-208: the kinds of the values of a page, from its stored bytes and from the page in memory.
 */
@Isolated("switches the form of the page bodies")
@Verifies("QRY-208")
final class SlotKindsOfAPageTest {

  private static final int SKETCH = RegionTable.maskOf(RegionTable.KIND_STRING_DICT_SKETCH);
  private static final int NAMES = RegionTable.maskOf(RegionTable.KIND_OBJECT_KEY_NAMEKEY);
  private static final int TEXT = 1;
  private static final int LATE = 2;

  /** An object and three members, so that each page has the same slots under the same names. */
  private static final int NODES_OF_A_RECORD = 4;
  private static final int RECORDS = 1_100;

  /** The keys whose member "late" is a number: the last ones of page 2. */
  private static final int FIRST_LATE_NUMBER = 3 * Constants.NDP_NODE_COUNT - 60;

  @TempDir
  Path directory;

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  @ParameterizedTest(name = "chunked={0}")
  @ValueSource(booleans = {false, true})
  @SlottedPages("a page of rows has no slot directory")
  @DisplayName("an image that ends anywhere gives the kinds of its own page or none")
  void anImageThatEndsAnywhereGivesItsOwnKindsOrNone(final boolean chunked) throws IOException {
    final byte[][] images = images(chunked);
    final byte[] pageBefore = images[0];
    final byte[] page = images[1];
    final PagePersister persister = new PagePersister();
    int known = 0;
    boolean headerIsThere = false;
    for (int length = 0; length <= Math.min(page.length, 4_000); length++) {
      persister.readSlotKinds(Bytes.wrapForRead(pageBefore));
      try {
        persister.readSlotKinds(Bytes.wrapForRead(Arrays.copyOf(page, length)));
      } catch (final RuntimeException e) {
        assertFalse(headerIsThere, length + " bytes raise " + e);
        continue;
      }
      headerIsThere = true;
      final RegionTable regions = regionsOfAPage();
      KeyValueLeafPage.noteValueKinds(regions);
      if (regions.knowsValueKinds()) {
        known++;
        assertTrue(regions.holdsOnlyTextOrNull(TEXT), length + " bytes");
        assertFalse(regions.holdsOnlyTextOrNull(LATE), length + " bytes");
      }
      regions.close();
    }
    assertTrue(known > 0, "a longer image gives them");

    persister.readSlotKinds(Bytes.wrapForRead(pageBefore));
    final RegionTable before = regionsOfAPage();
    KeyValueLeafPage.noteValueKinds(before);
    assertTrue(before.holdsOnlyTextOrNull(LATE), "control: the page before has texts only");
    before.close();
  }

  @Test
  @DisplayName("a page in memory gives the kind of each of its slots, and of nothing else")
  void aPageInMemoryGivesTheKindOfEachSlot() {
    final Random random = new Random(5);
    for (int run = 0; run < 20; run++) {
      final KeyValueLeafPage page = page();
      final byte[] expected = new byte[Constants.NDP_NODE_COUNT];
      int slots = 0;
      for (int slot = 0; slot < Constants.NDP_NODE_COUNT; slot++) {
        if (random.nextInt(20) < run) {
          final NodeKind kind = random.nextBoolean()
              ? NodeKind.OBJECT_NAMED_STRING
              : NodeKind.OBJECT_NAMED_NUMBER;
          page.setSlot(new byte[] {kind.getId(), 1, 2, 3}, slot);
          PageLayout.setDirEntry(page.getSlottedPage(), slot, PageLayout.getDirHeapOffset(page.getSlottedPage(), slot),
              PageLayout.getDirDataLength(page.getSlottedPage(), slot), kind.getId());
          page.markSlotForPreservation(slot);
          expected[slots++] = kind.getId();
        }
      }
      final byte[] directory = new byte[2 * Constants.NDP_NODE_COUNT];

      assertEquals(slots, page.slotKindsInto(directory));

      final byte[] kinds = new byte[Constants.NDP_NODE_COUNT];
      for (int i = 0; i < slots; i++) {
        kinds[i] = directory[2 * i + 1];
      }
      assertArrayEquals(expected, kinds);
      page.close();
    }
  }

  @Test
  @DisplayName("a page without a slot has no value that is no text, stored or in memory")
  void aPageWithoutASlotProvesEveryName() {
    final SlotKindsScratch kinds = SlotKindsScratch.get();
    final byte[] body = new byte[SirixLZ77Codec.maxEncodedSize(0)];
    final int bytes = SirixLZ77Codec.encode(MemorySegment.ofArray(new byte[0]), 0, 0, body, 0);
    kinds.read(Bytes.wrapForRead(body), bytes, 3, 0);
    assertKnowsWithoutAName(kinds);

    final KeyValueLeafPage page = page();
    kinds.read(page);
    assertKnowsWithoutAName(kinds);
    page.close();
  }

  private static void assertKnowsWithoutAName(final SlotKindsScratch kinds) {
    final RegionTable regions = new RegionTable();
    regions.set(RegionTable.KIND_OBJECT_KEY_NAMEKEY, ObjectKeyNameKeyRegion.encode(new int[0], new int[0], 0));
    kinds.noteIn(regions);
    assertTrue(regions.holdsOnlyTextOrNull(TEXT));
    regions.close();
  }

  @Test
  @DisplayName("a page with a value beside its slots has unknown kinds")
  void aPageWithAValueBesideItsSlotsHasUnknownKinds() {
    final KeyValueLeafPage page = page();
    page.setSlot(new byte[] {NodeKind.OBJECT_NAMED_STRING.getId(), 1}, 0);
    assertEquals(1, page.slotKindsInto(new byte[2 * Constants.NDP_NODE_COUNT]));
    final byte[] image = new byte[10];
    page.publishSideSlot(1, page.prepareSideSlot(NodeKind.OBJECT_NAMED_NUMBER.getId(), image, image.length));

    assertEquals(-1, page.slotKindsInto(new byte[2 * Constants.NDP_NODE_COUNT]));
    page.close();
  }

  @Test
  @DisplayName("the kinds are read once, and only for the summary of the texts")
  void theKindsAreReadOnceAndOnlyForTheSummary() {
    final KeyValueLeafPage page = page();
    final RegionTable regions = regionsOfAPage();

    assertFalse(page.readValueKinds(regions, NAMES));
    assertTrue(page.readValueKinds(regions, SKETCH));
    regions.noteValueKinds(new byte[2 * Constants.NDP_NODE_COUNT], 0);
    assertTrue(regions.knowsValueKinds());
    assertFalse(page.readValueKinds(regions, SKETCH));
    assertFalse(PagePersister.needsSlotKinds(NAMES), "another column costs no longer first read");
    assertTrue(PagePersister.needsSlotKinds(SKETCH | NAMES));
    regions.close();
    page.close();
  }

  private static KeyValueLeafPage page() {
    return new KeyValueLeafPage(1L, IndexType.DOCUMENT, ResourceConfiguration.newBuilder("r").build(), 1, null, null);
  }

  /** The members of a full page of the store, in slot order; the names are numbers of this test. */
  private static RegionTable regionsOfAPage() {
    final int[] names = new int[Constants.NDP_NODE_COUNT];
    final int[] slots = new int[names.length];
    int members = 0;
    for (int slot = 0; slot < Constants.NDP_NODE_COUNT; slot++) {
      final int member = memberOf(slot);
      if (member >= 0) {
        names[members] = member;
        slots[members++] = slot;
      }
    }
    final RegionTable regions = new RegionTable();
    regions.set(RegionTable.KIND_OBJECT_KEY_NAMEKEY, ObjectKeyNameKeyRegion.encode(names, slots, members));
    return regions;
  }

  /** The array has key 1, the first object key 2: -1 for an object, else the member from 0 on. */
  private static int memberOf(final int key) {
    return Math.floorMod(key - 2, NODES_OF_A_RECORD) - 1;
  }

  /** Pages 1 and 2 as they are stored. */
  private byte[][] images(final boolean chunked) throws IOException {
    final StringBuilder json = new StringBuilder("[");
    for (int record = 0; record < RECORDS; record++) {
      final int late = 2 + record * NODES_OF_A_RECORD + 1 + LATE;
      json.append(record == 0
          ? ""
          : ",")
          .append("{\"open\":")
          .append(record % 3 == 0
              ? "null"
              : "\"o\"")
          .append(",\"text\":\"t")
          .append(record % 7)
          .append("\",\"late\":")
          .append(late >= FIRST_LATE_NUMBER && late < 3 * Constants.NDP_NODE_COUNT
              ? "7"
              : "\"l\"")
          .append('}');
    }
    final Path path = directory.resolve("database");
    final boolean previous = ChunkedBodyConfig.setEnabledForTesting(chunked);
    try {
      Databases.createJsonDatabase(new DatabaseConfiguration(path));
      try (final var database = Databases.openJsonDatabase(path)) {
        database.createResource(ResourceConfiguration.newBuilder("r").build());
        try (final var session = database.beginResourceSession("r"); final var wtx = session.beginNodeTrx()) {
          wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json.append(']').toString()),
              JsonNodeTrx.Commit.NO);
          wtx.commit();
        }
        try (final var session = database.beginResourceSession("r");
            final var rtx = session.beginNodeReadOnlyTrx();
            final FileChannel file =
                FileChannel.open(path.resolve("resources").resolve("r").resolve("data").resolve("sirix.data"))) {
          final byte[][] images = new byte[2][];
          for (int page = 1; page <= images.length; page++) {
            final long position =
                rtx.getStorageEngineReader().getLeafPageReference(page, -1, IndexType.DOCUMENT).getKey();
            final ByteBuffer length = ByteBuffer.allocate(Integer.BYTES).order(ByteOrder.LITTLE_ENDIAN);
            file.read(length, position);
            final ByteBuffer image = ByteBuffer.allocate(length.getInt(0));
            file.read(image, position + Integer.BYTES);
            images[page - 1] = image.array();
          }
          return images;
        }
      }
    } finally {
      ChunkedBodyConfig.setEnabledForTesting(previous);
    }
  }
}
