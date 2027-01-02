/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.page.row.RowRecordFixture;
import io.sirix.page.row.ShapeAppender;
import io.sirix.page.row.ShapeTable;
import io.sirix.spec.Verifies;
import net.jqwik.api.Example;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.FutureTask;
import java.util.stream.LongStream;

/**
 * FMT-262: a page is decoded whatever the thread has decoded before. A thread keeps its buffers for the next page, so a buffer that is too
 * small shows only on a thread that has decoded none; each page gets one here.
 */
@Verifies("FMT-262")
final class RowPageDecoderRoomTest {

  private static void requireSameOnAnotherThread(final int pageKey, final List<RowRecordFixture> records) throws Exception {
    final KeyValueLeafPage page = RowPageFixture.page(pageKey, 1, records);
    try (page) {
      final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
      final byte[] image = RowPageRoundTrip.encode(page, shapes);
      final FutureTask<Void> decoded = new FutureTask<>(() -> new RowPageRoundTrip().requireSame(page, image, shapes.table()), null);
      Thread.ofPlatform().start(decoded);
      decoded.get();
    }
  }

  @Property(tries = 400)
  void aPageWithLabels(@ForAll final long seed) throws Exception {
    final Random random = new Random(seed);
    requireSameOnAnotherThread(7, RowPageFixture.randomWithLabels(random, 7, true));
  }

  /** In the page a text of fifteen digits takes half of its bytes. */
  @Example
  void aPageWithPackedTexts() throws Exception {
    final Random random = new Random(1);
    final List<byte[]> texts = new ArrayList<>();
    for (int row = 0; row < 500; row++) {
      texts.add(RowRecordFixture.text(Long.toString(random.nextLong(100_000_000_000_000L, 1_000_000_000_000_000L))));
    }
    requireSameOnAnotherThread(0, PackedColumnFixture.rows(PackedColumnFixture.TEXT, texts));
  }

  /** The image of its record has 10 bytes for the key of an attribute that is far away. */
  @Example
  void anElementWithAHundredAttributes() throws Exception {
    final long far = 1L << 60;
    requireSameOnAnotherThread(0, List.of(new RowRecordFixture(3, 1, new long[] {5_000, -1, -1, -1, -1}, 0, 0, 7, 1, -1, 1, null,
        new RowRecordFixture.Xml(-1, -1, new long[0], LongStream.range(far, far + 100).toArray()), 0, null)));
  }
}
