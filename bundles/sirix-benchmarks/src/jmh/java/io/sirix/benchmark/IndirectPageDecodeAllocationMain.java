/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.benchmark;

import com.sun.management.ThreadMXBean;
import io.sirix.access.ResourceConfiguration;
import io.sirix.node.ByteArrayBytesIn;
import io.sirix.node.Bytes;
import io.sirix.node.BytesOut;
import io.sirix.page.IndirectPage;
import io.sirix.page.PageFragmentKeyImpl;
import io.sirix.page.PagePersister;
import io.sirix.page.PageReference;
import io.sirix.page.SerializationType;
import io.sirix.page.interfaces.Page;

import java.io.IOException;
import java.lang.management.ManagementFactory;

/**
 * Counts the bytes that decoding one stored indirect page allocates, for the pages of
 * {@link IndirectPageReadBenchmark}: 3, 600 and 1,024 references with checksums and 0, 2 or 31
 * older fragments each. It prints one line per page with the size of its image and the allocated
 * bytes of each of four windows of 2,000 decodes; the last window is the figure. A count, not a
 * timing: run it with {@code -XX:TieredStopAtLevel=1}, so that no compiler removes an allocation,
 * on each build whose stored form is compared. It uses only API that both forms have.
 */
public final class IndirectPageDecodeAllocationMain {

  private static final int DECODES = 2_000;

  private static volatile Page decoded;

  private IndirectPageDecodeAllocationMain() {}

  public static void main(final String[] args) throws IOException {
    final ThreadMXBean bean = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    final long thread = Thread.currentThread().threadId();
    final PagePersister persister = new PagePersister();
    final ResourceConfiguration config = new ResourceConfiguration.Builder("decode-allocation").build();
    final ByteArrayBytesIn[] inputs = new ByteArrayBytesIn[DECODES];
    for (final int references : new int[] {3, 600, 1024}) {
      for (final int fragments : new int[] {0, 2, 31}) {
        final byte[] image = image(persister, config, references, fragments);
        final StringBuilder line = new StringBuilder(96).append("decode references=")
                                                        .append(references)
                                                        .append(" fragments=")
                                                        .append(fragments)
                                                        .append(" image=")
                                                        .append(image.length)
                                                        .append(" allocated=");
        long bytes = 0;
        for (int window = 0; window < 4; window++) {
          // The inputs are made before the window, so the window holds the decode alone.
          for (int index = 0; index < DECODES; index++) {
            inputs[index] = new ByteArrayBytesIn(image);
          }
          final long before = bean.getThreadAllocatedBytes(thread);
          for (int index = 0; index < DECODES; index++) {
            decoded = persister.deserializePage(config, inputs[index], SerializationType.DATA);
          }
          bytes = bean.getThreadAllocatedBytes(thread) - before;
        }
        if (bytes % DECODES != 0) {
          throw new IllegalStateException("the last window is not a whole number of bytes per decode: " + bytes);
        }
        System.out.println(line.append(bytes / DECODES));
      }
    }
  }

  private static byte[] image(final PagePersister persister, final ResourceConfiguration config, final int references,
      final int fragments) throws IOException {
    final IndirectPage page = new IndirectPage();
    final long base = 1L << 32;
    for (int offset = 0; offset < references; offset++) {
      final long head = base + 4096L * (fragments + 1) * (offset + 1);
      final PageReference reference = page.getOrCreateReference(offset);
      reference.setKey(head);
      reference.setHash(0x9E3779B97F4A7C15L * (offset + 1));
      for (int fragment = 1; fragment <= fragments; fragment++) {
        reference.addPageFragment(new PageFragmentKeyImpl(100 - fragment, head - 4096L * fragment, 0, 0));
      }
    }
    final BytesOut<?> sink = Bytes.elasticHeapByteBuffer();
    persister.serializePage(config, sink, page, SerializationType.DATA);
    return sink.toByteArray();
  }
}
