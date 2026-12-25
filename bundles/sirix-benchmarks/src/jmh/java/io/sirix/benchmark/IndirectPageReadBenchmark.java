/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.benchmark;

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
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;

import java.io.IOException;
import java.util.concurrent.TimeUnit;

/**
 * Decoding and encoding one stored indirect page (kind 4): the work a cold read of a trie level
 * does once the page's bytes are in memory, and the work a commit does for a parent it writes. It
 * is the timed leg for changes to the kind-4 envelope or to the stored form of references, such as
 * the reserved reference-form flag of FMT-221 and the compact reference block of FMT-228.
 *
 * <p>
 * The three reference counts produce the three stored reference layouts: at most four references, a
 * bitmap of present references, and all references. Every reference carries a checksum, as the
 * child of an indirect page does, and {@link #fragments} older fragments.
 * </p>
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@State(Scope.Thread)
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(value = 1,
    jvmArgs = {"--add-modules=jdk.incubator.vector", "--enable-preview", "--enable-native-access=ALL-UNNAMED"})
public class IndirectPageReadBenchmark {

  /**
   * References the page holds: 3 (four-reference layout), 600 (bitmap layout), 1024 (full layout).
   */
  @Param({"3", "600", "1024"})
  public int references;

  /**
   * Older fragments each reference lists: none, the two of a restore window of 3, the 31 of a restore
   * window of 32.
   */
  @Param({"0", "2", "31"})
  public int fragments;

  private final PagePersister persister = new PagePersister();

  private ResourceConfiguration config;

  private byte[] image;

  private IndirectPage page;

  private BytesOut<?> sink;

  @Setup(Level.Trial)
  public void setup() throws IOException {
    config = new ResourceConfiguration.Builder("indirect-page-read").build();
    page = new IndirectPage();
    // Frames of about 4,096 bytes, written oldest first: a head and behind it its older fragments,
    // each a few frames below the one before, in a file of some gigabytes.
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
    sink = Bytes.elasticHeapByteBuffer();
    persister.serializePage(config, sink, page, SerializationType.DATA);
    image = sink.toByteArray();
  }

  /** Decodes the stored image, as the page reader does for an indirect page it has fetched. */
  @Benchmark
  public Page decode() throws IOException {
    return persister.deserializePage(config, new ByteArrayBytesIn(image), SerializationType.DATA);
  }

  /** Encodes the page into a reused sink, as a commit does for an indirect page it writes. */
  @Benchmark
  public long encode() throws IOException {
    sink.clear();
    persister.serializePage(config, sink, page, SerializationType.DATA);
    return sink.writePosition();
  }
}
