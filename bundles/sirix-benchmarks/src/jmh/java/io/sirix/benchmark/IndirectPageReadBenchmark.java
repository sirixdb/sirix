/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.benchmark;

import io.sirix.access.ResourceConfiguration;
import io.sirix.node.ByteArrayBytesIn;
import io.sirix.node.Bytes;
import io.sirix.node.BytesOut;
import io.sirix.page.IndirectPage;
import io.sirix.page.PagePersister;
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
 * Decoding one stored indirect page (kind 4), the work a cold read of a trie level does once the
 * page's bytes are in memory. It is the timed leg for changes to the kind-4 envelope or reference
 * decoding, such as the reserved reference-form flag of FMT-221.
 *
 * <p>
 * The three reference counts produce the three stored reference layouts: at most four references, a
 * bitmap of present references, and all references.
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

  private final PagePersister persister = new PagePersister();

  private ResourceConfiguration config;

  private byte[] image;

  @Setup(Level.Trial)
  public void setup() throws IOException {
    config = new ResourceConfiguration.Builder("indirect-page-read").build();
    final IndirectPage page = new IndirectPage();
    for (int offset = 0; offset < references; offset++) {
      page.getOrCreateReference(offset).setKey(4096L + 512L * offset);
    }
    final BytesOut<?> sink = Bytes.elasticHeapByteBuffer();
    persister.serializePage(config, sink, page, SerializationType.DATA);
    image = sink.toByteArray();
  }

  /** Decodes the stored image, as the page reader does for an indirect page it has fetched. */
  @Benchmark
  public Page decode() throws IOException {
    return persister.deserializePage(config, new ByteArrayBytesIn(image), SerializationType.DATA);
  }
}
