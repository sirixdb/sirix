/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.benchmark;

import io.sirix.access.ResourceConfiguration;
import io.sirix.index.IndexType;
import io.sirix.node.Bytes;
import io.sirix.node.BytesOut;
import io.sirix.node.MemorySegmentBytesIn;
import io.sirix.node.RevisionReferencesNode;
import io.sirix.page.KeyValueLeafPage;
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
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;

import java.io.IOException;
import java.lang.foreign.MemorySegment;
import java.util.Random;
import java.util.concurrent.TimeUnit;

/**
 * One page of the node-history index written and read, without the store around it. A commit writes
 * many other pages too, so a change of the history page alone shows here first. Only API that both
 * forms of the page have.
 */
@BenchmarkMode(Mode.SingleShotTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Warmup(iterations = 3_000)
@Measurement(iterations = 3_000)
@Fork(value = 1,
    jvmArgs = {"--add-modules=jdk.incubator.vector", "--enable-preview", "--enable-native-access=ALL-UNNAMED"})
public class NodeHistoryPageBenchmark {

  private static final int SLOTS = 1_024;

  private static final int REVISION = 100;

  /** What the slots of a page say. */
  enum Content {
    /** A fragment: 20 nodes, each with its own list. */
    FRAGMENT {
      @Override
      int[] history(final int slot, final Random random) {
        return slot % 51 == 0
            ? new int[] {1, 2 + slot % 40, 90}
            : null;
      }
    },
    /** About 30 runs of five lists. */
    RUNS {
      @Override
      int[] history(final int slot, final Random random) {
        return LISTS[slot / 33 % LISTS.length];
      }
    },
    /** Neighbours never have the same list: the most runs with the fewest lists. */
    ALTERNATING {
      @Override
      int[] history(final int slot, final Random random) {
        return LISTS[slot & 1];
      }
    },
    /** Every node has a list of its own, of three revisions. */
    DISTINCT {
      @Override
      int[] history(final int slot, final Random random) {
        final int first = 1 + random.nextInt(30);
        final int second = first + 1 + random.nextInt(30);
        return new int[] {first, second, second + 1 + slot};
      }
    },
    /** Five nodes with 40 revisions among nodes with one. */
    LONG_LISTS {
      @Override
      int[] history(final int slot, final Random random) {
        if (slot % 200 != 0) {
          return LISTS[0];
        }
        final int[] revisions = new int[40];
        for (int i = 0; i < revisions.length; i++) {
          revisions[i] = 1 + 2 * i;
        }
        return revisions;
      }
    },
    /** Every node has a list of its own, of 32 revisions: the most bytes against main's page. */
    LONG_DISTINCT {
      @Override
      int[] history(final int slot, final Random random) {
        final int[] revisions = new int[32];
        revisions[0] = 1 + random.nextInt(8);
        for (int i = 1; i < revisions.length; i++) {
          revisions[i] = revisions[i - 1] + 1 + random.nextInt(3);
        }
        return revisions;
      }
    };

    private static final int[][] LISTS = {{1}, {1, 3}, {1, 3, 9}, {5}, {1, 12}};

    abstract int[] history(int slot, Random random);
  }

  /** The page's configuration and its written image. */
  @State(Scope.Benchmark)
  public static class Written {

    @Param({"FRAGMENT", "RUNS", "ALTERNATING", "DISTINCT", "LONG_LISTS", "LONG_DISTINCT"})
    public String content;

    final ResourceConfiguration config = ResourceConfiguration.newBuilder("history").build();

    final PagePersister persister = new PagePersister();

    byte[] image;

    @Setup(Level.Trial)
    public void write() throws IOException {
      BenchLogging.silenceRootLogger();
      final KeyValueLeafPage page = page();
      try (BytesOut<?> sink = Bytes.elasticOffHeapByteBuffer()) {
        persister.serializePage(config, sink, page, SerializationType.DATA);
        image = sink.toByteArray();
      } finally {
        page.close();
      }
    }

    KeyValueLeafPage page() {
      final KeyValueLeafPage page =
          new KeyValueLeafPage(1, IndexType.RECORD_TO_REVISIONS, config, REVISION, null, null, false);
      final Random random = new Random(7);
      for (int slot = 0; slot < SLOTS; slot++) {
        final int[] history = Content.valueOf(content).history(slot, random);
        if (history != null) {
          page.setRecord(new RevisionReferencesNode(SLOTS + slot, history.clone()));
        }
      }
      return page;
    }
  }

  /** A page under modification and the sink it is written to, new for every invocation. */
  @State(Scope.Benchmark)
  public static class Working {

    KeyValueLeafPage page;

    BytesOut<?> sink;

    @Setup(Level.Invocation)
    public void fill(final Written written) {
      page = written.page();
      sink = Bytes.elasticOffHeapByteBuffer();
    }

    @TearDown(Level.Invocation)
    public void release() {
      page.close();
      sink.close();
    }
  }

  /** Write a page as a commit does. */
  @Benchmark
  public long encodePage(final Written written, final Working working) throws IOException {
    written.persister.serializePage(written.config, working.sink, working.page, SerializationType.DATA);
    return working.sink.writePosition();
  }

  /** Read a page as a reader that misses its cache does, without the file. */
  @Benchmark
  public int decodePage(final Written written) throws IOException {
    final Page page = written.persister.deserializePage(written.config,
        new MemorySegmentBytesIn(MemorySegment.ofArray(written.image)), SerializationType.DATA);
    final int entries = ((KeyValueLeafPage) page).populatedSlotCount();
    ((KeyValueLeafPage) page).close();
    return entries;
  }
}
