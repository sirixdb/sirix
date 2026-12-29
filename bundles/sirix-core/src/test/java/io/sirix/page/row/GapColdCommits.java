/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import com.sun.management.ThreadMXBean;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.cache.IndexLogKey;
import io.sirix.index.IndexType;
import io.sirix.node.Bytes;
import io.sirix.node.BytesOut;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.PageKind;
import io.sirix.page.PageLayout;
import io.sirix.page.PageReference;
import io.sirix.page.SerializationType;
import org.jspecify.annotations.Nullable;

import java.io.IOException;
import java.lang.foreign.MemorySegment;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Counts what a commit does to write the pages that {@link GapColdOpens} opens: the records of each are put into a new
 * page, and that is written with everything the product does for it, its choice of a form and its compression included.
 * Like {@link GapColdOpens} it is compiled against main and against the branch with row pages.
 *
 * <pre>
 * GapColdCommits callgrind|allocation &lt;database&gt; &lt;resource&gt; &lt;pages&gt; &lt;warmup&gt;
 * </pre>
 */
public final class GapColdCommits {

  private record Records(long page, int revision, List<byte[]> images, List<Integer> slots, List<Integer> kinds,
      Map<Long, PageReference> overflow) {}

  /** Writes a page in the row form; null to write it as the product does without a table of shapes. */
  private static @Nullable MethodHandle rows;

  private GapColdCommits() {}

  public static void main(final String[] args) throws Throwable {
    if (args.length != 5) {
      throw new IllegalArgumentException("callgrind|allocation <database> <resource> <pages> <warmup>");
    }
    if (Boolean.getBoolean("gap.rows")) {
      // Main has no such class.
      rows = MethodHandles.lookup()
                          .findStatic(Class.forName("io.sirix.page.GapRowWriter"), "write",
                              MethodType.methodType(void.class, ResourceConfiguration.class, BytesOut.class,
                                  KeyValueLeafPage.class));
    }
    final boolean callgrind = args[0].equals("callgrind");
    final Map<String, List<Records>> sorts = new LinkedHashMap<>();
    final ResourceConfiguration config;
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(Path.of(args[1]).toAbsolutePath());
        JsonResourceSession session = database.beginResourceSession(args[2])) {
      config = session.getResourceConfig();
      for (final String line : Files.readAllLines(Path.of(args[3]))) {
        final String[] part = line.split("\t");
        if (!part[0].equals("merge")) {
          sorts.computeIfAbsent(part[0], _ -> new ArrayList<>())
               .add(records(session, Integer.parseInt(part[1]), Long.parseLong(part[2]) >> 10));
        }
      }
      final BytesOut<?> sink = Bytes.elasticOffHeapByteBuffer(1 << 20);
      for (int round = 0; round < Integer.parseInt(args[4]); round++) {
        for (final List<Records> records : sorts.values()) {
          for (final Records page : records) {
            write(config, sink, page, null);
          }
        }
      }
      final ThreadMXBean thread = (ThreadMXBean) ManagementFactory.getThreadMXBean();
      for (final Map.Entry<String, List<Records>> sort : sorts.entrySet()) {
        long bytes = 0;
        final long[] allocated = {0};
        if (callgrind) {
          control("--instr=on");
          write(config, sink, sort.getValue().getFirst(), null);
          control("--zero");
          // A page is built outside of what is counted, so the counters stop for it.
          for (final Records page : sort.getValue()) {
            bytes += write(config, sink, page, null);
          }
          control("--dump=" + sort.getKey() + "-with-building/" + sort.getValue().size());
          for (final Records page : sort.getValue()) {
            build(config, page).close();
          }
          control("--dump=" + sort.getKey() + "-building/" + sort.getValue().size());
          control("--instr=off");
        } else {
          for (final Records page : sort.getValue()) {
            bytes += write(config, sink, page, () -> allocated[0] = thread.getCurrentThreadAllocatedBytes() - allocated[0]);
          }
          System.out.println("allocation " + sort.getKey() + ' ' + allocated[0] / sort.getValue().size());
        }
        System.out.println("bytes " + sort.getKey() + ' ' + bytes / sort.getValue().size());
      }
    }
    System.exit(0);
  }

  private static Records records(final JsonResourceSession session, final int revision, final long key) {
    final Records records = new Records(key, revision, new ArrayList<>(), new ArrayList<>(), new ArrayList<>(),
        new LinkedHashMap<>());
    try (JsonNodeReadOnlyTrx cursor = session.beginNodeReadOnlyTrx(revision)) {
      final StorageEngineReader reader = cursor.getStorageEngineReader();
      final KeyValueLeafPage page =
          (KeyValueLeafPage) reader.getRecordPage(new IndexLogKey(IndexType.DOCUMENT, key, -1, revision)).page();
      records.overflow.putAll(page.getReferencesMap());
      for (int slot = 0; slot < PageLayout.SLOT_COUNT; slot++) {
        final byte[] image = page.getSlotAsByteArray(slot);
        if (image != null) {
          records.images.add(image);
          records.slots.add(slot);
          records.kinds.add(page.getSlotNodeKindId(slot));
        }
      }
    }
    return records;
  }

  private static KeyValueLeafPage build(final ResourceConfiguration config, final Records records) {
    final KeyValueLeafPage page =
        new KeyValueLeafPage(records.page, IndexType.DOCUMENT, config, records.revision, null, null);
    records.overflow.forEach(page::setPageReference);
    for (int i = 0; i < records.images.size(); i++) {
      page.setSlotWithNodeKind(MemorySegment.ofArray(records.images.get(i)), records.slots.get(i), records.kinds.get(i));
    }
    return page;
  }

  @SuppressWarnings("rawtypes")
  private static long write(final ResourceConfiguration config, final BytesOut<?> sink, final Records records,
      final @Nullable Runnable around) throws Throwable {
    final KeyValueLeafPage page = build(config, records);
    try {
      sink.clear();
      if (around != null) {
        around.run();
      }
      if (rows == null) {
        PageKind.KEYVALUELEAFPAGE.serializePage(config, sink, page, SerializationType.DATA);
      } else {
        rows.invokeExact(config, (BytesOut) sink, page);
      }
      if (around != null) {
        around.run();
      }
      final MemorySegment stored = page.getCompressedSegment();
      return stored == null
          ? sink.writePosition()
          : stored.byteSize();
    } finally {
      page.close();
    }
  }

  private static void control(final String command) throws IOException, InterruptedException {
    final Process process =
        new ProcessBuilder("callgrind_control", command, Long.toString(ProcessHandle.current().pid())).inheritIO().start();
    if (!process.waitFor(2, TimeUnit.MINUTES) || process.exitValue() != 0) {
      process.destroyForcibly();
      throw new IllegalStateException("callgrind_control " + command + " failed");
    }
  }
}
