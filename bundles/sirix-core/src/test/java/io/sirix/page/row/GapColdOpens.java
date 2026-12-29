/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import com.sun.management.ThreadMXBean;
import io.sirix.access.Databases;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexType;
import io.sirix.node.NodeKind;
import io.sirix.page.PageReference;
import io.sirix.page.interfaces.PageFragmentKey;

import org.jspecify.annotations.Nullable;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

/**
 * Counts the whole cold opening of a document page: the caches are empty, all its fragments are read from the file,
 * checked, decoded and joined, and the first text of the page is returned.
 *
 * <pre>
 * GapColdOpens select &lt;database&gt; &lt;resource&gt; &lt;new file with the pages&gt;
 * GapColdOpens places &lt;database&gt; &lt;resource&gt; &lt;pages&gt; &lt;new file with the places of their fragments&gt;
 * GapColdOpens small &lt;database&gt; &lt;resource&gt; &lt;pages&gt; &lt;warmup&gt; &lt;batches&gt;
 * GapColdOpens callgrind|allocation &lt;database&gt; &lt;resource&gt; &lt;pages&gt; &lt;warmup&gt; &lt;batches&gt;
 * </pre>
 *
 * It uses nothing that main does not have, so it is compiled against main and against the branch with row pages, and
 * reads the same records from both stores. Three sorts of pages are counted: <i>load</i>, one fragment, read in the
 * first revision; <i>small</i>, the only fragment of a page that a small commit began; <i>merge</i>, three fragments.
 */
public final class GapColdOpens {

  private static final int PAGE = 1_024;
  private static final int MOST_PAGES = 160;
  private static final int SMALL_RECORDS = 320;
  private static final int FRAGMENTS = 3;

  private record Opened(String sort, int revision, long key) {}

  private GapColdOpens() {}

  public static void main(final String[] args) throws Exception {
    if (args.length < 4) {
      throw new IllegalArgumentException("select|places|callgrind|allocation <database> <resource> <pages> ...");
    }
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(Path.of(args[1]).toAbsolutePath());
        JsonResourceSession session = database.beginResourceSession(args[2])) {
      switch (args[0]) {
        case "select" -> Files.write(Path.of(args[3]), select(session));
        case "places" -> places(session, read(Path.of(args[3])), Path.of(args[1]), Path.of(args[4]));
        case "small" -> countSmall(session, read(Path.of(args[3])), Integer.parseInt(args[4]), Integer.parseInt(args[5]));
        case "callgrind", "allocation" -> count(session, read(Path.of(args[3])), args[0].equals("callgrind"),
            Integer.parseInt(args[4]), Integer.parseInt(args[5]));
        default -> throw new IllegalArgumentException("unknown mode " + args[0]);
      }
    }
    System.exit(0);
  }

  private static List<Opened> read(final Path file) throws IOException {
    try (Stream<String> lines = Files.lines(file)) {
      return lines.map(line -> line.split("\t"))
                  .map(part -> new Opened(part[0], Integer.parseInt(part[1]), Long.parseLong(part[2])))
                  .toList();
    }
  }

  private static PageReference reference(final JsonNodeReadOnlyTrx cursor, final long key) {
    final PageReference reference =
        cursor.getStorageEngineReader().getLeafPageReference(key / PAGE, -1, IndexType.DOCUMENT);
    if (reference == null) {
      throw new IllegalStateException("no page for " + key);
    }
    return reference;
  }

  /** The first text of a page, or -1. */
  private static long firstText(final JsonNodeReadOnlyTrx cursor, final long page) {
    for (long key = page * PAGE; key < (page + 1) * PAGE && key <= cursor.getMaxNodeKey(); key++) {
      if (cursor.moveTo(key) && cursor.getKind() == NodeKind.OBJECT_NAMED_STRING) {
        return key;
      }
    }
    return -1;
  }

  private static List<String> select(final JsonResourceSession session) {
    final List<Opened> load = new ArrayList<>();
    final List<Opened> small = new ArrayList<>();
    final List<Opened> merge = new ArrayList<>();
    final int last = session.getMostRecentRevisionNumber();
    try (JsonNodeReadOnlyTrx first = session.beginNodeReadOnlyTrx(1)) {
      for (long page = 1; page < first.getMaxNodeKey() / PAGE; page++) {
        final long text = firstText(first, page);
        if (text >= 0 && reference(first, text).getPageFragments().isEmpty()) {
          load.add(new Opened("load", 1, text));
        }
      }
    }
    try (JsonNodeReadOnlyTrx cursor = session.beginNodeReadOnlyTrx()) {
      for (long page = 1; page < cursor.getMaxNodeKey() / PAGE; page++) {
        if (reference(cursor, page * PAGE).getPageFragments().size() == FRAGMENTS - 1) {
          final long text = firstText(cursor, page);
          if (text >= 0) {
            merge.add(new Opened("merge", last, text));
          }
        }
      }
    }
    for (int revision = 2; revision <= last; revision++) {
      try (JsonNodeReadOnlyTrx cursor = session.beginNodeReadOnlyTrx(revision)) {
        final long end = cursor.getMaxNodeKey();
        final long page = end / PAGE;
        if (end % PAGE < SMALL_RECORDS && reference(cursor, end).getPageFragments().isEmpty()) {
          final long text = firstText(cursor, page);
          if (text >= 0) {
            small.add(new Opened("small", revision, text));
          }
        }
      }
    }
    final List<String> lines = new ArrayList<>();
    for (final List<Opened> sort : List.of(load, small, merge)) {
      Collections.shuffle(sort, new Random(20_261_229));
      for (final Opened page : sort.subList(0, Math.min(MOST_PAGES, sort.size()))) {
        lines.add(page.sort + '\t' + page.revision + '\t' + page.key);
      }
    }
    return lines;
  }

  /** The place and the length of each fragment image, newest first. */
  private static void places(final JsonResourceSession session, final List<Opened> pages, final Path database,
      final Path target) throws IOException {
    final Path data;
    try (Stream<Path> files = Files.walk(database)) {
      data = files.filter(file -> file.getFileName().toString().equals("sirix.data")).findFirst().orElseThrow();
    }
    final List<String> lines = new ArrayList<>();
    try (RandomAccessFile file = new RandomAccessFile(data.toFile(), "r")) {
      for (final Opened page : pages) {
        try (JsonNodeReadOnlyTrx cursor = session.beginNodeReadOnlyTrx(page.revision)) {
          final PageReference reference = reference(cursor, page.key);
          final StringBuilder line = new StringBuilder(page.sort);
          place(line, file, reference.getKey());
          for (final PageFragmentKey older : reference.getPageFragments()) {
            place(line, file, older.key());
          }
          lines.add(line.toString());
        }
      }
    }
    Files.write(target, lines);
  }

  private static void place(final StringBuilder line, final RandomAccessFile file, final long key) throws IOException {
    file.seek(key);
    line.append('\t').append(key + Integer.BYTES).append('\t').append(Integer.reverseBytes(file.readInt()));
  }

  private static long open(final JsonResourceSession session, final List<Opened> pages, final boolean value) {
    Databases.clearGlobalCaches();
    long sum = 0;
    JsonNodeReadOnlyTrx cursor = null;
    try {
      int revision = -1;
      for (final Opened page : pages) {
        if (cursor == null || page.revision != revision) {
          if (cursor != null) {
            cursor.close();
          }
          revision = page.revision;
          cursor = session.beginNodeReadOnlyTrx(revision);
        }
        if (value) {
          if (!cursor.moveTo(page.key)) {
            throw new IllegalStateException("no record " + page.key);
          }
          sum += cursor.getValue().length();
        } else {
          sum += reference(cursor, page.key).getKey();
        }
      }
    } finally {
      if (cursor != null) {
        cursor.close();
      }
    }
    return sum;
  }

  private static void count(final JsonResourceSession session, final List<Opened> all, final boolean callgrind,
      final int warmup, final int batches) throws IOException, InterruptedException {
    final Map<String, List<Opened>> sorts = new LinkedHashMap<>();
    all.forEach(page -> sorts.computeIfAbsent(page.sort, _ -> new ArrayList<>()).add(page));
    long sum = 0;
    for (int round = 0; round < warmup; round++) {
      for (final List<Opened> pages : sorts.values()) {
        sum += open(session, pages, false);
        sum += open(session, pages, true);
      }
    }
    if (callgrind) {
      // The first round with instrumentation also pays for starting the control process.
      control("--instr=on");
      sum += open(session, all.subList(0, 1), true);
      control("--dump=settle");
      control("--instr=off");
    }
    final ThreadMXBean thread = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    for (final Map.Entry<String, List<Opened>> sort : sorts.entrySet()) {
      for (final boolean value : new boolean[] {false, true}) {
        final String name = sort.getKey() + (value
            ? "/opened/"
            : "/way/") + batches * sort.getValue().size();
        sum += open(session, sort.getValue(), value);
        if (callgrind) {
          System.gc();
          control("--instr=on");
          sum += open(session, sort.getValue(), value);
          control("--zero");
        }
        final long before = thread.getCurrentThreadAllocatedBytes();
        for (int batch = 0; batch < batches; batch++) {
          sum += open(session, sort.getValue(), value);
        }
        if (callgrind) {
          control("--dump=" + name);
          control("--instr=off");
        } else {
          System.out.println("allocation " + name + ' '
              + (thread.getCurrentThreadAllocatedBytes() - before) / (batches * sort.getValue().size()));
        }
      }
    }
    System.out.println("sum " + sum);
  }

  /**
   * The small pages again. Each is in a revision of its own, and to begin reading one costs a hundred times the page, so
   * here all of them are begun and every reference is found before the counting starts.
   */
  private static void countSmall(final JsonResourceSession session, final List<Opened> all, final int warmup,
      final int batches) throws IOException, InterruptedException {
    final List<Opened> pages = all.stream().filter(page -> page.sort.equals("small")).toList();
    final Opened other = all.getFirst();
    long sum = 0;
    for (int round = 0; round < warmup; round++) {
      sum += openFound(session, pages, other, false, null);
      sum += openFound(session, pages, other, true, null);
    }
    for (final boolean value : new boolean[] {false, true}) {
      for (int batch = 0; batch < batches; batch++) {
        sum += openFound(session, pages, other, value, "small/" + (value
            ? "opened/"
            : "way/") + pages.size());
      }
    }
    System.out.println("sum " + sum);
  }

  private static long openFound(final JsonResourceSession session, final List<Opened> pages, final Opened other,
      final boolean value, final @Nullable String dump) throws IOException, InterruptedException {
    Databases.clearGlobalCaches();
    final List<JsonNodeReadOnlyTrx> cursors = new ArrayList<>();
    long sum = 0;
    try (JsonNodeReadOnlyTrx first = session.beginNodeReadOnlyTrx(other.revision)) {
      for (final Opened page : pages) {
        final JsonNodeReadOnlyTrx cursor = session.beginNodeReadOnlyTrx(page.revision);
        cursors.add(cursor);
        sum += reference(cursor, page.key).getKey();
      }
      sum += reference(first, other.key).getKey();
      if (dump != null) {
        control("--instr=on");
      }
      // A page that is not counted fills the simulated caches with the code.
      first.moveTo(other.key);
      sum += first.getValue().length();
      if (dump != null) {
        control("--zero");
      }
      for (int i = 0; i < pages.size(); i++) {
        final JsonNodeReadOnlyTrx cursor = cursors.get(i);
        final long key = pages.get(i).key;
        if (!value) {
          sum += reference(cursor, key).getKey();
        } else if (cursor.moveTo(key)) {
          sum += cursor.getValue().length();
        } else {
          throw new IllegalStateException("no record " + key);
        }
      }
      if (dump != null) {
        control("--dump=" + dump);
        control("--instr=off");
      }
    } finally {
      cursors.forEach(JsonNodeReadOnlyTrx::close);
    }
    return sum;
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
