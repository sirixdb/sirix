/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.losssearch;

import io.sirix.access.Databases;
import io.sirix.format.StoreFrames;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.stream.Stream;

/**
 * Turns one bit of a finished store, reads the whole store against the model, and turns the bit back.
 * Three of four places are in a page, each page kind with the same chance; the others are spread over
 * all kinds of places, header regions and the small files included.
 */
public final class BitFlips {

  private static final Map<Integer, String> KINDS = Map.ofEntries(Map.entry(1, "records"), Map.entry(2, "names"),
      Map.entry(3, "uber"), Map.entry(4, "indirect"), Map.entry(5, "revisionRoot"), Map.entry(6, "pathSummary"),
      Map.entry(8, "valueIndex"), Map.entry(9, "overflow"), Map.entry(10, "pathIndex"), Map.entry(11, "deweyId"),
      Map.entry(12, "hotLeaf"), Map.entry(13, "hotIndirect"), Map.entry(15, "vector"), Map.entry(16, "projection"),
      Map.entry(17, "validTime"), Map.entry(18, "temporalAggregate"), Map.entry(19, "changeLog"),
      Map.entry(21, "nodeHistory"));

  private record Range(Path file, long from, long to) {
  }

  private static final class Count {
    private int reported;
    private int unspecific;
    private int right;
    /** Of the right ones: the same place destroyed as a whole changes nothing either, so no read needs it. */
    private int unread;
    private int wrong;
  }

  /** A reading that found another answer than the right one. */
  public static final class WrongAnswer extends RuntimeException {
    private static final long serialVersionUID = 1L;

    public WrongAnswer(final String message) {
      super(message);
    }
  }

  /** What is read after each change; it throws when it finds a fault. */
  @FunctionalInterface
  public interface Reading {
    void read() throws IOException;
  }

  private final Map<String, List<Range>> places = new TreeMap<>();
  private final Map<String, Count> counts = new TreeMap<>();

  public BitFlips(final Path database) throws IOException {
    final List<Path> files;
    try (Stream<Path> walk = Files.walk(database)) {
      files = walk.filter(Files::isRegularFile).sorted().toList();
    }
    for (final Path file : files) {
      final String name = file.getFileName().toString();
      if (Files.size(file) == 0) {
        continue;
      }
      if (name.equals("sirix.data")) {
        final StoreFrames frames = new StoreFrames(file.getParent().getParent());
        for (int kind = 0; kind < 32; kind++) {
          for (final StoreFrames.Frame frame : frames.ofKind(kind)) {
            add("page " + KINDS.getOrDefault(kind, "kind " + kind), file, frame.offset(),
                frame.image() + (long) frame.length());
          }
        }
        add("data superblock", file, 0, 64);
        add("beacon 1", file, 4096, 8192);
        add("beacon 2", file, 8192, 12288);
      } else if (name.equals("sirix.revisions")) {
        final byte[] bytes = Files.readAllBytes(file);
        int end = bytes.length;
        while (end > 1 && bytes[end - 1] == 0) {
          end--;
        }
        add("revisions superblock", file, 0, 64);
        final int records = (end - 4096 + 31) / 32;
        for (int i = 0; i < records; i++) {
          // The beacons hold a copy of the last 16, from which the store repairs the file.
          add(i < records - 16
              ? "revision record"
              : "revision record with a copy", file, 4096 + 32L * i, Math.min(bytes.length, 4096 + 32L * (i + 1)));
        }
      } else if (!name.equals(".lock")) {
        add("file " + name.replaceAll("[0-9]+", "N"), file, 0, Files.size(file));
      }
    }
  }

  private void add(final String what, final Path file, final long from, final long to) {
    places.computeIfAbsent(what, _ -> new ArrayList<>()).add(new Range(file, from, to));
  }

  /** Changes {@code flips} bits, one after the other, and says what came of each. */
  public String run(final int flips, final Random random, final Reading reading) {
    final String only = System.getProperty("loss.flipKinds");
    final List<String> kinds =
        places.keySet().stream().filter(kind -> only == null || kind.matches(only)).toList();
    final List<String> pages = kinds.stream().filter(kind -> kind.startsWith("page")).toList();
    if (pages.isEmpty()) {
      return "flips=0";
    }
    for (int flip = 0; flip < flips; flip++) {
      final String kind = random.nextInt(4) > 0
          ? pages.get(random.nextInt(pages.size()))
          : kinds.get(random.nextInt(kinds.size()));
      final List<Range> ranges = places.get(kind);
      // The youngest pages of a kind are the ones that most reads need.
      final int youngest = Math.min(ranges.size(), Integer.getInteger("loss.flipYoungest", ranges.size()));
      final Range range = ranges.get(ranges.size() - 1 - random.nextInt(youngest));
      final long at = range.from + random.nextLong(range.to - range.from);
      final int bit = random.nextInt(8);
      final Count count = counts.computeIfAbsent(kind, _ -> new Count());
      final String where = "flip " + flip + ' ' + kind + ' ' + range.file.getFileName() + " byte " + at + " (+"
          + (at - range.from) + " of " + (range.to - range.from) + ") bit " + bit;
      final Thread watch = Thread.ofPlatform().daemon().start(() -> hang(where));
      turn(range.file, at, bit);
      try {
        Databases.clearGlobalCaches();
        reading.read();
        count.right++;
        if (unread(range, reading)) {
          count.unread++;
        } else {
          System.out.println("UNNOTICED " + where);
        }
      } catch (final Throwable e) {
        note(where, e, count);
      } finally {
        watch.interrupt();
        turn(range.file, at, bit);
      }
    }
    final StringBuilder text = new StringBuilder("flips=").append(flips);
    places.forEach((kind, ranges) -> text.append(' ').append(kind.replace(' ', '-')).append('=').append(ranges.size()));
    counts.forEach((kind, count) -> text.append(" [").append(kind).append(" reported=").append(count.reported)
        .append(" unspecific=").append(count.unspecific).append(" right=").append(count.right).append(" unread=")
        .append(count.unread).append(" wrong=").append(count.wrong).append(']'));
    return text.toString();
  }

  /** Whether the reading gives the same when all bytes of a place are others. */
  private static boolean unread(final Range range, final Reading reading) {
    final byte[] bytes = new byte[Math.toIntExact(range.to - range.from)];
    try (RandomAccessFile file = new RandomAccessFile(range.file.toFile(), "rw")) {
      file.seek(range.from);
      file.readFully(bytes);
      final byte[] others = new byte[bytes.length];
      for (int i = 0; i < bytes.length; i++) {
        others[i] = (byte) ~bytes[i];
      }
      file.seek(range.from);
      file.write(others);
      try {
        Databases.clearGlobalCaches();
        reading.read();
        return true;
      } catch (final Throwable _) {
        return false;
      } finally {
        file.seek(range.from);
        file.write(bytes);
      }
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private static void note(final String where, final Throwable thrown, final Count count) {
    Throwable cause = thrown;
    boolean wrong = false;
    boolean own = false;
    while (true) {
      wrong |= cause instanceof Checker.Wrong || cause instanceof WrongAnswer;
      own |= cause.getClass().getName().startsWith("io.sirix.") || cause instanceof UncheckedIOException
          || cause instanceof IOException;
      if (cause.getCause() == null) {
        break;
      }
      cause = cause.getCause();
    }
    final String line = cause + " at " + (cause.getStackTrace().length == 0
        ? "?"
        : cause.getStackTrace()[0]);
    final String brief = line.replace('\n', ' ').substring(0, Math.min(400, line.length()));
    if (wrong) {
      count.wrong++;
      System.out.println("SILENT " + where + ": " + brief);
    } else if (own) {
      count.reported++;
    } else {
      count.unspecific++;
      System.out.println("UNSPECIFIC " + where + ": " + brief);
    }
  }

  private static void hang(final String where) {
    try {
      Thread.sleep(90_000);
    } catch (final InterruptedException _) {
      return;
    }
    System.out.println("HANG " + where);
    Thread.getAllStackTraces().forEach((thread, trace) -> {
      if (thread.getName().equals("main")) {
        for (final StackTraceElement element : trace) {
          System.out.println("	at " + element);
        }
      }
    });
    System.out.flush();
    Runtime.getRuntime().halt(3);
  }

  private static void turn(final Path path, final long at, final int bit) {
    try (RandomAccessFile file = new RandomAccessFile(path.toFile(), "rw")) {
      file.seek(at);
      final int value = file.read();
      file.seek(at);
      file.write(value ^ 1 << bit);
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }
}
