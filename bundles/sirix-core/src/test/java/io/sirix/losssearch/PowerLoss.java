/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.losssearch;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.stream.IntStream;
import java.util.stream.Stream;

/**
 * Builds the states in which a power loss may leave a store, from the record of everything its writer
 * did ({@code recorder.c} in the test resources).
 *
 * <p>
 * What a file held when it was last forced is there, and what was written with O_DSYNC. Of each later write all, nothing or some sectors
 * of 512 bytes are there, in any order. A new, renamed, removed or shortened file is there as soon as
 * anything was forced after it, which is what the journal of a file system does; of the later ones the
 * first few are there. The files of the model count as written at once.
 */
final class PowerLoss {

  private static final int SECTOR = 512;

  /** How the writes are treated that nobody had forced. */
  enum Lost {
    ALL, NONE, SOME, TORN, LAST
  }

  private record Step(char kind, String path, long offset, byte[] data) {
  }

  /** The bytes of a file and the steps that made them, by number of the step. */
  private static final class Content {
    private final List<Integer> steps = new ArrayList<>();
    private final byte[] before;
    private int forced = -1;

    private Content(final byte[] before) {
      this.before = before;
    }
  }

  private final Path root;
  private final List<Step> steps = new ArrayList<>();
  private final int created;

  /** What the last state was made of. */
  String last = "";

  /** What was on the disk when the writing began, by file, or empty when it began with nothing. */
  private final Map<String, byte[]> before = new TreeMap<>();
  private final List<String> directoriesBefore = new ArrayList<>();

  /**
   * @param base a copy of the store from when the writing began, or null. After a power loss all that is
   *        there has been read from the disk, so all of it stays.
   */
  PowerLoss(final Path root, final Path log, final Path base) throws IOException {
    this.root = root;
    if (base != null) {
      try (Stream<Path> paths = Files.walk(base)) {
        for (final Path path : paths.sorted().toList()) {
          final String name = root.resolve(base.relativize(path)).toString();
          if (Files.isDirectory(path)) {
            if (!path.equals(base)) {
              directoriesBefore.add(name);
            }
          } else {
            before.put(name, Files.readAllBytes(path));
          }
        }
      }
    }
    final ByteBuffer in = ByteBuffer.wrap(Files.readAllBytes(log)).order(ByteOrder.LITTLE_ENDIAN);
    int ready = base == null
        ? -1
        : 0;
    while (in.remaining() >= 21) {
      final char kind = (char) in.get();
      final byte[] path = new byte[in.getInt()];
      final long offset = in.getLong();
      final long length = in.getLong();
      if (in.remaining() < path.length + length) {
        break; // the writer was killed in the middle of a record
      }
      in.get(path);
      final byte[] data = new byte[(int) length];
      in.get(data);
      final String name = new String(path, StandardCharsets.UTF_8);
      if (ready < 0 && kind == 'C' && name.endsWith("/created")) {
        ready = steps.size();
      }
      steps.add(new Step(kind, name, offset, data));
    }
    if (ready < 0) {
      throw new IllegalStateException("the writer did not get to its first step");
    }
    created = ready;
  }

  private static boolean own(final String path) {
    return path.endsWith(".model") || path.endsWith(".next") || path.endsWith("/created");
  }

  /** Replaces the store by what a power loss at a random moment leaves of it. */
  void lose(final Random random) throws IOException {
    lose(random, created + 1 + random.nextInt(steps.size() - created));
  }

  /** The same right after a random one of the files that the writer makes when a call has returned. */
  void loseAfterACall(final Random random, final String prefix) throws IOException {
    final int[] returned = IntStream.range(created + 1, steps.size()).filter(i -> steps.get(i).kind == 'C'
        && Path.of(steps.get(i).path).getFileName().toString().startsWith(prefix) && own(steps.get(i).path)).toArray();
    if (returned.length == 0) {
      lose(random);
    } else {
      lose(random, returned[random.nextInt(returned.length)] + 1);
    }
  }

  private void lose(final Random random, final int end) throws IOException {
    final Lost lost = Lost.values()[random.nextInt(Lost.values().length)];
    final List<Integer> changes = new ArrayList<>();
    int lastForce = -1;
    for (int i = 0; i < end; i++) {
      final char kind = steps.get(i).kind;
      if (kind == 'F') {
        lastForce = i;
      } else if (kind != 'W' && kind != 'S') {
        changes.add(i);
      }
    }
    // The changes of names after the last force: the first few of them are there.
    final int force = lastForce;
    final List<Integer> open = changes.stream().filter(i -> i > force && !own(steps.get(i).path)).toList();
    final int there = lost == Lost.ALL
        ? 0
        : lost == Lost.NONE
            ? open.size()
            : random.nextInt(open.size() + 1);
    final boolean[] gone = new boolean[end];
    open.subList(there, open.size()).forEach(i -> gone[i] = true);

    // The names as they are then, each with the steps of the file it means.
    final Map<String, Content> kept = new TreeMap<>();
    final List<String> directories = new ArrayList<>();
    replay(end, gone, kept, directories);
    int unforced = 0;
    int dropped = 0;
    LossSearch.delete(root.resolve(store()));
    for (final String directory : directories) {
      Files.createDirectories(Path.of(directory));
    }
    for (final Map.Entry<String, Content> file : kept.entrySet()) {
      final Content content = file.getValue();
      byte[] bytes = content.before.clone();
      final int count = content.steps.size();
      for (int n = 0; n < count; n++) {
        final int i = content.steps.get(n);
        final Step step = steps.get(i);
        if (step.kind != 'W' && step.kind != 'S') {
          if (!gone[i]) {
            bytes = step.kind == 'T'
                ? Arrays.copyOf(bytes, (int) step.offset)
                : Arrays.copyOf(bytes, Math.max(bytes.length, (int) step.offset));
          }
          continue;
        }
        final boolean sure = i < content.forced || step.kind == 'S' && i < end - 1 || own(file.getKey());
        if (!sure) {
          unforced++;
        }
        final Lost how = sure || lost == Lost.NONE
            ? Lost.NONE
            : lost == Lost.LAST
                ? n == count - 1
                    ? Lost.TORN
                    : Lost.NONE
                : lost == Lost.SOME
                    ? random.nextBoolean()
                        ? Lost.NONE
                        : Lost.ALL
                    : lost;
        if (how == Lost.ALL) {
          dropped++;
          continue;
        }
        final int needed = Math.toIntExact(step.offset + step.data.length);
        if (bytes.length < needed) {
          bytes = Arrays.copyOf(bytes, needed);
        }
        if (how == Lost.NONE) {
          System.arraycopy(step.data, 0, bytes, (int) step.offset, step.data.length);
          continue;
        }
        dropped++;
        for (long at = step.offset; at < needed;) {
          final long next = Math.min(needed, (at / SECTOR + 1) * SECTOR);
          if (random.nextBoolean()) {
            System.arraycopy(step.data, (int) (at - step.offset), bytes, (int) at, (int) (next - at));
          }
          at = next;
        }
      }
      final Path path = Path.of(file.getKey());
      Files.createDirectories(path.getParent());
      Files.write(path, bytes);
    }
    final Step at = steps.get(end - 1);
    last = "after step " + end + " of " + steps.size() + " (" + at.kind + ' '
        + at.path.substring(at.path.lastIndexOf('/') + 1) + "), lost " + lost + ": " + dropped + " of " + unforced
        + " unforced writes, " + (open.size() - there) + " of " + open.size() + " changes of names";
  }

  private String store() {
    final String first = steps.get(created).path;
    return root.relativize(Path.of(first)).getName(0).toString();
  }

  /** A file gets another name, or every file below a directory that gets one. */
  private static void renamed(final Map<String, Content> names, final String from, final String to) {
    final Content file = names.remove(from);
    if (file != null) {
      names.put(to, file);
      return;
    }
    for (final String name : names.keySet().stream().filter(name -> name.startsWith(from + '/')).toList()) {
      names.put(to + name.substring(from.length()), names.remove(name));
    }
  }

  private void replay(final int end, final boolean[] gone, final Map<String, Content> names,
      final List<String> directories) {
    // A file keeps its content under every name; a write through a name that is not there any more
    // still reaches the file, so the contents follow the names of the writer.
    final Map<String, Content> running = new HashMap<>();
    before.forEach((name, bytes) -> {
      final Content content = new Content(bytes);
      running.put(name, content);
      names.put(name, content);
    });
    directories.addAll(directoriesBefore);
    for (int i = 0; i < end; i++) {
      final Step step = steps.get(i);
      switch (step.kind) {
        case 'F' -> {
          final Content content = running.get(step.path);
          if (content != null) {
            content.forced = i;
          }
        }
        case 'W', 'S', 'T', 'A' -> {
          final Content content = running.get(step.path);
          if (content != null) {
            content.steps.add(i);
          }
        }
        case 'C' -> {
          final Content content = new Content(new byte[0]);
          running.put(step.path, content);
          if (!gone[i]) {
            names.put(step.path, content);
          }
        }
        case 'R' -> {
          final String to = new String(step.data, StandardCharsets.UTF_8);
          renamed(running, step.path, to);
          if (!gone[i]) {
            renamed(names, step.path, to);
            directories.replaceAll(name -> name.equals(step.path) || name.startsWith(step.path + '/')
                ? to + name.substring(step.path.length())
                : name);
          }
        }
        case 'U' -> {
          running.remove(step.path);
          if (!gone[i]) {
            names.remove(step.path);
            directories.remove(step.path);
          }
        }
        default -> {
          if (!gone[i]) {
            directories.add(step.path);
          }
        }
      }
    }
  }
}
