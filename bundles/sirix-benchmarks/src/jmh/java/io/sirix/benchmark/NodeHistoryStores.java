/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.benchmark;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.io.StorageType;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.VersioningType;
import it.unimi.dsi.fastutil.ints.IntOpenHashSet;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Arrays;
import java.util.Comparator;
import java.util.Random;
import java.util.function.LongPredicate;
import java.util.stream.Stream;

/**
 * The stores behind the node-history measurements. Each is a JSON array with one shape of node
 * history. The same calls with the same seed build it with either form of the history pages, so two
 * builds of this source hold the same nodes and the same histories.
 */
final class NodeHistoryStores {

  static final String RESOURCE = "resource";

  private static final String READY = ".ready";

  /** The history that the nodes of a store have. */
  enum Shape {
    /**
     * Meter readings as records of four fields. Each of 40 commits corrects 20 readings, rewrites the
     * same five and appends ten: few runs per page, and some lists longer than ten revisions.
     */
    READINGS {
      @Override
      String json(final int size) {
        final StringBuilder json = new StringBuilder(size * 72).append('[');
        for (int id = 0; id < size; id++) {
          json.append(id == 0
              ? ""
              : ",").append(reading(id));
        }
        return json.append(']').toString();
      }

      @Override
      void change(final JsonNodeTrx wtx, final long first, final int size, final Random random) {
        final IntOpenHashSet corrected = new IntOpenHashSet();
        for (int commit = 0; commit < 40; commit++) {
          // No reading twice in one commit: main then lists the revision twice (VER-207).
          corrected.clear();
          for (int i = 0; i < 25; i++) {
            int reading = i < 5
                ? i
                : random.nextInt(size);
            while (!corrected.add(reading)) {
              reading = random.nextInt(size);
            }
            // An object and its four fields have consecutive keys.
            setNumber(wtx, first + reading * 5L + VALUE_FIELD, random.nextInt(100_000));
          }
          for (int i = 0; i < 10; i++) {
            moveToArray(wtx);
            wtx.insertSubtreeAsLastChild(JsonShredder.createStringReader(reading(size + commit * 10 + i)),
                JsonNodeTrx.Commit.NO);
          }
          wtx.commit();
        }
      }
    },

    /** Every second number was changed once: neighbours never share a list, the runs' worst case. */
    ALTERNATING {
      @Override
      void change(final JsonNodeTrx wtx, final long first, final int size, final Random random) {
        update(wtx, first, size, key -> (key & 1) == 0, random);
      }
    },

    /** Each of 12 commits changes a random third: about 900 different lists in every page. */
    MIXED {
      @Override
      void change(final JsonNodeTrx wtx, final long first, final int size, final Random random) {
        for (int commit = 0; commit < 12; commit++) {
          update(wtx, first, size, key -> random.nextInt(3) == 0, random);
        }
      }
    },

    /** Five numbers in every page change in each of 40 commits: lists longer than ten revisions. */
    COUNTERS {
      @Override
      void change(final JsonNodeTrx wtx, final long first, final int size, final Random random) {
        for (int commit = 0; commit < 40; commit++) {
          update(wtx, first, size, key -> key % 200 == 0, random);
        }
      }
    },

    /**
     * Each of 64 commits changes a random half: every node has a list of its own with about 32
     * revisions, and a lookup touches the most lines of a page. It has an eighth of the members,
     * because every commit writes each of its history pages with every list.
     */
    HISTORIES {
      @Override
      int members(final int size) {
        return Math.max(size / 8, 2_048);
      }

      @Override
      void change(final JsonNodeTrx wtx, final long first, final int size, final Random random) {
        for (int commit = 0; commit < 64; commit++) {
          update(wtx, first, size, key -> random.nextBoolean(), random);
        }
      }
    },

    /**
     * Every fifth number joins a group in one of the first 100 commits, and from then on changes with
     * the whole group, in 400 of 1,000 commits at irregular distances. The lists differ in their
     * beginnings only: main's compression finds the common ends, a list that is packed for itself does
     * not. It has few members, because every commit writes all lists of the group.
     */
    SHARED {
      @Override
      int members(final int size) {
        return Math.max(size / 32, 2_048);
      }

      @Override
      void change(final JsonNodeTrx wtx, final long first, final int size, final Random random) {
        for (int commit = 0; commit < 1_000; commit++) {
          if (random.nextInt(5) < 2) {
            final int now = commit;
            update(wtx, first, size, key -> (key - first) % GROUP == 0 && (key - first) / GROUP * 37 % 100 <= now,
                random);
          } else {
            setNumber(wtx, first + 1, commit);
            wtx.commit();
          }
        }
      }

      @Override
      long numberKey(final long first, final int size, final long index) {
        return first + Math.floorMod(index * SPREAD, size / GROUP) * (long) GROUP;
      }
    },

    /**
     * Every number changes in bursts of its own: again 1 to 3 commits after a change or, after one in
     * nine, up to 90. After 1,000 commits it has some 140 revisions. The wide gaps are stored apart
     * from the narrow ones, and putting them back is what a read of a list spends most on.
     */
    BURSTS {
      @Override
      int members(final int size) {
        return Math.max(size / 32, 2_048);
      }

      @Override
      void change(final JsonNodeTrx wtx, final long first, final int size, final Random random) {
        final int[] next = new int[size];
        Arrays.setAll(next, member -> random.nextInt(90));
        for (int commit = 0; commit < 1_000; commit++) {
          final int now = commit;
          update(wtx, first, size, key -> {
            final int member = (int) (key - first);
            if (next[member] != now) {
              return false;
            }
            next[member] += 1 + random.nextInt(random.nextInt(9) == 0
                ? 90
                : 3);
            return true;
          }, random);
        }
      }
    };

    private static final long SPREAD = 0x9E37_79B9L;

    /** One of so many members of {@link #SHARED} is in the group. */
    private static final int GROUP = 5;

    /** The members of this store's array in a run with {@code size} members per store. */
    int members(final int size) {
      return size;
    }

    /** The document as it is loaded. */
    String json(final int size) {
      final StringBuilder json = new StringBuilder(size * 7).append('[');
      for (int id = 0; id < size; id++) {
        json.append(id == 0
            ? ""
            : ",").append(id);
      }
      return json.append(']').toString();
    }

    /** The commits after the load; {@code first} is the key of the array's first member. */
    abstract void change(JsonNodeTrx wtx, long first, int size, Random random);

    /** The key of a number that every revision holds, for any {@code index}. */
    long numberKey(final long first, final int size, final long index) {
      final long number = Math.floorMod(index * SPREAD, size);
      return this == READINGS
          ? first + number * 5 + VALUE_FIELD
          : first + number;
    }
  }

  /** The field {@code value} of a reading, counted from its object. */
  private static final int VALUE_FIELD = 3;

  private NodeHistoryStores() {}

  private static String reading(final int id) {
    return "{\"id\":" + id + ",\"at\":\"2026-03-0" + (1 + id % 9) + "T0" + id % 10 + ":1" + id % 7 + ":00Z\",\"value\":"
        + id % 9973 + ",\"ok\":" + (id % 50 != 0) + '}';
  }

  private static void update(final JsonNodeTrx wtx, final long first, final int size, final LongPredicate chosen,
      final Random random) {
    for (long key = first; key < first + size; key++) {
      if (chosen.test(key)) {
        setNumber(wtx, key, random.nextInt(100_000));
      }
    }
    wtx.commit();
  }

  static void setNumber(final JsonNodeTrx wtx, final long key, final int value) {
    if (!wtx.moveTo(key) || !wtx.isNumberValue()) {
      throw new IllegalStateException("node " + key + " is no number");
    }
    wtx.setNumberValue(value);
  }

  static void moveToArray(final JsonNodeReadOnlyTrx trx) {
    trx.moveToDocumentRoot();
    if (!trx.moveToFirstChild()) {
      throw new IllegalStateException("the document is empty");
    }
  }

  static long firstMember(final JsonNodeReadOnlyTrx trx) {
    moveToArray(trx);
    if (!trx.moveToFirstChild()) {
      throw new IllegalStateException("the array is empty");
    }
    return trx.getNodeKey();
  }

  /** Create a resource without content. */
  static void create(final Path path, final VersioningType versioning) {
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      // The storage is named because its default differs between platforms.
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                   .storeNodeHistory(true)
                                                   .versioningApproach(versioning)
                                                   .storageType(StorageType.FILE_CHANNEL)
                                                   .build());
    }
  }

  static void load(final JsonNodeTrx wtx, final String json) {
    wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json), JsonNodeTrx.Commit.NO);
    wtx.commit();
  }

  /** The store below {@code root}, built when it is not there yet. */
  static Path locate(final Path root, final Shape shape, final int size, final VersioningType versioning)
      throws IOException {
    Files.createDirectories(root);
    final Path path = root.resolve(shape + "-" + size + "-" + versioning);
    final Path ready = root.resolve(path.getFileName() + READY);
    if (!Files.exists(ready)) {
      delete(path);
      create(path, versioning);
      try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
          JsonResourceSession session = database.beginResourceSession(RESOURCE);
          JsonNodeTrx wtx = session.beginNodeTrx()) {
        load(wtx, shape.json(shape.members(size)));
        shape.change(wtx, firstMember(wtx), shape.members(size), new Random(42));
      }
      Databases.clearGlobalCaches();
      Files.createFile(ready);
    }
    return path;
  }

  static void copy(final Path source, final Path target) throws IOException {
    try (Stream<Path> files = Files.walk(source)) {
      for (final Path file : (Iterable<Path>) files::iterator) {
        final Path destination = target.resolve(source.relativize(file).toString());
        if (Files.isDirectory(file)) {
          Files.createDirectories(destination);
        } else {
          Files.copy(file, destination);
        }
      }
    }
  }

  static void delete(final Path path) throws IOException {
    if (Files.exists(path)) {
      try (Stream<Path> files = Files.walk(path)) {
        files.sorted(Comparator.reverseOrder()).forEach(file -> {
          try {
            Files.delete(file);
          } catch (final IOException e) {
            throw new UncheckedIOException(e);
          }
        });
      }
    }
  }

  /**
   * The bytes that were written to the store's data file. Its length says less, because the storage
   * enlarges the file ahead of the writes; what it has not written yet is zero.
   */
  static long storedBytes(final Path store) throws IOException {
    final Path data = store.resolve("resources").resolve(RESOURCE).resolve("data").resolve("sirix.data");
    try (FileChannel file = FileChannel.open(data, StandardOpenOption.READ)) {
      final ByteBuffer chunk = ByteBuffer.allocate(1 << 16);
      for (long end = file.size(); end > 0;) {
        final long from = Math.max(0, end - chunk.capacity());
        chunk.clear().limit((int) (end - from));
        while (chunk.hasRemaining() && file.read(chunk, from + chunk.position()) >= 0) {
          // Read on: a read may return less than asked for.
        }
        for (int i = chunk.position() - 1; i >= 0; i--) {
          if (chunk.get(i) != 0) {
            return from + i + 1;
          }
        }
        end = from;
      }
      return 0;
    }
  }
}
