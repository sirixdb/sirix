/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.losssearch;

import io.sirix.access.DatabaseConfiguration.DatabasePaths;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.access.trx.node.HashType;
import io.sirix.io.StorageType;
import io.sirix.io.bytepipe.ByteHandlerPipeline;
import io.sirix.io.bytepipe.DeflateCompressor;
import io.sirix.io.bytepipe.Encryptor;
import io.sirix.io.bytepipe.FFILz4Compressor;
import io.sirix.settings.RegionCompressionType;
import io.sirix.settings.StringCompressionType;
import io.sirix.settings.VersioningType;

import java.nio.file.Path;
import java.util.Random;

/** What a seed chooses before the first step of a history. A system property can fix each choice. */
final class Scenario {

  enum Scale {
    /** A small document and a commit after one or two changes. */
    TINY,
    /** Some hundred nodes, some changes in a commit. */
    MIDDLE,
    /** Arrays with thousands of members. */
    ARRAY,
    /** Texts up to several hundred KB. */
    TEXT,
    /** Few commits with thousands of changes. */
    HUGE
  }

  static final int[] WINDOWS = {1, 2, 3, 8, 32};

  static final int READERS = Integer.getInteger("loss.readers", 0);
  /** How many histories are written and read in one process at the same time. */
  static final int THREADS = Integer.getInteger("loss.threads", 1);
  /** Whether each resource has a writer thread of its own, all in one database. */
  static final boolean APART = Boolean.getBoolean("loss.apart");
  /** Keeps away from the repaired findings, for a search in a state from before their repair. */
  static final boolean AVOID = Boolean.parseBoolean(System.getProperty("loss.avoid", "false"));

  /**
   * Projection indexes of every form, in XML too: with a sorted view, sets, decimals and times, and built
   * while the document is loaded; files that are appended; and moves and copies from record to record.
   */
  static final boolean FORMS = Boolean.getBoolean("loss.forms");
  /** Documents and fragments come in through each of the loaders. */
  static final boolean WAYS = Boolean.getBoolean("loss.ways");
  /**
   * The calls that the other histories do not make: members written in one call, subtrees that are replaced, moves to the left,
   * several changes as one, and the question what became of a commit.
   */
  static final boolean CALLS = Boolean.getBoolean("loss.calls");
  /** Removed nodes come back with the key they had. Their history is wrong until case 27 is decided. */
  static final boolean BACK = Boolean.getBoolean("loss.back");
  /** XML names with prefixes, several of them with one URI or one of them with several, and the default namespace. */
  static final boolean SPACES = Boolean.getBoolean("loss.spaces");
  /** One of so many steps goes back to an older revision. */
  static final int REVERTING = Integer.getInteger("loss.reverting", 0);

  /**
   * The settings that few resources have: codecs, encryption, regions that are not compressed, pages without salt, DeweyIDs close to
   * each other, and commits with a given time.
   */
  static final boolean RARE = Boolean.getBoolean("loss.rare");

  private static final String[] PIPELINES = {"default", "none", "lz4", "deflate", "encrypted", "deflate+encrypted"};
  private static final int[] DISTANCES = {2, 4, 16, 128};

  final long seed;
  final boolean json;
  final VersioningType versioning;
  final int window;
  final StorageType storage;
  final Scale scale;
  /** An array of records with fields, the shape the projection and valid-time indexes need. */
  final boolean records;
  final int resources;
  final int steps;
  final HashType hashes;
  final boolean childCount;
  final boolean counts;
  final boolean dewey;
  final boolean textCompression;
  final boolean fsst;
  final boolean summary;
  final boolean statistics;
  final boolean nodeHistory;
  final boolean diffs;
  final boolean aggregates;
  final int autoCommit;
  final AfterCommitState after;
  /** One of so many steps declares or drops an index. */
  final int indexRate;
  /** How pages are stored, with {@link #RARE}. */
  final String pipeline;
  final int deweyDistance;
  final boolean regions;
  final boolean salt;
  /** Commits get a time from the program, also one in the past or the same again. */
  final boolean givenTimes;

  Scenario(final long seed) {
    this.seed = seed;
    final Random random = new Random(seed * 0x9E3779B97F4A7C15L + 1);
    json = flag("json", random.nextInt(10) < 7);
    versioning = VersioningType.valueOf(
        text("versioning", VersioningType.values()[random.nextInt(VersioningType.values().length)].name()));
    window = Integer.parseInt(text("window", String.valueOf(WINDOWS[random.nextInt(WINDOWS.length)])));
    final int back = random.nextInt(20);
    storage = StorageType.valueOf(text("storage", back < 13
        ? "FILE_CHANNEL"
        : back < 18
            ? "MEMORY_MAPPED"
            : "IN_MEMORY"));
    final int size = random.nextInt(20);
    scale = Scale.valueOf(text("scale", (size < 9
        ? Scale.TINY
        : size < 14
            ? Scale.MIDDLE
            : size < 16
                ? Scale.ARRAY
                : size < 18
                    ? Scale.TEXT
                    : Scale.HUGE).name()));
    records = flag("records", random.nextInt(5) < 2) && json;
    resources = Integer.parseInt(text("resources", random.nextInt(4) == 0 || APART
        ? "3"
        : "1"));
    final int chosen = switch (scale) {
      case TINY -> 100 + random.nextInt(400);
      case MIDDLE -> 200 + random.nextInt(600);
      case ARRAY -> 60 + random.nextInt(150);
      case TEXT -> 60 + random.nextInt(140);
      case HUGE -> 1_500 + random.nextInt(4_000);
    };
    steps = Integer.parseInt(text("steps", String.valueOf(chosen)));
    hashes = HashType.valueOf(text("hashes", random.nextInt(3) == 0
        ? "NONE"
        : "ROLLING"));
    childCount = flag("childCount", random.nextInt(4) != 0);
    counts = flag("counts", random.nextInt(3) != 0);
    dewey = flag("dewey", random.nextInt(4) == 0);
    textCompression = flag("textCompression", random.nextInt(5) == 0) && !(AVOID && (READERS > 0 || THREADS > 1));
    fsst = flag("fsst", random.nextInt(4) == 0);
    summary = flag("summary", random.nextInt(8) != 0);
    statistics = flag("statistics", random.nextInt(4) == 0) && summary;
    nodeHistory = flag("nodeHistory", random.nextInt(3) != 0);
    diffs = flag("diffs", random.nextInt(4) != 0);
    final int mode = random.nextInt(10);
    AfterCommitState state = AfterCommitState.valueOf(text("after", mode < 6
        ? "KEEP_OPEN"
        : mode < 8
            ? "KEEP_OPEN_ASYNC_FLUSH"
            : "KEEP_OPEN_ASYNC_COMMIT"));
    if (storage != StorageType.FILE_CHANNEL && state == AfterCommitState.KEEP_OPEN_ASYNC_COMMIT
        || storage == StorageType.IN_MEMORY) {
      state = AfterCommitState.KEEP_OPEN;
    }
    after = state;
    final int threshold = 1 + random.nextInt(scale == Scale.TINY
        ? 20
        : 2_000);
    autoCommit = Integer.parseInt(text("autoCommit", String.valueOf(after != AfterCommitState.KEEP_OPEN || mode < 2
        ? threshold
        : 0)));
    indexRate = Integer.parseInt(text("indexRate", String.valueOf(new int[] {10, 25, 60, 1_000_000}[random.nextInt(4)])));
    aggregates = flag("aggregates", random.nextInt(3) == 0) && records && summary;
    pipeline = text("pipeline", RARE
        ? PIPELINES[random.nextInt(PIPELINES.length)]
        : "default");
    deweyDistance = RARE
        ? DISTANCES[random.nextInt(DISTANCES.length)]
        : 16;
    regions = !RARE || random.nextBoolean();
    salt = !RARE || random.nextInt(3) != 0;
    givenTimes = RARE && random.nextBoolean();
  }

  private static String text(final String name, final String chosen) {
    return System.getProperty("loss." + name, chosen);
  }

  private static boolean flag(final String name, final boolean chosen) {
    return Boolean.parseBoolean(text(name, String.valueOf(chosen)));
  }

  ResourceConfiguration settings(final String resource, final Path database) {
    final ResourceConfiguration.Builder builder = ResourceConfiguration.newBuilder(resource)
                                                                       .storageType(storage)
                                                                       .versioningApproach(versioning)
                                                                       .maxNumberOfRevisionsToRestore(window)
                                                                       .hashType(hashes)
                                                                       .storeChildCount(childCount)
                                                                       .useDeweyIDs(dewey)
                                                                       .useTextCompression(textCompression)
                                                                       .stringCompressionType(fsst
                                                                           ? StringCompressionType.FSST
                                                                           : StringCompressionType.NONE)
                                                                       .buildPathSummary(summary)
                                                                       .buildPathStatistics(statistics)
                                                                       .storeNodeHistory(nodeHistory)
                                                                       .storeDiffs(diffs);
    if (hashes == HashType.NONE) {
      builder.descendantCounts(counts);
    }
    if (CALLS) {
      builder.repairBulkInsertHashes((seed & 1) == 0);
    }
    if (records) {
      builder.validTimePaths("from", "to");
    }
    if (RARE) {
      final Path directory = database.resolve(DatabasePaths.DATA.getFile()).resolve(resource);
      switch (pipeline) {
        case "none" -> builder.byteHandlerPipeline(new ByteHandlerPipeline());
        case "lz4" -> builder.byteHandlerPipeline(new ByteHandlerPipeline(new FFILz4Compressor()));
        case "deflate" -> builder.byteHandlerPipeline(new ByteHandlerPipeline(new DeflateCompressor()));
        case "encrypted" -> builder.byteHandlerPipeline(new ByteHandlerPipeline(new Encryptor(directory)));
        case "deflate+encrypted" -> builder.byteHandlerPipeline(
            new ByteHandlerPipeline(new DeflateCompressor(), new Encryptor(directory)));
        default -> {
        }
      }
      builder.deweyIdSiblingDistance(deweyDistance)
             .regionCompressionType(regions
                 ? RegionCompressionType.LZ77
                 : RegionCompressionType.NONE)
             .saltRecordPages(salt)
             .customCommitTimestamps(givenTimes);
    }
    return builder.build();
  }

  @Override
  public String toString() {
    return "seed " + seed + (json
        ? " json"
        : " xml") + ' ' + versioning + '/' + window + ' ' + storage + ' ' + scale + (records
            ? " records"
            : "") + " resources " + resources + " steps " + steps + " hashes " + hashes + " counts " + childCount + '/'
        + counts + " dewey " + dewey + " textCompression " + textCompression + " fsst " + fsst + " summary " + summary
        + " statistics " + statistics + " nodeHistory " + nodeHistory + " diffs " + diffs + ' ' + after + '/'
        + autoCommit + " indexRate " + indexRate + " aggregates " + aggregates + (RARE
            ? " pipeline " + pipeline + " distance " + deweyDistance + " regions " + regions + " salt " + salt + " givenTimes "
                + givenTimes
            : "");
  }
}
