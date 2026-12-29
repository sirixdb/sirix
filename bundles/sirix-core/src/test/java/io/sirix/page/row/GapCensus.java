/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.ResourceSession;
import io.sirix.index.path.summary.PathSummaryReader;
import io.sirix.node.ByteArrayBytesIn;
import io.sirix.page.PageKind;
import io.sirix.page.PageLayout;
import io.sirix.page.pax.RegionTable;
import it.unimi.dsi.fastutil.ints.Int2ObjectOpenHashMap;

import org.jspecify.annotations.Nullable;

import java.io.BufferedOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Stream;

/**
 * Assigns every byte of a closed store to a kind of page, a structure and a field, and stops when they do not
 * add up to the size of its files. It walks the page frames of the data file by itself. For the measurement of
 * docs/ENCODING_GAP.md.
 *
 * <pre>
 * GapCensus &lt;database directory&gt; &lt;resource&gt; [directory for the images of the pages]
 * </pre>
 *
 * The report has one line for each position: bytes, how often, kind, structure, field. With a directory each
 * page is also written to a file of its kind, its length as a big-endian int in front of it.
 */
public final class GapCensus {

  private static final int RECORDS = 1;
  private static final int REVISION_ROOT = 5;
  private static final int OVERFLOW = 9;
  private static final int HOT_LEAF = 12;
  private static final int NODE_HISTORY = 21;
  private static final int ROWS = 22;
  private static final int SHAPES = 23;

  private final Map<String, long[]> positions = new TreeMap<>();
  private final Map<String, DataOutputStream> images = new HashMap<>();
  private final Int2ObjectOpenHashMap<String> paths = new Int2ObjectOpenHashMap<>();
  private final GapPage page = new GapPage();
  private final @Nullable Path imageDirectory;
  private @Nullable PathSummaryReader summary;
  private ShapeTable shapes = ShapeTable.EMPTY;
  private int commit;

  private GapCensus(final @Nullable Path imageDirectory) {
    this.imageDirectory = imageDirectory;
  }

  public static void main(final String[] args) throws Exception {
    if (args.length < 2 || args.length > 3) {
      throw new IllegalArgumentException("usage: GapCensus <database directory> <resource> [directory for images]");
    }
    final Path database = Path.of(args[0]).toAbsolutePath();
    final GapCensus census = new GapCensus(args.length == 3
        ? Path.of(args[2])
        : null);
    if (census.imageDirectory != null) {
      Files.createDirectories(census.imageDirectory);
    }
    if (args[1].indexOf('$') >= 0) {
      // The resources of derived indexes cannot be opened; they have no rows, whose shapes a session would give.
      census.files(database.resolve("resources").resolve(args[1]));
      census.close();
      return;
    }
    switch (Databases.getDatabaseType(database)) {
      case JSON -> {
        try (var opened = Databases.openJsonDatabase(database)) {
          census.resource(opened, args[1]);
        }
      }
      case XML -> {
        try (var opened = Databases.openXmlDatabase(database)) {
          census.resource(opened, args[1]);
        }
      }
    }
    census.close();
  }

  private void close() throws IOException {
    for (final DataOutputStream file : images.values()) {
      file.close();
    }
    System.exit(0);
  }

  private <S extends ResourceSession<?, ?>> void resource(final Database<S> database, final String name)
      throws Exception {
    try (S session = database.beginResourceSession(name); var trx = session.beginNodeReadOnlyTrx()) {
      final ResourceConfiguration config = session.getResourceConfig();
      shapes = trx.getStorageEngineReader().shapes();
      summary = config.withPathSummary
          ? session.openPathSummary()
          : null;
      files(config.getResource());
      if (summary != null) {
        summary.close();
      }
    }
  }

  private void files(final Path directory) throws IOException {
    long size = 0;
    final List<Path> files;
    try (Stream<Path> found = Files.walk(directory)) {
      files = found.filter(Files::isRegularFile).sorted().toList();
    }
    for (final Path file : files) {
      size += Files.size(file);
      if (file.getFileName().toString().equals("sirix.data")) {
        data(file);
      } else {
        add("other files", directory.relativize(file).toString(), "", Files.size(file), 1);
      }
    }
    report(size);
  }

  private void add(final String kind, final String structure, final String field, final long bits, final long times,
      final int perByte) {
    final long[] position =
        positions.computeIfAbsent(kind + '\t' + structure + '\t' + field, ignored -> new long[2]);
    position[0] += bits * perByte;
    position[1] += times;
  }

  /** Count bytes. */
  private void add(final String kind, final String structure, final String field, final long bytes, final long times) {
    add(kind, structure, field, bytes, times, Byte.SIZE);
  }

  /** Count bits. */
  private void addBits(final String kind, final String structure, final String field, final long bits, final long times) {
    if (bits != 0) {
      add(kind, structure, field, bits, times, 1);
    }
  }

  private void report(final long size) {
    long bits = 0;
    for (final long[] position : positions.values()) {
      bits += position[0];
    }
    if (bits != size << 3) {
      throw new IllegalStateException("the positions have " + bits / 8.0 + " bytes, the files " + size);
    }
    System.out.printf("%d\t%d\t%s\t\t%n", size, commit, "TOTAL");
    positions.entrySet().stream().sorted((a, b) -> Long.compare(b.getValue()[0], a.getValue()[0])).forEach(
        position -> System.out.printf("%.0f\t%d\t%s%n", position.getValue()[0] / 8.0, position.getValue()[1],
            position.getKey()));
  }

  private void data(final Path file) throws IOException {
    final long size = Files.size(file);
    try (GapFrames frames = new GapFrames(file)) {
      add("file", "head: superblock, beacons, revisions", "", GapFrames.DATA_REGION_START, 1);
      long used = GapFrames.DATA_REGION_START + frames.gaps;
      for (int frame = 0; frame < frames.size(); frame++) {
        final int length = frames.length(frame);
        final String kind = page(frames.image(frame), length);
        final int rest = -(Integer.BYTES + length) & 7;
        add(kind, "frame", "length", Integer.BYTES, 1);
        add(kind, "frame", "bytes up to the next frame", rest, 1);
        used += Integer.BYTES + length + rest;
      }
      if (used != frames.end) {
        throw new IllegalStateException("the frames have " + used + " bytes and end at " + frames.end);
      }
      add("file", "zeros between pages", "", frames.gaps, 1);
      add("file", "zeros behind the last page", "", size - frames.end, 1);
    }
  }

  private String page(final byte[] image, final int length) throws IOException {
    final int kind = image[0];
    final String name = switch (kind) {
      case RECORDS -> "records " + index(image);
      case HOT_LEAF -> "HOT leaf " + index(image);
      case OVERFLOW -> (image[2] & 2) != 0
          ? "overflow projection"
          : "overflow other";
      case NODE_HISTORY -> "node history";
      case ROWS -> "rows";
      case SHAPES -> "shape table";
      case REVISION_ROOT -> "revision root";
      case 4 -> "parents of record pages";
      case 13 -> "parents of HOT leaves";
      default -> "root " + PageKind.getKind((byte) kind);
    };
    if (imageDirectory != null) {
      DataOutputStream file = images.get(name);
      if (file == null) {
        file = new DataOutputStream(new BufferedOutputStream(Files.newOutputStream(
            imageDirectory.resolve(name.replace(' ', '-') + ".pages")), 1 << 20));
        images.put(name, file);
      }
      file.writeInt(length);
      file.write(image, 0, length);
    }
    switch (kind) {
      case ROWS -> {
        if (shapes == ShapeTable.EMPTY) {
          add(name, "page", "", length, 1);
        } else {
          rows(name, image, length);
        }
      }
      case RECORDS -> slotted(name, image, length);
      default -> add(name, "page", "", length, 1);
    }
    if (kind == REVISION_ROOT) {
      commit++;
    }
    return name;
  }

  private static int varintEnd(final byte[] image, final int from) {
    int at = from;
    while (image[at++] < 0) {
      // the page key
    }
    return at;
  }

  private static String index(final byte[] image) {
    final int id = image[varintEnd(image, 3) + Integer.BYTES];
    return switch (id) {
      case 1 -> "document";
      case 2 -> "changed nodes";
      case 3 -> "node history";
      case 4 -> "path summary";
      case 5 -> "PATH";
      case 6 -> "CAS";
      case 7 -> "names";
      case 8 -> "Dewey IDs";
      case 9 -> "VECTOR";
      case 10 -> "PROJECTION";
      case 11 -> "VALIDTIME";
      case 12 -> "TEMPORAL_AGGREGATE";
      case 13 -> "CHANGE_LOG";
      default -> throw new IllegalStateException("unknown index type " + id);
    };
  }

  /** The path of a column, or its number when the newest summary does not have it any more. */
  private String path(final int pathNodeKey) {
    String path = paths.get(pathNodeKey);
    if (path == null) {
      path = pathNodeKey > 0 && summary != null && summary.moveTo(pathNodeKey)
          ? String.valueOf(summary.getPath())
          : "path " + pathNodeKey;
      paths.put(pathNodeKey, path);
    }
    return path;
  }

  static String className(final int valueClass) {
    return switch (valueClass) {
      case 1 -> "int";
      case 2 -> "boolean";
      case ValueClass.TEXT -> "text";
      case ValueClass.DATE -> "date";
      case 5, 6, ValueClass.TIME_Z, ValueClass.TIME_MILLIS -> "time";
      case 8 -> "long";
      case 9 -> "number bytes";
      case 11 -> "double";
      default -> "class " + valueClass;
    };
  }

  static long pageKeyOf(final byte[] image) {
    long pageKey = 0;
    for (int at = varintEnd(image, 3) - 1; at >= 3; at--) {
      pageKey = pageKey << 7 | image[at] & 0x7F;
    }
    return pageKey;
  }

  /** Where the body of a row page starts, behind its envelope and its overflow references. */
  static int bodyOf(final byte[] image) {
    int at = varintEnd(image, 3);
    at = varintEnd(image, at);
    if ((image[2] & 1) != 0) {
      at += Long.BYTES;
    }
    if ((image[2] & 2) != 0) {
      int count = 0;
      int shift = 0;
      int next;
      do {
        next = image[at++];
        count |= (next & 0x7F) << shift;
        shift += 7;
      } while (next < 0);
      final int form = image[at++];
      at += count * (Short.BYTES + Long.BYTES) + (form == 0
          ? 0
          : count * Long.BYTES);
    }
    return at;
  }

  private void rows(final String name, final byte[] image, final int length) {
    final int body = bodyOf(image);
    final long pageKey = pageKeyOf(image);
    final int salt = (image[2] & 1) != 0
        ? Long.BYTES
        : 0;
    final int head = varintEnd(image, varintEnd(image, 3));
    add(name, "envelope", "kind, version, flags, key, revision", head, 1);
    add(name, "envelope", "salt", salt, 1);
    add(name, "overflow references", "", body - head - salt, 1);
    page.open(Arrays.copyOfRange(image, body, image.length), length - body, pageKey, shapes);
    final GapPage.Part[] parts = GapPage.Part.values();
    for (int part = 0; part < parts.length; part++) {
      addBits(name, "body", parts[part].name().toLowerCase().replace('_', ' '), page.parts[part], 1);
    }
    for (int column = 0; column < page.columns.columns; column++) {
      final String field = path(page.columns.pathOfColumn[column]) + " " + className(page.columns.classOfColumn[column]);
      final int values = page.columns.valuesOfColumn[column];
      addBits(name, "column descriptor", field, page.descriptorBits[column], 1);
      addBits(name, "column words", field, page.wordBits[column], values);
      addBits(name, "column dictionary offsets", field, page.offsetBits[column], 1);
      addBits(name, page.directory.ownTexts[column]
          ? "column own texts"
          : "column dictionary texts", field, page.textBits[column], values);
    }
    counted(name, "~pages", 1);
    counted(name, "~records", page.records());
    counted(name, "~rows", page.directory.rows);
    counted(name, "~shapes of pages", page.directory.shapes);
    counted(name, "~columns of pages", page.columns.columns);
    counted(name, "~values", page.firstValue[page.columns.columns]);
  }

  /** A number that is no size. */
  private void counted(final String kind, final String what, final long number) {
    add(kind, what, "", 0, number);
  }

  private void slotted(final String name, final byte[] image, final int length) {
    final long[] found = new long[5];
    final ByteArrayBytesIn source = new ByteArrayBytesIn(Arrays.copyOf(image, length));
    source.readByte();
    final int regions = (int) PageKind.KEYVALUELEAFPAGE.probeRegionTableOffset(source, found, null);
    final int envelope = varintEnd(image, 3) + Integer.BYTES + 1;
    add(name, "envelope", "kind, version, flags, key, revision, index", envelope, 1);
    add(name, "envelope", "header and bitmap", PageLayout.DISK_HEADER_BITMAP_SIZE, 1);
    add(name, "body", "records without the values of the regions, compressed", regions - envelope - PageLayout.DISK_HEADER_BITMAP_SIZE, found[2]);
    final ByteBuffer bytes = ByteBuffer.wrap(image).order(ByteOrder.LITTLE_ENDIAN);
    int at = regions;
    final int count = bytes.getInt(at);
    at += Integer.BYTES;
    add(name, "region table", "count", Integer.BYTES, 1);
    for (int region = 0; region < count; region++) {
      final int kind = bytes.get(at);
      final int codec = bytes.get(at + 1);
      final int raw = bytes.getInt(at + 2);
      final int head = codec == 0
          ? 6
          : 10;
      final int stored = codec == 0
          ? raw
          : bytes.getInt(at + 6);
      add(name, "region " + RegionTable.kindName(kind), codec == 0
          ? "plain"
          : "LZ77", head + stored, raw);
      at += head + stored;
    }
    add(name, "references and symbol table", "", length - at, 1);
    counted(name, "~pages", 1);
    counted(name, "~records", found[2]);
  }
}
