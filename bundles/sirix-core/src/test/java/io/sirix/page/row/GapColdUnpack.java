/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import java.io.IOException;
import java.lang.foreign.Arena;
import java.lang.foreign.FunctionDescriptor;
import java.lang.foreign.Linker;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.SymbolLookup;
import java.lang.foreign.ValueLayout;
import java.lang.invoke.MethodHandle;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static java.lang.foreign.ValueLayout.ADDRESS;
import static java.lang.foreign.ValueLayout.JAVA_INT;
import static java.lang.foreign.ValueLayout.JAVA_LONG;

/**
 * Counts what Zstandard adds to the cold openings of {@link GapColdOpens}: every fragment of a page is unpacked, with
 * the library of the system, called as a product would call it. A fragment keeps its plain form unless it gets 20 %
 * smaller. The body behind the envelope is what is packed.
 *
 * <pre>
 * GapColdUnpack callgrind|bytes &lt;data file&gt; &lt;places of GapColdOpens&gt; &lt;warmup&gt; &lt;batches&gt;
 * </pre>
 */
public final class GapColdUnpack {

  private static final int ENVELOPE = 3;
  private static final int DICTIONARY = 64 << 10;
  private static final int LEVEL = Integer.getInteger("gap.level", 3);
  private static final int MOST_SAMPLES = 1_000;
  private static final Linker LINKER = Linker.nativeLinker();
  private static final SymbolLookup ZSTD = SymbolLookup.libraryLookup("libzstd.so.1", Arena.global());

  private static final MethodHandle UNPACK = handle("ZSTD_decompress_usingDDict", JAVA_LONG, ADDRESS, ADDRESS, JAVA_LONG,
      ADDRESS, JAVA_LONG, ADDRESS);
  private static final MethodHandle PACK = handle("ZSTD_compress_usingCDict", JAVA_LONG, ADDRESS, ADDRESS, JAVA_LONG,
      ADDRESS, JAVA_LONG, ADDRESS);
  private static final MethodHandle PACK_PLAIN = handle("ZSTD_compressCCtx", JAVA_LONG, ADDRESS, ADDRESS, JAVA_LONG,
      ADDRESS, JAVA_LONG, JAVA_INT);

  /** One page: the packed fragments and their plain lengths; a fragment that stays plain has no segment. */
  private static final class Packed {
    private final List<MemorySegment> images = new ArrayList<>();
    private final List<MemorySegment> bodies = new ArrayList<>();
    private final List<Integer> lengths = new ArrayList<>();
  }

  private GapColdUnpack() {}

  private static MethodHandle handle(final String name, final ValueLayout result, final ValueLayout... arguments) {
    return LINKER.downcallHandle(ZSTD.find(name).orElseThrow(), FunctionDescriptor.of(result, arguments));
  }

  private static MemorySegment create(final String name) throws Throwable {
    return (MemorySegment) handle(name, ADDRESS).invokeExact();
  }

  public static void main(final String[] args) throws Throwable {
    if (args.length != 5) {
      throw new IllegalArgumentException("callgrind|bytes <data file> <places> <warmup> <batches>");
    }
    final int warmup = Integer.parseInt(args[3]);
    final int batches = Integer.parseInt(args[4]);
    try (Arena arena = Arena.ofShared(); GapFrames frames = new GapFrames(Path.of(args[1]))) {
      final MemorySegment dictionary = dictionary(frames, arena);
      final MemorySegment packWith = (MemorySegment) handle("ZSTD_createCDict", ADDRESS, ADDRESS, JAVA_LONG, JAVA_INT)
          .invokeExact(dictionary, dictionary.byteSize(), LEVEL);
      final MemorySegment unpackWith =
          (MemorySegment) handle("ZSTD_createDDict", ADDRESS, ADDRESS, JAVA_LONG).invokeExact(dictionary, dictionary.byteSize());
      final MemorySegment packer = create("ZSTD_createCCtx");
      final MemorySegment unpacker = create("ZSTD_createDCtx");
      final MemorySegment target = arena.allocate(1 << 20);
      final Map<String, List<Packed>> sorts = new LinkedHashMap<>();
      final Map<String, long[]> bytes = new LinkedHashMap<>();
      try (FileChannel file = FileChannel.open(Path.of(args[1]))) {
        for (final String line : Files.readAllLines(Path.of(args[2]))) {
          final String[] part = line.split("\t");
          for (final boolean trained : new boolean[] {false, true}) {
            final String sort = part[0] + (trained
                ? "/dictionary"
                : "/plain");
            final Packed page = new Packed();
            final long[] sum = bytes.computeIfAbsent(sort, _ -> new long[5]);
            sum[0]++;
            for (int at = 1; at < part.length; at += 2) {
              final int length = Integer.parseInt(part[at + 1]) - ENVELOPE;
              final MemorySegment body = arena.allocate(length);
              final ByteBuffer into = body.asByteBuffer();
              while (into.hasRemaining()) {
                if (file.read(into, Long.parseLong(part[at]) + ENVELOPE + into.position()) < 0) {
                  throw new IOException("a page ends behind the file");
                }
              }
              final long size = trained
                  ? (long) PACK.invokeExact(packer, target, target.byteSize(), body, (long) length, packWith)
                  : (long) PACK_PLAIN.invokeExact(packer, target, target.byteSize(), body, (long) length, LEVEL);
              page.bodies.add(body);
              sum[1]++;
              sum[2] += length + ENVELOPE;
              if (size > 0 && size < length && size * 5 <= length * 4L) {
                final MemorySegment image = arena.allocate(size);
                image.copyFrom(target.asSlice(0, size));
                page.images.add(image);
                page.lengths.add(length);
                sum[3]++;
                sum[4] += size + 8;
                if (unpack(unpacker, target, image, trained
                    ? unpackWith
                    : MemorySegment.NULL) != length || target.asSlice(0, length).mismatch(body) >= 0) {
                  throw new IllegalStateException("another page comes back");
                }
              } else {
                sum[4] += length + ENVELOPE;
              }
            }
            sorts.computeIfAbsent(sort, _ -> new ArrayList<>()).add(page);
          }
        }
      }
      System.out.println("dictionary " + dictionary.byteSize());
      bytes.forEach((sort, sum) -> System.out.println("bytes " + sort + " pages " + sum[0] + " fragments " + sum[1] + " bytes "
          + sum[2] + " packed fragments " + sum[3] + " bytes " + sum[4]));
      if (args[0].equals("callgrind")) {
        for (int round = 0; round < warmup; round++) {
          for (final Map.Entry<String, List<Packed>> sort : sorts.entrySet()) {
            run(sort.getValue(), unpacker, target, sort.getKey().endsWith("dictionary")
                ? unpackWith
                : MemorySegment.NULL);
          }
        }
        control("--instr=on");
        control("--dump=settle");
        control("--instr=off");
        for (final Map.Entry<String, List<Packed>> sort : sorts.entrySet()) {
          final MemorySegment with = sort.getKey().endsWith("dictionary")
              ? unpackWith
              : MemorySegment.NULL;
          control("--instr=on");
          run(sort.getValue(), unpacker, target, with);
          control("--zero");
          for (int batch = 0; batch < batches; batch++) {
            run(sort.getValue(), unpacker, target, with);
          }
          control("--dump=" + sort.getKey() + "/" + batches * sort.getValue().size());
          pack(sort.getValue(), packer, target, with.equals(MemorySegment.NULL)
              ? MemorySegment.NULL
              : packWith);
          control("--dump=" + sort.getKey() + "-pack/" + sort.getValue().size());
          control("--instr=off");
        }
      }
    }
    System.exit(0);
  }

  private static long unpack(final MemorySegment unpacker, final MemorySegment target, final MemorySegment image,
      final MemorySegment with) throws Throwable {
    return (long) UNPACK.invokeExact(unpacker, target, target.byteSize(), image, image.byteSize(), with);
  }

  /** Pack every body of the pages once, as a commit would. */
  private static void pack(final List<Packed> pages, final MemorySegment packer, final MemorySegment target,
      final MemorySegment with) throws Throwable {
    for (final Packed page : pages) {
      for (final MemorySegment body : page.bodies) {
        final long size = with.equals(MemorySegment.NULL)
            ? (long) PACK_PLAIN.invokeExact(packer, target, target.byteSize(), body, body.byteSize(), LEVEL)
            : (long) PACK.invokeExact(packer, target, target.byteSize(), body, body.byteSize(), with);
        if (size <= 0) {
          throw new IllegalStateException("not packed");
        }
      }
    }
  }

  private static void run(final List<Packed> pages, final MemorySegment unpacker, final MemorySegment target,
      final MemorySegment with) throws Throwable {
    for (final Packed page : pages) {
      for (int i = 0; i < page.images.size(); i++) {
        if (unpack(unpacker, target, page.images.get(i), with) != page.lengths.get(i)) {
          throw new IllegalStateException("another length");
        }
      }
    }
  }

  /** Trained on row pages of the first load. */
  private static MemorySegment dictionary(final GapFrames frames, final Arena arena) throws Throwable {
    final List<byte[]> samples = new ArrayList<>();
    long bytes = 0;
    for (int frame = 0; frame < frames.size() && samples.size() < MOST_SAMPLES; frame++) {
      if (frames.kind(frame) == 22 && frames.commit(frame) <= 1) {
        final byte[] image = frames.image(frame);
        final byte[] body = Arrays.copyOfRange(image, ENVELOPE, frames.length(frame));
        samples.add(body);
        bytes += body.length;
      }
    }
    final MemorySegment all = arena.allocate(bytes);
    final MemorySegment sizes = arena.allocate(JAVA_LONG, samples.size());
    long at = 0;
    for (int i = 0; i < samples.size(); i++) {
      MemorySegment.copy(samples.get(i), 0, all, ValueLayout.JAVA_BYTE, at, samples.get(i).length);
      sizes.setAtIndex(JAVA_LONG, i, samples.get(i).length);
      at += samples.get(i).length;
    }
    final MemorySegment dictionary = arena.allocate(DICTIONARY);
    final long size = (long) LINKER.downcallHandle(ZSTD.find("ZDICT_trainFromBuffer").orElseThrow(),
        FunctionDescriptor.of(JAVA_LONG, ADDRESS, JAVA_LONG, ADDRESS, ADDRESS, JAVA_INT))
                                   .invokeExact(dictionary, dictionary.byteSize(), all, sizes, samples.size());
    if (size <= 0 || size > DICTIONARY) {
      throw new IllegalStateException("no dictionary from " + samples.size() + " pages");
    }
    return dictionary.asSlice(0, size);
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
