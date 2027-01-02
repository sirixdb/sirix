/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.cache.ScratchLease;
import io.sirix.cache.ScratchUse;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.Objects;

/**
 * Schema-aware single-pass LZ77 variant used per-page in Sirix's {@link KeyValueLeafPage}
 * serialization. HFT-grade: zero allocation on the hot path, 8-byte-stride {@link Unsafe} copies,
 * branchless token decode, LZ4-compatible wire format. Targets ≥ 4 GB/s decode and ≥ 500 MB/s
 * encode on record-heap pages.
 *
 * <h2>Why LZ77 vs LZ4?</h2> LZ4 itself is an LZ77 variant. What Sirix's record heaps contain are
 * per-page local 4-byte patterns like {@code 0x01 <tid> <NULL varint>
 * <NULL varint>} — record-header bytes that repeat verbatim across consecutive same-kind nodes
 * within one 32 KiB page. A hand-rolled schema-tuned LZ77 matches LZ4's ratio with a leaner
 * decoder.
 *
 * <h2>Wire format</h2>
 *
 * <pre>
 *   byte    marker = 0xFD                   // distinguishes from ZeroRunByteCodec (0xFF) and ByteRunCodec (0xFE)
 *   varint  uncompressedSize
 *   body:
 *     byte token = (litLenNib << 4) | matchLenNib
 *     [if litLenNib == 15] 0xFF-chained overflow bytes (each 0xFF adds 255, final &lt; 0xFF ends)
 *     byte[litLen] literals
 *     // If uncompressedSize bytes have now been emitted, stop.
 *     // Otherwise a match follows:
 *     uint16  matchDistance (LE, 1..65535)
 *     [if matchLenNib == 15] 0xFF-chained overflow bytes same rule
 *     // decoded matchLen = matchLenNib + MIN_MATCH (4) + overflow
 * </pre>
 *
 * <p>
 * The format is a near-clone of LZ4's block format. Keeping the wire format stable lets us refactor
 * internals aggressively without breaking already-persisted pages.
 *
 * <h2>HFT optimizations applied</h2>
 * <ul>
 * <li><b>Unsafe 8-byte stride:</b> all bulk literal / match copies use {@code Unsafe.getLong} /
 * {@code putLong} in 8-byte strides. Only the last &lt; 8-byte tail runs through a byte-by-byte
 * loop.</li>
 * <li><b>Overlap-safe pattern expansion:</b> when {@code distance &lt; 8} the match source and
 * destination overlap inside a single long store. We use the LZ4-style {@code DEC_TABLE[distance]}
 * lookup to expand the short pattern to 8 bytes, then 8-byte stride from there.</li>
 * <li><b>Branchless token decode:</b> the common case (both nibbles {@code &lt; 15}) has zero
 * branches beyond the single nibble test.</li>
 * <li><b>Scratch-then-bulk-copy output:</b> decode writes to a per-thread {@code byte[]} scratch
 * (native Unsafe speed, no MemorySegment safety-check overhead) and finishes with one bulk
 * {@code MemorySegment.copy} to the caller's output. The intrinsified memcpy moves the block at
 * ~1600 GB/s so the extra step is sub-percent.</li>
 * <li><b>Per-thread generation-tagged hash table</b> — no per-encode memset, wraps every 65 535
 * encodes.</li>
 * <li><b>Byte-array view var-handles on the encode probes:</b> the hash probe, the 4-byte match
 * test and the 8-byte match extension run several times per input position, so they read the heap
 * snapshot directly instead of through a {@link MemorySegment} wrapper — the same single unaligned
 * load, without the foreign-memory checks or the per-encode wrapper allocation.</li>
 * <li><b>One thread-local per encode:</b> the hash table, the generation counter and the input
 * snapshot share a single per-thread holder, so a short page-sized encode pays one thread-local
 * lookup rather than three.</li>
 * </ul>
 */
public final class SirixLZ77Codec {

  // ═════════════════════════════════════════════════════════ multi-byte access

  /**
   * Unaligned little-endian value layouts used for the codec's multi-byte loads and stores.
   * {@code MemorySegment.set/get} with these layouts is JIT-intrinsified to a single load/store on
   * x86 — equivalent performance to the previous {@code sun.misc.Unsafe} accesses, without the
   * deprecated dependency. Byte order is pinned to little-endian to match the on-disk encoding
   * regardless of host endianness.
   */
  private static final ValueLayout.OfLong LE_LONG = ValueLayout.JAVA_LONG_UNALIGNED.withOrder(ByteOrder.LITTLE_ENDIAN);
  private static final ValueLayout.OfInt LE_INT = ValueLayout.JAVA_INT_UNALIGNED.withOrder(ByteOrder.LITTLE_ENDIAN);
  private static final ValueLayout.OfShort LE_SHORT =
      ValueLayout.JAVA_SHORT_UNALIGNED.withOrder(ByteOrder.LITTLE_ENDIAN);
  private static final ValueLayout.OfByte BYTE = ValueLayout.JAVA_BYTE;

  /**
   * Little-endian multi-byte views over a plain {@code byte[]}, used by the encode probes.
   *
   * <p>
   * The encode loop reads its input from a heap array, and the hash probe, the 4-byte match test and
   * the 8-byte match extension are the most frequent reads in an ingest — several per input position.
   * Reaching them through a {@link MemorySegment} wrapper costs a segment allocation per encode plus
   * the foreign-memory bounds and alignment checks on every probe. A byte-array view var-handle is
   * the JDK's intrinsic for exactly this: it compiles to the same single unaligned load with an
   * ordinary array range check the JIT hoists.
   *
   * <p>
   * Decode writes through {@link MemorySegment} accesses into the caller's native output, but reads
   * its compressed input through these array handles as well: wrapping the input array as a heap
   * segment would put a heap receiver on the segment access path every native page shares (see
   * {@link PageLayout#getBitmapWord(byte[], int)}).
   */
  private static final VarHandle ARRAY_LE_INT =
      MethodHandles.byteArrayViewVarHandle(int[].class, ByteOrder.LITTLE_ENDIAN);
  private static final VarHandle ARRAY_LE_LONG =
      MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);

  /** One unaligned little-endian long of the compressed input (array view, bounds-checked). */
  private static long readInputLong(final byte[] input, final int at) {
    return (long) ARRAY_LE_LONG.get(input, at);
  }

  /** One unsigned little-endian short of the compressed input. */
  private static int readInputShort(final byte[] input, final int at) {
    return (input[at] & 0xFF) | ((input[at + 1] & 0xFF) << 8);
  }

  // ══════════════════════════════════════════════════════════════════ constants

  /** Start-of-frame marker. */
  public static final byte FRAME_MARKER = (byte) 0xFD;

  /** Minimum match length — below this we emit bytes as literals. */
  public static final int MIN_MATCH = 4;

  /**
   * Upper bound on match length we encode. Matches effectively unlimited because overflow bytes
   * elongate the match.
   */
  public static final int MAX_MATCH_LEN = Integer.MAX_VALUE / 2;

  /** Maximum back-reference distance. Matches LZ4 block format. */
  public static final int MAX_DISTANCE = 65535;

  /** Tail bytes (last MFLIMIT) are always literals — matches LZ4. */
  public static final int MFLIMIT = 12;

  /** Min input size to attempt matching — below this we emit everything literal. */
  public static final int LZ77_MIN_LENGTH = MFLIMIT + 1;

  /**
   * Hash table size in bits. 16 → 64K entries × 4 bytes = 256 KiB per thread. A single memset on
   * generation wrap every 65 535 encodes amortises the cost.
   */
  public static final int HASH_BITS = 16;
  private static final int HASH_SIZE = 1 << HASH_BITS;
  private static final int HASH_MASK = HASH_SIZE - 1;

  /**
   * Everything one thread needs to encode, in one object.
   *
   * <p>
   * Held as a single {@link ThreadLocal} rather than one per array: an encode is a short call over a
   * page-sized input, so three separate thread-local lookups per call were a measurable share of the
   * codec's own cost. Fetching the holder once and reading fields off it turns them into ordinary
   * field loads.
   */
  private static final class EncodeScratch {

    /**
     * Generation-tagged hash table. Holds {@code (generation << 16) | (offset & 0xFFFF)}. Generation
     * bumps on each encode; a real memset runs only on 16-bit wrap.
     *
     * <p>
     * Allocated on the thread's first match-finding encode rather than with the holder: at 256 KiB it
     * is by far the largest thing here, and inputs below {@link #LZ77_MIN_LENGTH} or past the 16-bit
     * offset ceiling never reach the match loop. A thread that only ever encodes those must not pay for
     * a table it will not use.
     */
    private int[] hashTable;

    /** The hash table, allocated on first use. */
    private int[] hashTable() {
      int[] table = hashTable;
      if (table == null) {
        table = new int[HASH_SIZE];
        hashTable = table;
      }
      return table;
    }

    /** Generation counter, bumped once per encode. A plain field — the holder is per-thread. */
    private int generation;

    /**
     * Snapshot of the input, so the hot loop reads a heap array. Starts at 128 KiB — larger than any
     * page — and grows only if a caller ever exceeds it.
     */
    private byte[] input = new byte[128 * 1024];
  }

  /** Per-thread encode state. */
  private static final ThreadLocal<EncodeScratch> ENCODE_SCRATCH = ThreadLocal.withInitial(EncodeScratch::new);

  /**
   * Per-thread handle for the decode scratch of an output without tail slack: the decoder writes the
   * decompressed stream into borrowed allocator scratch with its 8-byte stride, then one
   * {@code MemorySegment.copy} delivers it to the caller's output. Native, never a heap segment, for
   * the reason given at {@link #ARRAY_LE_INT}. The handle is reused so a decode allocates nothing; it
   * holds no memory between decodes, the buffer goes back to the allocator with each one.
   */
  // Only the reusable handle lives with the thread; each decode returns its borrowed buffer.
  @SuppressWarnings("java:S5164")
  private static final ThreadLocal<ScratchLease> DECODE_LEASE = ThreadLocal.withInitial(ScratchLease::new);

  /**
   * Enable lazy-matching strategy: after finding a match at position ip, probe position ip+1. If ip+1
   * has a longer match, sacrifice one literal byte and emit the longer match instead.
   */
  private static final boolean LAZY_MATCH = !Boolean.getBoolean("sirix.lz77Codec.greedy");

  /** Maximum number of iterated lazy-match swaps per initial match find. */
  private static final int LAZY_MAX_STEPS = Math.max(0, Integer.getInteger("sirix.lz77Codec.lazyMaxSteps", 1));

  /**
   * Worst-case encoded size for {@code uncompressedSize} bytes of input. Matches LZ4's worst-case
   * formula.
   */
  public static int maxEncodedSize(final int uncompressedSize) {
    if (uncompressedSize < 0) {
      throw new IllegalArgumentException("uncompressedSize=" + uncompressedSize);
    }
    // 1 marker + 5 varint + (uncompressedSize + ceil(uncompressedSize/255) + 16 framing)
    return 1 + 5 + uncompressedSize + (uncompressedSize / 255) + 16;
  }

  private SirixLZ77Codec() {}

  // ══════════════════════════════════════════════════════════════════ ENCODE

  /**
   * Encode {@code inputLength} bytes from {@code input} starting at {@code inputOff} to
   * {@code output} starting at {@code outputOff}.
   *
   * @return bytes written to {@code output}
   */
  public static int encode(final MemorySegment input, final long inputOff, final int inputLength, final byte[] output,
      final int outputOff) {
    if (input == null || output == null) {
      throw new IllegalArgumentException("input/output");
    }
    if (inputLength < 0) {
      throw new IllegalArgumentException("inputLength=" + inputLength);
    }

    int outPos = outputOff;
    output[outPos++] = FRAME_MARKER;
    outPos = writeVarint(output, outPos, inputLength);

    if (inputLength == 0) {
      // Zero-length: emit trailing literal-only token.
      output[outPos++] = 0;
      return outPos - outputOff;
    }

    // Snapshot input to a per-thread byte[] scratch so the hash-table probe / 4-byte-compare /
    // 8-byte match-extend loops run on a heap array. One bulk MemorySegment.copy — intrinsified
    // memcpy — buys array loads for the millions of per-position probes that follow.
    final EncodeScratch scratch = ENCODE_SCRATCH.get();
    byte[] src = scratch.input;
    if (src.length < inputLength) {
      src = new byte[Math.max(inputLength, src.length * 2)];
      scratch.input = src;
    }
    MemorySegment.copy(input, ValueLayout.JAVA_BYTE, inputOff, src, 0, inputLength);

    // Below the LZ77 threshold: emit all bytes as a single literal token.
    if (inputLength < LZ77_MIN_LENGTH) {
      outPos = emitLiteralOnlyTokenArr(src, 0, inputLength, output, outPos);
      return outPos - outputOff;
    }

    // Sirix pages are bounded at ~256 KiB. The 16-bit offset in the
    // hash-table value can only address the first 64 KiB of input. For
    // larger inputs we fall back to a single literal-only token stream.
    if (inputLength > 0xFFFF) {
      outPos = emitLiteralOnlyTokenArr(src, 0, inputLength, output, outPos);
      return outPos - outputOff;
    }

    return encodeCore(scratch, src, inputLength, output, outPos) - outputOff;
  }

  /**
   * Core encode loop on the heap-backed snapshot {@code src}. Returns the final output position
   * (absolute, relative to {@code output[0]}).
   */
  private static int encodeCore(final EncodeScratch scratch, final byte[] src, final int inputLength,
      final byte[] output, final int outputStartPos) {
    final int[] hashTable = scratch.hashTable();
    int gen = scratch.generation + 1;
    if (gen >= 0x10000) {
      Arrays.fill(hashTable, 0);
      gen = 1;
    }
    scratch.generation = gen;
    final int genTag = gen << 16;

    int outPos = outputStartPos;
    int anchor = 0;
    int ip = 0;
    final int matchLimit = inputLength - MFLIMIT;
    final int mflimitPlusOne = matchLimit;

    // Seed first position.
    if (ip < matchLimit) {
      hashTable[hash4Arr(src, ip)] = genTag | ip;
      ip++;
    }

    while (ip < mflimitPlusOne) {
      final int h = hash4Arr(src, ip);
      final int slotValue = hashTable[h];
      hashTable[h] = genTag | ip;

      if ((slotValue & 0xFFFF0000) != genTag) {
        ip++;
        continue;
      }
      final int candidate = slotValue & 0xFFFF;
      if ((ip - candidate) > MAX_DISTANCE || !match4Arr(src, candidate, ip)) {
        ip++;
        continue;
      }

      // Found a 4-byte match. Extend via 8-byte XOR + trailing-zero count.
      int matchCandidate = candidate;
      int matchIp = ip;
      int matchLen = MIN_MATCH
          + extendMatchLen(src, matchCandidate + MIN_MATCH, matchIp + MIN_MATCH, inputLength - matchIp - MIN_MATCH);

      // Lazy-match: probe matchIp+1 for a strictly longer match.
      if (LAZY_MATCH) {
        int lazySteps = 0;
        while (lazySteps < LAZY_MAX_STEPS && matchIp + 1 < mflimitPlusOne) {
          final int h2 = hash4Arr(src, matchIp + 1);
          final int slotValue2 = hashTable[h2];
          if ((slotValue2 & 0xFFFF0000) != genTag)
            break;
          final int candidate2 = slotValue2 & 0xFFFF;
          if ((matchIp + 1 - candidate2) > MAX_DISTANCE || !match4Arr(src, candidate2, matchIp + 1)) {
            break;
          }
          final int altLen = MIN_MATCH + extendMatchLen(src, candidate2 + MIN_MATCH, matchIp + 1 + MIN_MATCH,
              inputLength - (matchIp + 1) - MIN_MATCH);
          if (altLen > matchLen) {
            matchLen = altLen;
            matchCandidate = candidate2;
            matchIp++;
            lazySteps++;
          } else {
            break;
          }
        }
      }

      final int literalLen = matchIp - anchor;
      final int distance = matchIp - matchCandidate;

      outPos = emitToken(src, anchor, literalLen, distance, matchLen, output, outPos);

      ip = matchIp + matchLen;
      anchor = ip;

      // Seed back-references so later positions can match into the body.
      if (ip - 2 >= 0 && ip - 2 < mflimitPlusOne) {
        hashTable[hash4Arr(src, ip - 2)] = genTag | (ip - 2);
      }
      if (ip - 1 < mflimitPlusOne) {
        hashTable[hash4Arr(src, ip - 1)] = genTag | (ip - 1);
      }
    }

    final int tailLen = inputLength - anchor;
    outPos = emitLiteralOnlyTokenArr(src, anchor, tailLen, output, outPos);
    return outPos;
  }

  /**
   * Extend a match starting from {@code (ap, bp)} via 8-byte XOR + tzcount. Returns the extra byte
   * count matched (not including the initial {@link #MIN_MATCH} bytes the caller already confirmed).
   *
   * @param maxExtra maximum extra bytes we can match (i.e. input bytes remaining past the initial
   *        4-byte match).
   */
  private static int extendMatchLen(final byte[] src, final int ap, final int bp, final int maxExtra) {
    int extra = 0;
    // 8-byte stride while both sides have >= 8 bytes. The byte-array view var-handle
    // intrinsifies to a single unaligned MOV on x86.
    while (extra + 8 <= maxExtra) {
      final long aLong = (long) ARRAY_LE_LONG.get(src, ap + extra);
      final long bLong = (long) ARRAY_LE_LONG.get(src, bp + extra);
      final long diff = aLong ^ bLong;
      if (diff == 0) {
        extra += 8;
        continue;
      }
      // Number of equal low bytes = (numberOfTrailingZeros / 8) on little-endian.
      extra += Long.numberOfTrailingZeros(diff) >>> 3;
      return extra;
    }
    // Tail: byte-by-byte. Use direct array access — no segment overhead needed for
    // a handful of bytes, and the JIT eliminates the array-bounds check trivially.
    while (extra < maxExtra && src[ap + extra] == src[bp + extra]) {
      extra++;
    }
    return extra;
  }

  /** Emit a token with literal run + match. */
  private static int emitToken(final byte[] src, final int literalFrom, final int literalLen, final int distance,
      final int matchLen, final byte[] output, final int outputOff) {
    int outPos = outputOff;
    final int litNib = Math.min(literalLen, 15);
    final int mlNib = Math.min(matchLen - MIN_MATCH, 15);
    output[outPos++] = (byte) ((litNib << 4) | mlNib);

    if (literalLen >= 15) {
      int rem = literalLen - 15;
      while (rem >= 255) {
        output[outPos++] = (byte) 0xFF;
        rem -= 255;
      }
      output[outPos++] = (byte) rem;
    }

    if (literalLen > 0) {
      System.arraycopy(src, literalFrom, output, outPos, literalLen);
      outPos += literalLen;
    }

    output[outPos++] = (byte) (distance & 0xFF);
    output[outPos++] = (byte) ((distance >>> 8) & 0xFF);

    if (matchLen - MIN_MATCH >= 15) {
      int rem = matchLen - MIN_MATCH - 15;
      while (rem >= 255) {
        output[outPos++] = (byte) 0xFF;
        rem -= 255;
      }
      output[outPos++] = (byte) rem;
    }

    return outPos;
  }

  /** Emit a literal-only token (trailing — no match follows). */
  private static int emitLiteralOnlyTokenArr(final byte[] src, final int literalFrom, final int literalLen,
      final byte[] output, final int outputOff) {
    int outPos = outputOff;
    final int litNib = Math.min(literalLen, 15);
    output[outPos++] = (byte) ((litNib << 4));

    if (literalLen >= 15) {
      int rem = literalLen - 15;
      while (rem >= 255) {
        output[outPos++] = (byte) 0xFF;
        rem -= 255;
      }
      output[outPos++] = (byte) rem;
    }

    if (literalLen > 0) {
      System.arraycopy(src, literalFrom, output, outPos, literalLen);
      outPos += literalLen;
    }
    return outPos;
  }

  /**
   * Knuth multiplicative hash on 4 input bytes → HASH_BITS-bit index. Reads 4 bytes as a
   * little-endian int through {@link #ARRAY_LE_INT} — one memory-load per call, JIT-intrinsified to a
   * single unaligned load on x86.
   */
  private static int hash4Arr(final byte[] src, final int offset) {
    final int w = (int) ARRAY_LE_INT.get(src, offset);
    // 2654435761 = floor(2^32 * (sqrt(5) - 1) / 2). Knuth multiplicative hash.
    return ((w * 0x9E3779B1) >>> (32 - HASH_BITS)) & HASH_MASK;
  }

  /** True iff 4 bytes starting at {@code a} equal 4 bytes starting at {@code b}. */
  private static boolean match4Arr(final byte[] src, final int a, final int b) {
    return (int) ARRAY_LE_INT.get(src, a) == (int) ARRAY_LE_INT.get(src, b);
  }

  // ══════════════════════════════════════════════════════════════════ DECODE

  /**
   * Whether the native FFI decoder should be used when available. Default on — measured ~2× speedup
   * on typical 32 KiB pages. Gate off with {@code -Dsirix.lz77Codec.native.disable=true} for A/B
   * comparison.
   */
  /**
   * Bytes the native decoder may read past the end of a frame, and therefore the tail slack its input
   * array must carry. Mirrors the 16-byte chunked literal copy in {@code sirix_lz77.c}.
   */
  public static final int NATIVE_INPUT_TAIL_SLACK = 16;

  /**
   * Tail slack the native decoder's output buffer must carry — the figure {@code slz_decode_fast} is
   * documented against. Buffers sized to the exact decoded length take the Java decoder.
   */
  public static final int NATIVE_OUTPUT_TAIL_SLACK = 64;

  private static final boolean NATIVE_DECODER_ENABLED =
      !Boolean.getBoolean("sirix.lz77Codec.native.disable") && SirixLZ77NativeDecoder.isAvailable();

  /**
   * Whether {@link #decodeChecked} may use the native bounds-checked decoder. Separate from
   * {@link #NATIVE_DECODER_ENABLED}: a library built before that entry point existed still serves
   * trusted frames, and the untrusted route then takes {@link #decodeCoreSafe} rather than losing a
   * refusal. The same system property disables both.
   */
  private static final boolean GUARDED_NATIVE_DECODER_ENABLED =
      !Boolean.getBoolean("sirix.lz77Codec.native.disable") && SirixLZ77NativeDecoder.isGuardedAvailable();

  static {
    if (Boolean.getBoolean("sirix.lz77Codec.diag")) {
      System.out.println("[SirixLZ77Codec] NATIVE_DECODER_ENABLED=" + NATIVE_DECODER_ENABLED);
    }
  }

  /**
   * Whether to increment {@link #NATIVE_CALLS} / {@link #JAVA_CALLS} counters on every decode.
   * Diagnostic only. Defaults off in production to avoid AtomicLong contention in the hot path.
   *
   * <p>
   * Enable via {@code -Dsirix.lz77Codec.diag.counters=true}.
   */
  private static final boolean DIAG_COUNTERS = Boolean.getBoolean("sirix.lz77Codec.diag.counters");

  /** Counter: total native decode dispatches (diagnostic only). */
  private static final java.util.concurrent.atomic.AtomicLong NATIVE_CALLS =
      new java.util.concurrent.atomic.AtomicLong();

  /** Counter: total Java decode fallback dispatches (diagnostic only). */
  private static final java.util.concurrent.atomic.AtomicLong JAVA_CALLS = new java.util.concurrent.atomic.AtomicLong();

  /** @return number of native-path decode dispatches since JVM start. */
  public static long getNativeCallCount() {
    return NATIVE_CALLS.get();
  }

  /** @return number of Java-path decode dispatches since JVM start. */
  public static long getJavaCallCount() {
    return JAVA_CALLS.get();
  }

  /**
   * Decode a frame from {@code input} (starting at {@code inputOff}) into {@code output} starting at
   * {@code outputOff}. Writes exactly {@code uncompressedSize} bytes as recorded in the frame header.
   *
   * <p>
   * Hot path: decode writes directly into {@code output} via {@link Unsafe}, using the
   * {@code (heapBase, address)} pair to address both native- and array-backed segments uniformly.
   * Literal / match copies are 8-byte strided. No scratch buffer, no intermediate copy.
   *
   * <p>
   * When the native decoder is available (see {@link SirixLZ77NativeDecoder}) and the output is
   * native-backed with at least 64 bytes of tail slack, we dispatch to the C implementation which
   * auto-vectorises the memcpy hot path. Otherwise the Java implementation below runs.
   *
   * @return bytes written to {@code output} (== uncompressedSize)
   */
  public static int decode(final byte[] input, final int inputOff, final int inputLen, final MemorySegment output,
      final long outputOff) {
    if (input == null || output == null) {
      throw new IllegalArgumentException("input/output");
    }

    // Native fast-path. Its preconditions are the ones sirix_lz77.c documents on
    // slz_decode_fast, and they are enforced HERE because the C entry point cannot check them: it
    // is handed a length, not a capacity, and its hot loop opens with `(void)in_end` — inside the
    // loop there are no input bounds checks at all.
    //
    // 1. INPUT has ≥ NATIVE_INPUT_TAIL_SLACK bytes past the frame. The literal path copies in
    // 16-byte chunks from `input + in_pos`, so a 1..14-byte literal at the end of the frame
    // reads up to 15 bytes beyond it.
    // 2. OUTPUT has ≥ NATIVE_OUTPUT_TAIL_SLACK bytes past the decoded size, the slack the C
    // decoder's wildcopy design is documented against.
    // 3. Frame header is well-formed (0xFD marker + varint). We peek without allocation.
    //
    // Any of these failing means the Java decoder below, which is bounds-checked, runs instead.
    // Getting this wrong is not a wrong answer but a corrupt process: the call is made under
    // Linker.Option.critical(true), which hands C a pointer straight into the Java heap.
    if (NATIVE_DECODER_ENABLED && inputLen >= 2 && input[inputOff] == FRAME_MARKER
        && inputOff + inputLen + NATIVE_INPUT_TAIL_SLACK <= input.length) {
      final long vrPeek = readVarintPacked(input, inputOff + 1);
      final int uncompressedPeek = (int) vrPeek;
      if (uncompressedPeek > 0 && outputOff + uncompressedPeek + NATIVE_OUTPUT_TAIL_SLACK <= output.byteSize()) {
        if (DIAG_COUNTERS)
          NATIVE_CALLS.incrementAndGet();
        return SirixLZ77NativeDecoder.decode(input, inputOff, inputLen, output, outputOff);
      }
    }
    if (DIAG_COUNTERS)
      JAVA_CALLS.incrementAndGet();

    int inPos = inputOff;
    final int inEnd = inputOff + inputLen;
    if (inPos >= inEnd || input[inPos++] != FRAME_MARKER) {
      throw new IllegalStateException("SirixLZ77Codec: missing frame marker");
    }
    final long vr = readVarintPacked(input, inPos);
    inPos = (int) (vr >>> 32);
    final int uncompressed = (int) vr;

    if (uncompressed == 0) {
      return 0;
    }
    if (outputOff + uncompressed > output.byteSize()) {
      throw new IllegalStateException("SirixLZ77Codec: output too small");
    }

    // MemorySegment uniformly addresses both native and heap-backed memory; no need
    // to extract a (heapBase, address) pair like the previous Unsafe-based code did.
    // Fast-path is chosen when the output has >= 16 B of tail slack so wildCopy8 can
    // overshoot harmlessly.
    final boolean fastPath = outputOff + uncompressed + 16 <= output.byteSize();

    final int produced;
    if (fastPath) {
      produced = decodeCore(input, inPos, inEnd, output, outputOff, uncompressed);
    } else {
      // Rare slow path: caller-provided segment has no tail slack. Use borrowed
      // scratch (oversized for wildCopy overshoot) + single bulk copy at the end.
      final ScratchLease lease = DECODE_LEASE.get().acquire(uncompressed + 16L, ScratchUse.CODEC);
      try {
        final MemorySegment scratch = lease.segment();
        produced = decodeCore(input, inPos, inEnd, scratch, 0L, uncompressed);
        MemorySegment.copy(scratch, 0L, output, outputOff, uncompressed);
      } finally {
        lease.close();
      }
    }
    if (produced != uncompressed) {
      throw new IllegalStateException("SirixLZ77Codec: decoded " + produced + " bytes, expected " + uncompressed);
    }
    return uncompressed;
  }

  /**
   * Main decode loop. Writes into {@code (dstBase, dstAddr)} which the caller has verified has ≥
   * {@code uncompressed + 16} bytes of capacity (16-byte wildCopy overshoot slack).
   *
   * <p>
   * The loop splits into two regimes:
   * <ol>
   * <li><b>Fast regime</b> — {@code outPos ≤ outLimit} AND input has sufficient slack. All literal
   * and match copies use unchecked 8-byte Unsafe strides. This processes the bulk of every page.</li>
   * <li><b>Safe tail regime</b> — {@code outPos > outLimit}. Byte-by-byte copies with bounds checks.
   * Typically < 64 bytes per page.</li>
   * </ol>
   */
  private static int decodeCore(final byte[] input, final int inputStart, final int inEnd, final MemorySegment dst,
      final long dstOffset, final int uncompressed) {
    // Fast-path precondition: we know output has >= 16 bytes of tail slack
    // (caller checked). If input also has >= 16 bytes of trailing slack in
    // its backing byte[], we can skip per-token input-bound checks —
    // wildCopy8 safely overshoots into that slack. Most call sites pass
    // a byte[] that's been oversized via {@link #maxEncodedSize} so this is
    // common. Array length is inspected via {@code input.length}.
    final boolean inputHasSlack = inEnd + 16 <= input.length;
    if (inputHasSlack) {
      return decodeCoreFast(input, inputStart, dst, dstOffset, uncompressed);
    }
    return decodeCoreSafe(input, inputStart, inEnd, dst, dstOffset, uncompressed);
  }

  /**
   * Decode a frame whose bytes are NOT known to come from this encoder — a payload just read from
   * disk, staged in reusable scratch.
   *
   * <p>
   * {@link #decode} is a trusted-frame entry point: its paths elide per-token input bounds because an
   * overshoot lands in the input array's own tail slack. For a frame this encoder wrote that is
   * sound; for bytes that may be corrupt it is not, because a literal token claiming more bytes than
   * the frame holds then copies the scratch tail — an earlier payload — into the result.
   *
   * <p>
   * This entry point decodes in a single bounds-checked pass that enforces every span the format
   * constrains: literal and length-extension bytes inside the frame, matches no earlier than the
   * output start, and no write past the declared size; it additionally requires the frame to produce
   * exactly the size it declares. It keeps the fast decoder: {@code sirix_lz77_decode_guarded}
   * carries those bounds inside the same vectorised loop the trusted entry point uses, so a valid
   * frame decodes at native speed and a corrupt one is refused rather than decoded. Where that
   * library is absent — any platform without the bundled {@code .so} — {@link #decodeCoreSafe} gives
   * the identical refusals in its own single pass. Allocation-free either way.
   *
   * <p>
   * It does NOT require the frame to be consumed to its last byte, because this format's frames need
   * not be: {@link #emitLiteralOnlyTokenArr} always appends a trailing literal-only token, and when
   * the final match already completes the output that token's byte is never read. Unread bytes inside
   * the frame cannot reach the payload — every read is bounded above by the frame — so the declared
   * size, not the cursor, is the postcondition. The envelope that owns the frame is where bytes past
   * the stored length are rejected.
   *
   * @return bytes written to {@code output} (== the frame's declared size)
   */
  public static int decodeChecked(final byte[] input, final int inputOff, final int inputLen,
      final MemorySegment output, final long outputOff) {
    Objects.requireNonNull(input, "input");
    Objects.requireNonNull(output, "output");
    Objects.checkFromIndexSize(inputOff, inputLen, input.length);
    int inPos = inputOff;
    final int inEnd = inputOff + inputLen;
    if (inPos >= inEnd || input[inPos++] != FRAME_MARKER) {
      throw new IllegalStateException("SirixLZ77Codec: missing frame marker");
    }
    final long header = readVarintPacked(input, inPos, inEnd);
    inPos = (int) (header >>> 32);
    final int uncompressed = (int) header;
    if (uncompressed > output.byteSize() - outputOff) {
      throw new IllegalStateException("SirixLZ77Codec: frame declares " + uncompressed + " bytes, the output holds "
          + (output.byteSize() - outputOff));
    }
    final int produced;
    if (GUARDED_NATIVE_DECODER_ENABLED && inputOff + inputLen + NATIVE_INPUT_TAIL_SLACK <= input.length
        && outputOff + uncompressed + NATIVE_OUTPUT_TAIL_SLACK <= output.byteSize()) {
      if (DIAG_COUNTERS)
        NATIVE_CALLS.incrementAndGet();
      produced = SirixLZ77NativeDecoder.decodeGuarded(input, inputOff, inputLen, output, outputOff);
    } else {
      if (DIAG_COUNTERS)
        JAVA_CALLS.incrementAndGet();
      produced = decodeCoreSafe(input, inPos, inEnd, output, outputOff, uncompressed);
    }
    if (produced != uncompressed) {
      throw new IllegalStateException("SirixLZ77Codec: decoded " + produced + " bytes, expected " + uncompressed);
    }
    return produced;
  }

  /**
   * Decode only the first {@code wanted} bytes of a frame, for a reader that needs the front of a
   * body and not the body. A match reaches backwards only, so nothing behind those bytes is looked
   * at.
   *
   * <p>
   * The frame may be cut off behind {@code inputLen}, and it may be corrupt: whatever keeps the
   * wanted bytes from being produced is a {@code false}, never an exception.
   *
   * @param output receives the bytes, from its first one
   * @return whether {@code output} holds the first {@code wanted} bytes of the frame
   */
  public static boolean decodePrefix(final byte[] input, final int inputLen, final byte[] output, final int wanted) {
    Objects.checkFromIndexSize(0, inputLen, input.length);
    Objects.checkFromIndexSize(0, wanted, output.length);
    if (inputLen < 2 || input[0] != FRAME_MARKER) {
      return false;
    }
    int in = 1;
    int size = 0;
    for (int shift = 0;; shift += 7) {
      if (in == inputLen || shift > 28) {
        return false;
      }
      final int part = input[in++];
      size |= (part & 0x7F) << shift;
      if (part >= 0) {
        break;
      }
    }
    if (size < wanted) {
      return false;
    }
    int out = 0;
    while (out < wanted) {
      if (in >= inputLen) {
        return false;
      }
      final int token = input[in++] & 0xFF;
      int literals = token >>> 4;
      if (literals == 15) {
        int more;
        do {
          if (in >= inputLen) {
            return false;
          }
          more = input[in++] & 0xFF;
          literals += more;
        } while (more == 0xFF);
      }
      final int copied = Math.min(literals, wanted - out);
      if (copied > inputLen - in) {
        return false;
      }
      System.arraycopy(input, in, output, out, copied);
      in += literals;
      out += copied;
      if (out == wanted) {
        break;
      }
      if (in > inputLen - 2) {
        return false;
      }
      final int distance = readInputShort(input, in);
      in += 2;
      int length = token & 0x0F;
      if (length == 15) {
        int more;
        do {
          if (in >= inputLen) {
            return false;
          }
          more = input[in++] & 0xFF;
          length += more;
        } while (more == 0xFF);
      }
      if (distance == 0 || distance > out) {
        return false;
      }
      final int end = Math.min(length + MIN_MATCH, wanted - out) + out;
      for (int from = out - distance; out < end; from++, out++) {
        output[out] = output[from];
      }
    }
    return true;
  }

  /**
   * Hottest decode path — both output and input have ≥ 16 byte tail slack. Per-token input-bound
   * checks are elided; wildCopy8 overshoots harmlessly into slack.
   *
   * <p>
   * Loop is split into hot + tail regimes by precomputing {@code safeLimit = uncompressed - 64}. The
   * hot loop's top-of-iteration invariant {@code outPos <= safeLimit} guarantees at least 64 B of
   * tail slack, which lets us elide the per-token {@code outPos + litLen + 16 <= uncompressed} and
   * {@code outPos + matchLen + 16 <= uncompressed} checks entirely. Saves one branch per token and
   * typically 1-2 cycles per iteration. The 64-B slack covers: literal ≤ 15 + matchLen ≤ 19 + 16-byte
   * stride overshoot ≤ 50 B, with headroom.
   */
  private static int decodeCoreFast(final byte[] input, final int inputStart, final MemorySegment dst,
      final long dstOffset, final int uncompressed) {
    int inPos = inputStart;
    int outPos = 0;
    // Hot regime: 64 B of tail slack guaranteed.
    final int safeLimit = uncompressed - 64;

    // ───── Hot loop. ───────────────────────────────────────────────────
    while (outPos <= safeLimit) {
      final int token = input[inPos++] & 0xFF;
      int litLen = token >>> 4;
      int matchLen = token & 0x0F;

      if (litLen == 15) {
        int b;
        do {
          b = input[inPos++] & 0xFF;
          litLen += b;
        } while (b == 0xFF);
        // Large literal — may push past safeLimit. Break to tail loop.
        if (outPos + litLen > safeLimit) {
          final long dstBaseOff = dstOffset + outPos;
          if (outPos + litLen > uncompressed) {
            throw new IllegalStateException("SirixLZ77Codec: literal would overrun output");
          }
          if (outPos + litLen + 16 <= uncompressed) {
            int i = 0;
            do {
              dst.set(LE_LONG, dstBaseOff + i, readInputLong(input, inPos + i));
              i += 8;
            } while (i < litLen);
          } else {
            for (int k = 0; k < litLen; k++) {
              dst.set(BYTE, dstBaseOff + k, input[inPos + k]);
            }
          }
          inPos += litLen;
          outPos += litLen;
          if (outPos == uncompressed)
            break;
          // Fall through to the match section normally.
        } else {
          // Literal fits in slack — wildCopy.
          final long dstBaseOff0 = dstOffset + outPos;
          int i = 0;
          do {
            dst.set(LE_LONG, dstBaseOff0 + i, readInputLong(input, inPos + i));
            i += 8;
          } while (i < litLen);
          inPos += litLen;
          outPos += litLen;
        }
      } else if (litLen > 0) {
        // Common short-literal path: <=14 bytes, always fits in 16-byte slack.
        final long dstBaseOff0 = dstOffset + outPos;
        dst.set(LE_LONG, dstBaseOff0, readInputLong(input, inPos));
        if (litLen > 8) {
          dst.set(LE_LONG, dstBaseOff0 + 8L, readInputLong(input, inPos + 8));
        }
        inPos += litLen;
        outPos += litLen;
      }

      if (outPos == uncompressed)
        break;

      // Distance (2 B LE).
      final int dist = readInputShort(input, inPos);
      inPos += 2;

      if (matchLen == 15) {
        int b;
        do {
          b = input[inPos++] & 0xFF;
          matchLen += b;
        } while (b == 0xFF);
      }
      matchLen += MIN_MATCH;

      final int srcOff = outPos - dist;
      if (srcOff < 0 || dist == 0) {
        throw new IllegalStateException("SirixLZ77Codec: invalid distance " + dist);
      }

      // Match copy. Wild-overshoot is safe while outPos + matchLen + 16 <=
      // uncompressed. In hot regime outPos <= safeLimit = uncompressed - 64,
      // so for matchLen <= 48 we're unconditionally safe.
      if (matchLen <= 48) {
        if (dist >= 8) {
          // Non-overlapping 8-byte stride.
          final long srcBaseL = dstOffset + srcOff;
          final long dstBaseL = dstOffset + outPos;
          dst.set(LE_LONG, dstBaseL, dst.get(LE_LONG, srcBaseL));
          if (matchLen > 8) {
            dst.set(LE_LONG, dstBaseL + 8L, dst.get(LE_LONG, srcBaseL + 8L));
            if (matchLen > 16) {
              int i = 16;
              do {
                dst.set(LE_LONG, dstBaseL + i, dst.get(LE_LONG, srcBaseL + i));
                i += 8;
              } while (i < matchLen);
            }
          }
        } else if (dist == 1 || dist == 2 || dist == 4) {
          // Short-distance splat — pattern period divides 8.
          final long dstBaseL = dstOffset + outPos;
          final long pattern;
          if (dist == 1) {
            final long b = dst.get(BYTE, dstOffset + srcOff) & 0xFFL;
            long p = b | (b << 8);
            p |= p << 16;
            pattern = p | (p << 32);
          } else if (dist == 2) {
            final long s = dst.get(LE_SHORT, dstOffset + srcOff) & 0xFFFFL;
            long p = s | (s << 16);
            pattern = p | (p << 32);
          } else {
            final long ii = dst.get(LE_INT, dstOffset + srcOff) & 0xFFFFFFFFL;
            pattern = ii | (ii << 32);
          }
          dst.set(LE_LONG, dstBaseL, pattern);
          if (matchLen > 8) {
            dst.set(LE_LONG, dstBaseL + 8L, pattern);
            if (matchLen > 16) {
              int i = 16;
              do {
                dst.set(LE_LONG, dstBaseL + i, pattern);
                i += 8;
              } while (i < matchLen);
            }
          }
        } else {
          // Overlapping dist in {3, 5, 6, 7}: byte-by-byte, ~8 % of matches.
          final long srcBaseB = dstOffset + srcOff;
          final long dstBaseB = dstOffset + outPos;
          for (int k = 0; k < matchLen; k++) {
            dst.set(BYTE, dstBaseB + k, dst.get(BYTE, srcBaseB + k));
          }
        }
      } else {
        // Very long match near tail — safe byte copy.
        if (outPos + matchLen > uncompressed) {
          throw new IllegalStateException("SirixLZ77Codec: match would overrun output");
        }
        final long srcBaseB = dstOffset + srcOff;
        final long dstBaseB = dstOffset + outPos;
        for (int k = 0; k < matchLen; k++) {
          dst.set(BYTE, dstBaseB + k, dst.get(BYTE, srcBaseB + k));
        }
      }
      outPos += matchLen;
    }

    // ───── Tail loop: full bounds checks. ──────────────────────────────
    while (outPos < uncompressed) {
      final int token = input[inPos++] & 0xFF;
      int litLen = token >>> 4;
      int matchLen = token & 0x0F;

      if (litLen == 15) {
        int b;
        do {
          b = input[inPos++] & 0xFF;
          litLen += b;
        } while (b == 0xFF);
      }

      if (litLen > 0) {
        if (outPos + litLen + 16 <= uncompressed) {
          final long dstBaseOff0 = dstOffset + outPos;
          int i = 0;
          do {
            dst.set(LE_LONG, dstBaseOff0 + i, readInputLong(input, inPos + i));
            i += 8;
          } while (i < litLen);
        } else {
          if (outPos + litLen > uncompressed) {
            throw new IllegalStateException("SirixLZ77Codec: literal would overrun output");
          }
          final long dstBaseOff = dstOffset + outPos;
          for (int k = 0; k < litLen; k++) {
            dst.set(BYTE, dstBaseOff + k, input[inPos + k]);
          }
        }
        inPos += litLen;
        outPos += litLen;
      }

      if (outPos == uncompressed)
        break;

      final int dist = readInputShort(input, inPos);
      inPos += 2;

      if (matchLen == 15) {
        int b;
        do {
          b = input[inPos++] & 0xFF;
          matchLen += b;
        } while (b == 0xFF);
      }
      matchLen += MIN_MATCH;

      if (outPos + matchLen > uncompressed) {
        throw new IllegalStateException("SirixLZ77Codec: match would overrun output");
      }
      final int srcOff = outPos - dist;
      if (srcOff < 0 || dist == 0) {
        throw new IllegalStateException("SirixLZ77Codec: invalid distance " + dist);
      }

      if (outPos + matchLen + 16 <= uncompressed && dist >= 8) {
        final long srcBaseL = dstOffset + srcOff;
        final long dstBaseL = dstOffset + outPos;
        int i = 0;
        do {
          dst.set(LE_LONG, dstBaseL + i, dst.get(LE_LONG, srcBaseL + i));
          i += 8;
        } while (i < matchLen);
      } else if (outPos + matchLen + 16 <= uncompressed && (dist == 1 || dist == 2 || dist == 4)) {
        final long dstBaseL = dstOffset + outPos;
        final long pattern;
        if (dist == 1) {
          final long b = dst.get(BYTE, dstOffset + srcOff) & 0xFFL;
          long p = b | (b << 8);
          p |= p << 16;
          pattern = p | (p << 32);
        } else if (dist == 2) {
          final long s = dst.get(LE_SHORT, dstOffset + srcOff) & 0xFFFFL;
          long p = s | (s << 16);
          pattern = p | (p << 32);
        } else {
          final long ii = dst.get(LE_INT, dstOffset + srcOff) & 0xFFFFFFFFL;
          pattern = ii | (ii << 32);
        }
        int i = 0;
        do {
          dst.set(LE_LONG, dstBaseL + i, pattern);
          i += 8;
        } while (i < matchLen);
      } else {
        final long srcBaseB = dstOffset + srcOff;
        final long dstBaseB = dstOffset + outPos;
        for (int k = 0; k < matchLen; k++) {
          dst.set(BYTE, dstBaseB + k, dst.get(BYTE, srcBaseB + k));
        }
      }
      outPos += matchLen;
    }
    return outPos;
  }

  /**
   * Safe decode variant with full input bounds checking per token. Used when the caller's input
   * byte[] has &lt; 16 bytes of trailing slack (e.g., small test inputs where the buffer is exactly
   * sized), and by {@link #decodeChecked} for frames that may be corrupt.
   */
  private static int decodeCoreSafe(final byte[] input, final int inputStart, final int inEnd, final MemorySegment dst,
      final long dstOffset, final int uncompressed) {
    int inPos = inputStart;
    int outPos = 0;

    while (outPos < uncompressed) {
      if (inPos >= inEnd) {
        throw new IllegalStateException("SirixLZ77Codec: input exhausted mid-stream");
      }
      final int token = input[inPos++] & 0xFF;
      int litLen = token >>> 4;
      int matchLen = token & 0x0F;

      if (litLen == 15) {
        int b;
        do {
          if (inPos >= inEnd) {
            throw new IllegalStateException("SirixLZ77Codec: varint overrun");
          }
          b = input[inPos++] & 0xFF;
          if ((long) litLen + b > uncompressed - outPos) {
            throw new IllegalStateException("SirixLZ77Codec: literal would overrun output");
          }
          litLen += b;
        } while (b == 0xFF);
      }

      if (litLen > 0) {
        if (outPos + litLen + 16 <= uncompressed && inPos + litLen + 16 <= inEnd) {
          final long dstBaseOff0 = dstOffset + outPos;
          int i = 0;
          do {
            dst.set(LE_LONG, dstBaseOff0 + i, readInputLong(input, inPos + i));
            i += 8;
          } while (i < litLen);
        } else {
          if (outPos + litLen > uncompressed) {
            throw new IllegalStateException("SirixLZ77Codec: literal would overrun output");
          }
          if (inPos + litLen > inEnd) {
            throw new IllegalStateException("SirixLZ77Codec: literal would overrun input");
          }
          final long dstBaseOff = dstOffset + outPos;
          for (int k = 0; k < litLen; k++) {
            dst.set(BYTE, dstBaseOff + k, input[inPos + k]);
          }
        }
        inPos += litLen;
        outPos += litLen;
      }

      if (outPos == uncompressed)
        break;

      if (inPos + 2 > inEnd) {
        throw new IllegalStateException("SirixLZ77Codec: distance would overrun input");
      }
      final int dist = readInputShort(input, inPos);
      inPos += 2;

      if (matchLen == 15) {
        int b;
        do {
          if (inPos >= inEnd) {
            throw new IllegalStateException("SirixLZ77Codec: varint overrun");
          }
          b = input[inPos++] & 0xFF;
          if ((long) matchLen + b + MIN_MATCH > uncompressed - outPos) {
            throw new IllegalStateException("SirixLZ77Codec: match would overrun output");
          }
          matchLen += b;
        } while (b == 0xFF);
      }
      matchLen += MIN_MATCH;

      if (outPos + matchLen > uncompressed) {
        throw new IllegalStateException("SirixLZ77Codec: match would overrun output");
      }
      final int srcOff = outPos - dist;
      if (srcOff < 0 || dist == 0) {
        throw new IllegalStateException("SirixLZ77Codec: invalid distance " + dist);
      }

      if (outPos + matchLen + 16 <= uncompressed && dist >= 8) {
        final long srcBaseL = dstOffset + srcOff;
        final long dstBaseL = dstOffset + outPos;
        int i = 0;
        do {
          dst.set(LE_LONG, dstBaseL + i, dst.get(LE_LONG, srcBaseL + i));
          i += 8;
        } while (i < matchLen);
      } else if (outPos + matchLen + 16 <= uncompressed && (dist == 1 || dist == 2 || dist == 4)) {
        final long dstBaseL = dstOffset + outPos;
        final long pattern;
        if (dist == 1) {
          final long b = dst.get(BYTE, dstOffset + srcOff) & 0xFFL;
          long p = b | (b << 8);
          p |= p << 16;
          pattern = p | (p << 32);
        } else if (dist == 2) {
          final long s = dst.get(LE_SHORT, dstOffset + srcOff) & 0xFFFFL;
          long p = s | (s << 16);
          pattern = p | (p << 32);
        } else {
          final long ii = dst.get(LE_INT, dstOffset + srcOff) & 0xFFFFFFFFL;
          pattern = ii | (ii << 32);
        }
        int i = 0;
        do {
          dst.set(LE_LONG, dstBaseL + i, pattern);
          i += 8;
        } while (i < matchLen);
      } else {
        final long srcBaseB = dstOffset + srcOff;
        final long dstBaseB = dstOffset + outPos;
        for (int k = 0; k < matchLen; k++) {
          dst.set(BYTE, dstBaseB + k, dst.get(BYTE, srcBaseB + k));
        }
      }
      outPos += matchLen;
    }
    return outPos;
  }

  // ══════════════════════════════════════════════════════════════════ varint

  private static int writeVarint(final byte[] output, final int offset, int value) {
    int pos = offset;
    while ((value & ~0x7F) != 0) {
      output[pos++] = (byte) ((value & 0x7F) | 0x80);
      value >>>= 7;
    }
    output[pos++] = (byte) value;
    return pos;
  }

  /**
   * Reads a varint into a packed {@code long}: high 32 bits = new position, low 32 bits = value.
   * Avoids the per-call {@code long[]} allocation.
   */
  private static long readVarintPacked(final byte[] input, final int offset) {
    int pos = offset;
    int result = 0;
    int shift = 0;
    while (true) {
      final byte b = input[pos++];
      result |= (b & 0x7F) << shift;
      if ((b & 0x80) == 0)
        break;
      shift += 7;
      if (shift > 28)
        throw new IllegalStateException("varint too long");
    }
    return ((long) pos << 32) | (result & 0xFFFFFFFFL);
  }

  /**
   * The same packed result bounded by the frame, for {@link #decodeChecked}. The five-byte cap keeps
   * the declared size non-negative, so no caller can be handed a size it cannot bound.
   */
  private static long readVarintPacked(final byte[] input, final int offset, final int end) {
    int position = offset;
    int result = 0;
    for (int shift = 0; shift <= 28; shift += 7) {
      if (position == end) {
        throw new IllegalStateException("SirixLZ77Codec: truncated varint");
      }
      final int value = input[position++] & 0xFF;
      if (shift == 28 && (value & 0xF8) != 0) {
        throw new IllegalStateException("SirixLZ77Codec: varint length overflow");
      }
      result |= (value & 0x7F) << shift;
      if ((value & 0x80) == 0) {
        return ((long) position << 32) | result;
      }
    }
    throw new IllegalStateException("SirixLZ77Codec: varint too long");
  }
}
