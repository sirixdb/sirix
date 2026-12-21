package io.sirix.io;

import java.lang.foreign.Arena;
import java.lang.foreign.FunctionDescriptor;
import java.lang.foreign.Linker;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.SymbolLookup;
import java.lang.foreign.ValueLayout;
import java.lang.invoke.MethodHandle;
import java.nio.file.Path;
import org.jspecify.annotations.Nullable;

/**
 * Optional unseeded libxxhash adapter for FileChannel checksums. No library search or extraction.
 */
@FunctionalInterface
interface NativePageChecksum {
  long hash(MemorySegment input);

  static @Nullable NativePageChecksum load(final @Nullable String library) {
    if (library == null || !"Linux".equals(System.getProperty("os.name"))
        || ValueLayout.ADDRESS.byteSize() != Long.BYTES)
      return null;
    try {
      final Path path = Path.of(library);
      if (!path.isAbsolute())
        return null;
      final var symbols = SymbolLookup.libraryLookup(path, Arena.ofAuto());
      final var function = symbols.findOrThrow("XXH3_64bits");
      return verified(input -> invoke(function, input));
    } catch (RuntimeException | LinkageError unavailable) {
      // Only initialization may fall back. Once selected, never retry a failed page verification.
      return null;
    }
  }

  /**
   * Exercise every XXH3 length branch with nonzero data before trusting an installed implementation.
   */
  static @Nullable NativePageChecksum verified(final NativePageChecksum candidate) {
    try (var arena = Arena.ofConfined()) {
      final byte[] bytes = new byte[1025];
      // Position-dependent data, so a candidate that reorders or ignores bytes disagrees. The
      // complement keeps the first byte nonzero, which the shortest probe needs to say anything.
      for (int i = 0; i < bytes.length; i++)
        bytes[i] = (byte) ~i;
      final var input = arena.allocateFrom(ValueLayout.JAVA_BYTE, bytes);
      for (int size : new int[] {1, 4, 7, 9, 16, 17, 33, 65, 97, 128, 129, 161, 240, 241, bytes.length}) {
        if (candidate.hash(input.asSlice(0, size)) != HashAlgorithm.XXH3.computeHashLong(bytes, 0, size))
          return null;
      }
      return candidate;
    }
  }

  /** Only the call signature may be preinitialized by an optimized native image. */
  final class ChecksumCall {
    private static final MethodHandle HANDLE =
        Linker.nativeLinker()
              .downcallHandle(FunctionDescriptor.of(ValueLayout.JAVA_LONG, ValueLayout.ADDRESS, ValueLayout.JAVA_LONG));

    private ChecksumCall() {}
  }

  private static long invoke(final MemorySegment function, final MemorySegment input) {
    try {
      // Pass the segment, never its raw address. The linker keeps its scope live through the call.
      return (long) ChecksumCall.HANDLE.invokeExact(function, input, input.byteSize());
    } catch (RuntimeException | Error failure) {
      throw failure;
    } catch (Throwable unexpected) {
      throw new IllegalStateException("XXH3 downcall failed", unexpected);
    }
  }
}
