package io.sirix.page;

import com.github.benmanes.caffeine.cache.Caffeine;
import com.sun.management.ThreadMXBean;
import io.sirix.access.ResourceConfiguration;
import io.sirix.budget.ZeroAllocationBudget;
import io.sirix.budget.ZeroAllocationBudget.Lane;
import io.sirix.cache.Allocators;
import io.sirix.index.IndexType;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.index.hot.page.HOTProjectionImage;
import io.sirix.io.PageHasher;
import io.sirix.io.bytepipe.ByteHandlerPipeline;
import io.sirix.io.memorymapped.MMFileReader;
import io.sirix.node.ByteArrayBytesIn;
import io.sirix.node.MemorySegmentBytesIn;
import io.sirix.node.MemorySegmentBytesOut;
import io.sirix.settings.VersioningType;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.lang.management.ManagementFactory;
import java.nio.ByteBuffer;
import java.util.Arrays;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Clean-fork allocation gate: writing, loading, caching and selecting from a HOT leaf allocate no
 * more than they did for the slot form the sections replaced, and the writer and the lookup in a
 * loaded leaf allocate nothing at all (CONV-306, FMT-230).
 */
final class HOTLeafCodecAllocationTest {
  private static final int ITERATIONS = 4096;
  /** The operations that allocate nothing at all: the leaf writer and the lookup in a loaded leaf. */
  private static final int[] ZERO_ALLOCATION_OPERATIONS = {3, 6};
  /** Entries in the fixture leaf. */
  private static final int ENTRIES = 32;
  /**
   * Bytes per operation of the slot form on the same leaf and in the same lane, for one-byte and for
   * nine-byte keys: this test's raw arm at the last revision that had it (e3fb06d68). The narrow
   * lane has its own bounds only where vector code allocated.
   */
  private static final int[] SLOT_FORM_ONE_BYTE_KEYS = {4424, 4424, 168, 0, 168, 784, 0, 2496};
  private static final int[] SLOT_FORM_NINE_BYTE_KEYS = {4456, 4456, 168, 0, 168, 792, 0, 2504};
  private static volatile Object result;
  private static volatile long checksum;

  @ParameterizedTest
  @CsvSource({"false, 1", "true, 1", "false, 9", "true, 9"})
  void noOperationAllocatesMoreThanTheSlotFormDid(final boolean repeated, final int keyBytes) {
    final var platform = ManagementFactory.getThreadMXBean();
    assumeTrue(platform instanceof ThreadMXBean);
    final ThreadMXBean bean = (ThreadMXBean) platform;
    assumeTrue(bean.isThreadAllocatedMemorySupported());
    bean.setThreadAllocatedMemoryEnabled(true);
    Allocators.getInstance().init(1L << 30);
    try (Fixture fixture = new Fixture(repeated, keyBytes)) {
      final long thread = Thread.currentThread().threadId();
      final StringBuilder failures = new StringBuilder();
      final int[] bounds = keyBytes == 1
          ? SLOT_FORM_ONE_BYTE_KEYS
          : SLOT_FORM_NINE_BYTE_KEYS;
      for (int operation = 0; operation < bounds.length; operation++) {
        long least = Long.MAX_VALUE;
        // Enough invocations to compile the operation before the measured passes.
        for (int pass = 0; pass < 14; pass++) {
          final long bytes = measure(fixture, operation, bean, thread);
          if (pass >= 11) {
            least = Math.min(least, bytes);
          }
        }
        System.out.printf("codecAllocation repeated=%s keyBytes=%d operation=%d bytes=%d bound=%d%n", repeated, keyBytes,
            operation, least / ITERATIONS, bounds[operation]);
        if (least > (long) bounds[operation] * ITERATIONS) {
          failures.append("operation ")
                  .append(operation)
                  .append(": ")
                  .append(least)
                  .append(" bytes for ")
                  .append(ITERATIONS)
                  .append(" operations, bound ")
                  .append(bounds[operation])
                  .append(" each\n");
        }
      }
      assertTrue(failures.isEmpty(), failures.toString());
    }
  }

  /**
   * The exact-zero half of the gate, measured on {@link ZeroAllocationBudget} in its drained top-tier
   * lane (CONV-306): both zeros hold only in top-tier code.
   */
  @ParameterizedTest
  @CsvSource({"false, 1", "true, 1", "false, 9", "true, 9"})
  void theWriterAndTheLookupAllocateNothing(final boolean repeated, final int keyBytes) throws Exception {
    Allocators.getInstance().init(1L << 30);
    try (Fixture fixture = new Fixture(repeated, keyBytes)) {
      for (final int operation : ZERO_ALLOCATION_OPERATIONS) {
        ZeroAllocationBudget.assertAllocatesNothing(Lane.DRAINED_TOP_TIER, "operation " + operation,
            ITERATIONS, 3, (operations, plantedObjects) -> {
              long ran = 0;
              for (int i = 0; i < operations; i++) {
                fixture.run(operation);
                ran++;
                if (i < plantedObjects) {
                  ZeroAllocationBudget.plant();
                }
              }
              return ran;
            });
      }
    }
  }

  private static long measure(final Fixture fixture, final int operation, final ThreadMXBean bean,
      final long thread) {
    final long before = bean.getThreadAllocatedBytes(thread);
    for (int i = 0; i < ITERATIONS; i++) {
      fixture.run(operation);
    }
    return bean.getThreadAllocatedBytes(thread) - before;
  }

  private static final class Fixture implements AutoCloseable {
    private final ResourceConfiguration config =
        new ResourceConfiguration.Builder("codec-allocation").versioningApproach(VersioningType.FULL).build();
    private final Arena arena = Arena.ofConfined();
    private final HOTLeafPage page = new HOTLeafPage(7, 3, IndexType.PROJECTION);
    private final MemorySegmentBytesOut output = MemorySegmentBytesOut.synchronousScratch(128 * 1024);
    private final byte[] key;
    private final ByteArrayBytesIn input;
    private final MemorySegment wire;
    private final MemorySegmentBytesIn nativeInput;
    private final HOTLeafPage cached;
    private final ByteBuffer buffer;
    private final PageReference reference;
    private final HOTProjectionImage image;
    private final MMFileReader reader = new MMFileReader(MemorySegment.NULL, MemorySegment.NULL,
        new ByteHandlerPipeline(), SerializationType.DATA, new PagePersister(), Caffeine.newBuilder().build(), null);

    private Fixture(final boolean repeated, final int keyBytes) {
      key = new byte[keyBytes];
      Arrays.fill(key, (byte) 9);
      key[keyBytes - 1] = 17;
      final byte[] value = new byte[128];
      if (repeated) {
        for (int i = 0; i < value.length; i++) {
          value[i] = (byte) (i % 17 + 1);
        }
      }
      for (int i = 0; i < ENTRIES; i++) {
        final byte[] entryKey = key.clone();
        entryKey[keyBytes - 1] = (byte) i;
        assertTrue(page.put(entryKey, value));
      }
      final byte[] bytes = HOTLeafFrames.write(config, page);
      input = new ByteArrayBytesIn(bytes);
      buffer = ByteBuffer.wrap(bytes);
      wire = arena.allocate(bytes.length);
      MemorySegment.copy(bytes, 0, wire, ValueLayout.JAVA_BYTE, 0, bytes.length);
      nativeInput = new MemorySegmentBytesIn(wire);
      nativeInput.position(1);
      cached = (HOTLeafPage) PageKind.HOT_LEAF_PAGE.deserializePage(config, nativeInput, SerializationType.DATA);
      assertTrue(cached.hasPackedBody());
      reference = new PageReference().setKey(7);
      reference.setHash(PageHasher.compute(bytes));
      input.position(1);
      image = HOTProjectionImage.copyIfFits(input);
      image.prepareForCache();
      for (int ordinal = 0; ordinal < ENTRIES; ordinal++) {
        final byte[] entryKey = key.clone();
        entryKey[keyBytes - 1] = (byte) ordinal;
        assertEquals(ordinal, cached.findEntry(entryKey));
        assertArrayEquals(value, cached.getValue(ordinal));
        assertArrayEquals(value, image.select(entryKey, 0).value());
      }
    }

    private void run(final int operation) {
      switch (operation) {
        case 0 -> {
          input.position(1);
          result = HOTProjectionImage.copyIfFits(input);
        }
        case 1 -> result = HOTProjectionImage.copyVerifiedFrame(buffer, reference, config);
        case 2 -> {
          input.position(1);
          result = PageKind.deserializeHOTProjectionEntry(input, key, 0);
        }
        case 4 -> result = image.select(key, 0);
        case 3 -> {
          output.clear();
          PageKind.HOT_LEAF_PAGE.serializePage(config, output, page, SerializationType.DATA);
          checksum = output.position();
        }
        case 5 -> {
          nativeInput.position(1);
          try (HOTLeafPage decoded = (HOTLeafPage) PageKind.deserializeHOTLeafFragment(nativeInput)) {
            // Materialized pages escape to their reader/cache in production.
            result = decoded;
            checksum = decoded.getUsedSlotsSize();
          }
        }
        case 6 -> checksum = cached.findEntry(key);
        case 7 -> {
          try (HOTLeafPage decoded = (HOTLeafPage) reader.deserializeFromSegment(config, wire)) {
            result = decoded;
            checksum = decoded.getActualMemorySize();
          } catch (final IOException failure) {
            throw new UncheckedIOException(failure);
          }
        }
        default -> throw new AssertionError(operation);
      }
    }

    @Override
    public void close() {
      reader.close();
      output.close();
      cached.close();
      page.close();
      arena.close();
    }
  }
}
