/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.cache;

import io.sirix.JsonTestHelper;
import io.sirix.JsonTestHelper.PATHS;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.DatabaseNotifications;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.InternalResourceSession;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.exception.SirixThreadedException;
import io.sirix.index.IndexType;
import io.sirix.index.hot.cache.HOTLookupCache;
import io.sirix.index.hot.cache.HOTLookupKey;
import io.sirix.index.hot.cache.HOTMiniPageCache;
import io.sirix.index.hot.page.HOTLeafEntry;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.index.hot.page.HOTMiniPage;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.OverflowPage;
import io.sirix.page.OverflowTraceAccess;
import io.sirix.page.PageReference;
import io.sirix.page.StoredOverflowPages;
import io.sirix.service.InsertPosition;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.VersioningType;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;

/**
 * Traces of the real classes for the models in {@code ../../spec}. Usage:
 * {@code ReaderPageSafetyTraces DIRECTORY TRACES SEED}. Nothing in the product is changed or replaced.
 */
public final class ReaderPageSafetyTraces {

  private static final int WARM_UP = 3_000;
  private static final long KIB64 = 64L << 10;

  private final Path directory;
  private final int traces;
  private final SplittableRandom random;

  private ReaderPageSafetyTraces(final Path directory, final int traces, final long seed) {
    this.directory = directory;
    this.traces = traces;
    this.random = new SplittableRandom(seed);
  }

  public static void main(final String[] arguments) throws Exception {
    final ReaderPageSafetyTraces harness =
        new ReaderPageSafetyTraces(Path.of(arguments[0]), Integer.parseInt(arguments[1]), Long.parseLong(arguments[2]));
    Allocators.getInstance().init(1L << 30);
    harness.guards("hot");
    harness.guards("record");
    harness.stamps();
    harness.slots();
    harness.cache();
    harness.overflow(true);
    harness.overflow(false);
    harness.fragments();
    harness.sessionClose();
    harness.writerClose();
    harness.miniPages();
    harness.lookups();
    harness.removal();
  }

  @FunctionalInterface
  private interface Trace {
    void run(TraceRecorder recorder) throws Exception;
  }

  /** The first runs compile the code under test and are thrown away. */
  private void record(final String name, final int warmUp, final Trace trace) throws Exception {
    try (TraceRecorder discarded = new TraceRecorder(directory.resolve(name + ".warm"))) {
      for (int i = 0; i < warmUp; i++) {
        trace.run(discarded);
      }
    }
    directory.resolve(name + ".warm").toFile().delete();
    try (TraceRecorder recorder = new TraceRecorder(directory.resolve(name + ".ndjson"))) {
      for (int i = 0; i < traces; i++) {
        trace.run(recorder);
      }
    }
    System.out.println(name + ": " + traces + " traces");
  }

  private static void pause(final int spins) {
    for (int i = 0; i < spins; i++) {
      Thread.onSpinWait();
    }
  }

  private int[] pauses(final int count) {
    final int[] pauses = new int[count];
    for (int i = 0; i < count; i++) {
      pauses[i] = random.nextInt(4) == 0
          ? random.nextInt(60)
          : random.nextInt(4);
    }
    return pauses;
  }

  private static ResourceConfiguration configuration() {
    return new ResourceConfiguration.Builder("traces").build();
  }

  // ------------------------------------------------------------------------------- PageGuards

  private void guards(final String kind) throws Exception {
    final ResourceConfiguration configuration = configuration();
    record("guards_" + kind, WARM_UP, recorder -> {
      final AtomicInteger freed = new AtomicInteger();
      final CacheablePage page = kind.equals("hot")
          ? new HOTLeafPage(1L, 1, IndexType.CAS, MemorySegment.ofArray(new byte[64]), freed::incrementAndGet,
              new char[4], 0, 0)
          : new KeyValueLeafPage(1L, IndexType.DOCUMENT, configuration, 1, null, null);
      final Map<String, TraceRecorder.Script> scripts = new LinkedHashMap<>();
      for (final String reader : List.of("r1", "r2", "r3")) {
        final int[] pauses = pauses(6);
        scripts.put(reader, log -> {
          for (int i = 0; i < 6; i += 2) {
            pause(pauses[i]);
            if (log.record("acquire", 0, () -> page.acquireGuard()
                ? 1
                : 0) == 1) {
              pause(pauses[i + 1]);
              log.record("release", 0, () -> {
                page.releaseGuard();
                return 1;
              });
            }
          }
        });
      }
      final int delay = random.nextInt(300);
      scripts.put("e1", log -> {
        pause(delay);
        log.record("retire", 0, () -> {
          page.retire();
          return 1;
        });
      });
      final Map<String, TraceRecorder.Log> logs = TraceRecorder.run(scripts);
      final int releases = kind.equals("hot")
          ? freed.get()
          : page.isClosed()
              ? 1
              : 0;
      recorder.write(logs, "{\"guard\":" + page.getGuardCount() + ",\"orphan\":" + orphaned(page) + ",\"closed\":"
          + page.isClosed() + ",\"freed\":" + releases + "}");
    });
  }

  private static boolean orphaned(final CacheablePage page) {
    return page instanceof HOTLeafPage leaf
        ? leaf.isOrphaned()
        : ((KeyValueLeafPage) page).isOrphaned();
  }

  // -------------------------------------------------------------------------------- StampRead

  private void stamps() throws Exception {
    final FrameSlotAllocator allocator = FrameSlotAllocator.getInstance();
    record("stamp", WARM_UP, recorder -> {
      final HOTLeafPage leaf = new HOTLeafPage(1L, 1, IndexType.CAS);
      final MemorySegment bytes = leaf.slots();
      final long second = bytes.byteSize() - Long.BYTES;
      bytes.set(ValueLayout.JAVA_LONG_UNALIGNED, 0, 0L);
      bytes.set(ValueLayout.JAVA_LONG_UNALIGNED, second, 0L);
      final long address = bytes.address();
      final long size = bytes.byteSize();
      final Map<String, TraceRecorder.Script> scripts = new LinkedHashMap<>();
      for (final String reader : List.of("r1", "r2")) {
        final int[] pauses = pauses(4);
        scripts.put(reader, log -> {
          for (int i = 0; i < 4; i++) {
            pause(pauses[i]);
            log.record("read", 0, () -> {
              final long binding = leaf.readStampBinding();
              final long stamp = leaf.readStamp();
              if ((stamp & 1L) != 0 || (binding & 1L) != 0) {
                return 0;
              }
              final long first = bytes.get(ValueLayout.JAVA_LONG_UNALIGNED, 0);
              final long last = bytes.get(ValueLayout.JAVA_LONG_UNALIGNED, second);
              if (!leaf.validateStamp(binding, stamp)) {
                return 0;
              }
              return first == 0 && last == 0
                  ? 1
                  : 2;
            });
          }
        });
      }
      final int[] pauses = pauses(4);
      final List<MemorySegment> strays = new ArrayList<>();
      final AtomicInteger eras = new AtomicInteger();
      scripts.put("owner", log -> {
        pause(pauses[0]);
        log.record("close", 0, () -> {
          leaf.retire();
          return 1;
        });
        for (int era = 1; era <= 2; era++) {
          pause(pauses[era]);
          final MemorySegment[] frame = new MemorySegment[1];
          final int value = era;
          final int got = log.record("own", era, () -> {
            for (int attempt = 0; attempt < 8; attempt++) {
              final MemorySegment candidate = allocator.allocate(size);
              if (candidate.address() == address) {
                candidate.set(ValueLayout.JAVA_LONG_UNALIGNED, 0, value);
                candidate.set(ValueLayout.JAVA_LONG_UNALIGNED, second, value);
                frame[0] = candidate;
                return 1;
              }
              strays.add(candidate);
            }
            return 0;
          });
          if (got == 0) {
            return;
          }
          eras.incrementAndGet();
          log.record("disown", era, () -> {
            allocator.release(frame[0]);
            return 1;
          });
        }
      });
      final Map<String, TraceRecorder.Log> logs = TraceRecorder.run(scripts);
      for (final MemorySegment stray : strays) {
        allocator.release(stray);
      }
      recorder.write(logs, "{\"era\":" + eras.get() + ",\"closed\":" + leaf.isClosed() + "}");
    });
  }

  // ------------------------------------------------------------------------------- FrameSlots

  /**
   * A frame budget of four units of 128 KiB. Class 1 has frames of one unit, class 2 frames of two, so three
   * threads with a frame each can exhaust it and have to transfer or wait.
   */
  private void slots() throws Exception {
    final long unit = 128L << 10;
    // Page frames get the budget without the share of aggregations.
    final long budget = 4 * unit * AggregationBudget.DIVISOR / (AggregationBudget.DIVISOR - 1) + 4096;
    record("slots", 300, recorder -> {
      final FrameSlotAllocator allocator = new FrameSlotAllocator(budget);
      final int[] classes = {0, FrameSlotAllocator.indexForSize(unit), FrameSlotAllocator.indexForSize(2 * unit)};
      final Map<String, TraceRecorder.Script> scripts = new LinkedHashMap<>();
      for (final String thread : List.of("t1", "t2", "t3")) {
        final int[] pauses = pauses(4);
        final int[] choices = {1 + random.nextInt(2), 1 + random.nextInt(2)};
        scripts.put(thread, log -> {
          for (int i = 0; i < 2; i++) {
            final int choice = choices[i];
            final MemorySegment[] frame = new MemorySegment[1];
            pause(pauses[2 * i]);
            log.record("alloc", choice, () -> {
              frame[0] = allocator.allocate(choice * unit);
              return 1 + (int) allocator.slotCoordinates(frame[0]);
            });
            pause(pauses[2 * i + 1]);
            log.record("free", choice, () -> {
              allocator.release(frame[0]);
              return 0;
            });
          }
        });
      }
      final Map<String, TraceRecorder.Log> logs = TraceRecorder.run(scripts);
      final StringBuilder state = new StringBuilder("{\"committed\":" + allocator.nonExecutionCommittedBytes() / unit);
      for (int c = 1; c <= 2; c++) {
        state.append(",\"recycled").append(c).append("\":").append(allocator.recycledSlotBitCount(classes[c]))
             .append(",\"credit").append(c).append("\":").append(allocator.recycledSlotCount(classes[c]))
             .append(",\"minted").append(c).append("\":").append(allocator.mintedSlotCount(classes[c]))
             .append(",\"returned").append(c).append("\":").append(allocator.returnedSlotCount(classes[c]));
      }
      recorder.write(logs, state.append('}').toString());
      allocator.shutdown();
    });
  }

  // ------------------------------------------------------------------------------- CacheSweep

  private void cache() throws Exception {
    final long databaseId = 987_654_345L;
    final long resourceId = 9L;
    final ResourceConfiguration configuration = configuration();
    final ShardedPageCache<KeyValueLeafPage> cache =
        (ShardedPageCache<KeyValueLeafPage>) Databases.getGlobalBufferManager().getRecordPageCache();
    final AtomicInteger offset = new AtomicInteger();
    for (final String remover : List.of("evict", "take", "clear", "sweep")) {
      record("cache_" + remover, WARM_UP / 3, recorder -> {
        cache.clear();
        final PageReference key = new PageReference().setKey(4096L + 8L * offset.incrementAndGet())
                                                     .setDatabaseId(databaseId)
                                                     .setResourceId(resourceId);
        final KeyValueLeafPage[] pages = new KeyValueLeafPage[16];
        final AtomicInteger loads = new AtomicInteger();
        final Map<String, TraceRecorder.Script> scripts = new LinkedHashMap<>();
        for (final String reader : List.of("r1", "r2")) {
          final int[] pauses = pauses(6);
          scripts.put(reader, log -> {
            for (int i = 0; i < 6; i += 2) {
              pause(pauses[i]);
              final KeyValueLeafPage[] read = new KeyValueLeafPage[1];
              log.record("load", 0, () -> {
                read[0] = cache.getOrLoadAndGuard(key, _ -> {
                  final KeyValueLeafPage page =
                      new KeyValueLeafPage(1L, IndexType.DOCUMENT, configuration, 1, null, null);
                  pages[loads.incrementAndGet()] = page;
                  return page;
                });
                return indexOf(pages, read[0]);
              });
              pause(pauses[i + 1]);
              log.record("release", 0, () -> {
                read[0].releaseGuard();
                return 0;
              });
            }
          });
        }
        final int[] pauses = pauses(3);
        scripts.put("x1", log -> {
          for (int i = 0; i < 3; i++) {
            pause(pauses[i]);
            log.record(remover, 0, () -> remove(cache, key, remover, databaseId, resourceId));
          }
        });
        final Map<String, TraceRecorder.Log> logs = TraceRecorder.run(scripts);
        final StringBuilder open = new StringBuilder();
        for (int i = 1; i <= loads.get(); i++) {
          if (!pages[i].isClosed()) {
            open.append(open.isEmpty()
                ? ""
                : ",").append(i);
          }
        }
        recorder.write(logs, "{\"map\":" + indexOf(pages, cache.get(key)) + ",\"loads\":" + loads.get() + ",\"open\":["
            + open + "]}");
        for (int i = 1; i <= loads.get(); i++) {
          pages[i].retire();
        }
      });
    }
  }

  private static int remove(final ShardedPageCache<KeyValueLeafPage> cache, final PageReference key,
      final String remover, final long databaseId, final long resourceId) {
    switch (remover) {
      case "evict" -> cache.evictBytesUnderPressure(1L);
      case "take" -> {
        final KeyValueLeafPage page = cache.removeAndGet(key);
        if (page != null) {
          page.retire();
        }
      }
      case "clear" -> cache.clear();
      default -> Databases.clearCachesForResource(databaseId, resourceId);
    }
    return 0;
  }

  private static int indexOf(final Object[] pages, final Object page) {
    for (int i = 1; i < pages.length; i++) {
      if (page != null && pages[i] == page) {
        return i;
      }
    }
    return 0;
  }

  // --------------------------------------------------------------------------- OverflowBudget

  /**
   * Owner 1 has references 1 and 2, owner 2 shares reference 1, as a combined page and a fragment do.
   *
   * @param global whether the budget is that of the process, to which retired pages give back; else it
   *        holds one value, so that every second one evicts, and no owner is retired
   */
  private void overflow(final boolean global) throws Exception {
    final ResourceConfiguration configuration = configuration();
    final long charge = OverflowTraceAccess.entryBytes() + 64;
    final StoredOverflowPages budget = global
        ? StoredOverflowPages.GLOBAL
        : OverflowTraceAccess.budgetOf(charge);
    record(global
        ? "overflow"
        : "overflow_fifo", WARM_UP, recorder -> {
      budget.clear(77L, 7L);
      final long before = OverflowTraceAccess.retainedBytes(budget);
      final KeyValueLeafPage[] owners = {null, new KeyValueLeafPage(1L, IndexType.DOCUMENT, configuration, 1, null, null),
          new KeyValueLeafPage(1L, IndexType.DOCUMENT, configuration, 1, null, null)};
      final PageReference[] references = {null, new PageReference().setKey(1), new PageReference().setKey(2)};
      owners[1].setPageReference(1, references[1]);
      owners[1].setPageReference(2, references[2]);
      owners[2].setPageReference(1, references[1]);
      final OverflowPage[] payloads = new OverflowPage[16];
      final AtomicInteger loads = new AtomicInteger();
      final Map<String, TraceRecorder.Script> scripts = new LinkedHashMap<>();
      for (final String reader : List.of("r1", "r2")) {
        final int[] pauses = pauses(3);
        final int[] choices = {random.nextInt(3), random.nextInt(3), random.nextInt(3)};
        scripts.put(reader, log -> {
          for (int i = 0; i < 3; i++) {
            pause(pauses[i]);
            final int owner = choices[i] == 2
                ? 2
                : 1;
            final int reference = choices[i] == 1
                ? 2
                : 1;
            // The guard is part of the read; a retired owner is not read.
            log.record("read", 10 * owner + reference, () -> {
              if (!owners[owner].acquireGuard()) {
                return 0;
              }
              try {
                if (references[reference].getPage() instanceof OverflowPage cached) {
                  return indexOf(payloads, cached);
                }
                final OverflowPage loaded = new OverflowPage(new byte[64]);
                payloads[loads.incrementAndGet()] = loaded;
                return indexOf(payloads,
                    budget.retain(references[reference], loaded, owners[owner], reference, 77L, 7L));
              } finally {
                owners[owner].releaseGuard();
              }
            });
          }
        });
      }
      final int[] pauses = pauses(2);
      final int retired = 1 + random.nextInt(2);
      if (global) {
        scripts.put("x1", log -> {
          pause(pauses[0]);
          log.record("retire", retired, () -> {
            owners[retired].retire();
            return 0;
          });
        });
      }
      scripts.put("c1", log -> {
        pause(pauses[1]);
        log.record("clear", 0, () -> {
          budget.clear(77L, 7L);
          return 0;
        });
      });
      final Map<String, TraceRecorder.Log> logs = TraceRecorder.run(scripts);
      final long charged = OverflowTraceAccess.retainedBytes(budget) - before;
      recorder.write(logs, "{\"entries\":" + charged / charge + ",\"rest\":"
          + charged % charge + ",\"kept\":[" + (references[1].getPage() == null
              ? 0
              : 1) + "," + (references[2].getPage() == null
                  ? 0
                  : 1) + "]}");
      owners[1].retire();
      owners[2].retire();
    });
  }

  // -------------------------------------------------------------------------- FragmentCombine

  /** Two readers of revision 3, whose record page has three fragments, beside an evictor. */
  private void fragments() throws Exception {
    JsonTestHelper.deleteEverything();
    final Path path = PATHS.PATH1.getFile();
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder(JsonTestHelper.RESOURCE)
                                                   .versioningApproach(VersioningType.INCREMENTAL)
                                                   .maxNumberOfRevisionsToRestore(8)
                                                   .build());
      try (JsonResourceSession session = database.beginResourceSession(JsonTestHelper.RESOURCE)) {
        try (JsonNodeTrx wtx = session.beginNodeTrx()) {
          wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[1,2,3,4]"));
          wtx.commit();
          wtx.moveTo(3);
          wtx.setNumberValue(20);
          wtx.commit();
          wtx.moveTo(4);
          wtx.setNumberValue(30);
          wtx.commit();
        }
        final BufferManager buffers = Databases.getGlobalBufferManager();
        final var records = (ShardedPageCache<KeyValueLeafPage>) buffers.getRecordPageCache();
        final var fragments = (ShardedPageCache<KeyValueLeafPage>) buffers.getRecordPageFragmentCache();
        final int revision = session.getMostRecentRevisionNumber();
        record("fragments", 300, recorder -> {
          records.clear();
          fragments.clear();
          final Map<String, TraceRecorder.Script> scripts = new LinkedHashMap<>();
          for (final String reader : List.of("r1", "r2")) {
            final int[] pauses = pauses(1);
            scripts.put(reader, log -> {
              pause(pauses[0]);
              log.record("read", 0, () -> {
                final StringBuilder values = new StringBuilder();
                try (JsonNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx(revision)) {
                  for (int node = 2; node <= 5; node++) {
                    rtx.moveTo(node);
                    values.append(rtx.getNumberValue()).append(' ');
                  }
                }
                return values.toString().equals("1 20 30 4 ")
                    ? 1
                    : 2;
              });
            });
          }
          final int[] pauses = pauses(3);
          scripts.put("x1", log -> {
            for (int i = 0; i < 3; i++) {
              pause(20 * pauses[i]);
              log.record("evict", 0, () -> {
                fragments.evictBytesUnderPressure(Long.MAX_VALUE);
                records.evictBytesUnderPressure(Long.MAX_VALUE);
                return 0;
              });
            }
          });
          final Map<String, TraceRecorder.Log> logs = TraceRecorder.run(scripts);
          int guards = 0;
          for (final KeyValueLeafPage page : records.asMap().values()) {
            guards += page.getGuardCount();
          }
          for (final KeyValueLeafPage page : fragments.asMap().values()) {
            guards += page.getGuardCount();
          }
          recorder.write(logs, "{\"guards\":" + guards + ",\"fragments\":" + fragments.asMap().size() + ",\"records\":"
              + records.asMap().size() + "}");
        });
      }
    }
    JsonTestHelper.deleteEverything();
  }

  // ----------------------------------------------------------------------------- SessionClose

  private void sessionClose() throws Exception {
    JsonTestHelper.deleteEverything();
    final Path path = PATHS.PATH1.getFile();
    final Database<JsonResourceSession> database = JsonTestHelper.getDatabase(path);
    final StringBuilder json = new StringBuilder("[0");
    for (int value = 1; value < 2_000; value++) {
      json.append(',').append(value);
    }
    try (JsonResourceSession session = database.beginResourceSession(JsonTestHelper.RESOURCE);
        JsonNodeTrx wtx = session.beginNodeTrx()) {
      wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json.append(']').toString()));
      wtx.commit();
    }
    final Cache<PageReference, KeyValueLeafPage> records = Databases.getGlobalBufferManager().getRecordPageCache();
    try (Database<JsonResourceSession> otherHandle = Databases.openJsonDatabase(path);
        JsonResourceSession other = otherHandle.beginResourceSession(JsonTestHelper.RESOURCE);
        JsonNodeReadOnlyTrx bystander = other.beginNodeReadOnlyTrx()) {
      record("close", 500, recorder -> {
        bystander.moveTo(1_500);
        records.clear();
        bystander.moveTo(5);
        final int own = guards(records, 0);
        final JsonResourceSession closing = database.beginResourceSession(JsonTestHelper.RESOURCE);
        final JsonNodeReadOnlyTrx reader = closing.beginNodeReadOnlyTrx();
        reader.moveTo(1_500);
        reader.moveTo(6);
        final Map<String, TraceRecorder.Script> scripts = new LinkedHashMap<>();
        scripts.put("reader", log -> {
          for (int move = 1; move <= 3; move++) {
            final int page = move % 2 == 0
                ? 1
                : 2;
            if (log.record("move", page, () -> {
              try {
                return reader.moveTo(page == 1
                    ? 6
                    : 1_500)
                        ? 1
                        : 0;
              } catch (final RuntimeException refused) {
                return 0;
              }
            }) == 0) {
              return;
            }
          }
        });
        final int delay = random.nextInt(3_000);
        scripts.put("closer", log -> {
          pause(delay);
          log.record("close", 0, () -> {
            try {
              closing.close();
              return 1;
            } catch (final RuntimeException failed) {
              return 0;
            }
          });
        });
        final Map<String, TraceRecorder.Log> logs = TraceRecorder.run(scripts);
        recorder.write(logs, "{\"page1\":" + Integer.signum(guards(records, 0) - own) + ",\"page2\":"
            + Integer.signum(guards(records, 1)) + "}");
      });
    }
    JsonTestHelper.closeEverything();
    JsonTestHelper.deleteEverything();
  }

  // ------------------------------------------------------------------------------- WriterGate

  private void writerClose() throws Exception {
    JsonTestHelper.deleteEverything();
    final Database<JsonResourceSession> database = JsonTestHelper.getDatabase(PATHS.PATH1.getFile());
    try (JsonResourceSession session = database.beginResourceSession(JsonTestHelper.RESOURCE);
        JsonNodeTrx wtx = session.beginNodeTrx()) {
      wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[1]"));
      wtx.commit();
    }
    final MemorySegmentAllocator allocator = Allocators.getInstance();
    record("writer", 300, recorder -> {
      final JsonResourceSession session = database.beginResourceSession(JsonTestHelper.RESOURCE);
      final DatabaseNotifications notifications = ((InternalResourceSession<?, ?>) session).getNotifications();
      final JsonNodeTrx writer = session.beginNodeTrx();
      for (int insert = 0; insert < 300; insert++) {
        change("change", writer);
      }
      final Map<String, TraceRecorder.Script> scripts = new LinkedHashMap<>();
      final String[] changes = new String[4];
      for (int i = 0; i < changes.length; i++) {
        changes[i] = CHANGES[random.nextInt(CHANGES.length)];
      }
      scripts.put("writer", log -> {
        for (final String change : changes) {
          if (log.record(change, 0, () -> {
            try {
              change(change, writer);
              return 1;
            } catch (final IllegalStateException refused) {
              return 0;
            }
          }) == 0) {
            return;
          }
        }
      });
      final int delay = random.nextInt(20_000);
      final Duration patience = Duration.ofNanos(1 + random.nextInt(100_000));
      final List<MemorySegment> frames = new ArrayList<>();
      // One thread, because the other owner takes the frames that the close has just given back.
      scripts.put("closer", log -> {
        pause(delay);
        notifications.setCloseTimeout(patience);
        final int closed = log.record("close", 0, () -> {
          try {
            session.close();
            return 1;
          } catch (final SirixThreadedException timedOut) {
            return 0;
          }
        });
        if (closed == 0) {
          notifications.setCloseTimeout(Duration.ofSeconds(60));
          log.record("close", 0, () -> {
            session.close();
            return 1;
          });
        }
        log.record("take", 0, () -> {
          for (int size = 4 << 10; size <= 256 << 10; size *= 2) {
            for (int i = 0; i < 8; i++) {
              final MemorySegment frame = allocator.allocate(size);
              frame.fill((byte) 0);
              frames.add(frame);
            }
          }
          return 1;
        });
      });
      final Map<String, TraceRecorder.Log> logs = TraceRecorder.run(scripts);
      boolean changed = false;
      for (final MemorySegment frame : frames) {
        changed |= frame.mismatch(MemorySegment.ofArray(new byte[(int) frame.byteSize()])) >= 0;
        allocator.release(frame);
      }
      recorder.write(logs, "{\"changed\":" + changed + ",\"closed\":" + writer.isClosed() + "}");
    });
    JsonTestHelper.closeEverything();
    JsonTestHelper.deleteEverything();
  }

  private static final String[] CHANGES = {"change", "change", "load", "shred", "commit"};

  private static void change(final String kind, final JsonNodeTrx writer) {
    if (kind.equals("shred")) {
      // A read beside a close may fail in any way, so the move takes the lock; the load takes it again itself.
      writer.runLocked(() -> {
        writer.moveToDocumentRoot();
        writer.moveToFirstChild();
      });
      new JsonShredder.Builder(writer, JsonShredder.createStringReader("[1,2,3]"), InsertPosition.AS_FIRST_CHILD)
          .build().call();
      return;
    }
    writer.runLocked(() -> {
      if (kind.equals("commit")) {
        writer.commit();
        return;
      }
      writer.moveToDocumentRoot();
      writer.moveToFirstChild();
      if (kind.equals("load")) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[1,2,3]"), JsonNodeTrx.Commit.NO);
      } else {
        writer.insertNumberValueAsFirstChild(7);
      }
    });
  }

  // -------------------------------------------------------------------------------- MiniPages

  /** Slot {@code 2 * lookup + version} holds what a lookup read: version 0 from before the sweep. */
  private void miniPages() throws Exception {
    final PageReference key = new PageReference().setKey(4096).setDatabaseId(1).setResourceId(1);
    record("mini", WARM_UP, recorder -> {
      final HOTMiniPageCache cache = new HOTMiniPageCache(1 << 20);
      final AtomicInteger content = new AtomicInteger(1);
      final Map<String, TraceRecorder.Script> scripts = new LinkedHashMap<>();
      for (int thread = 1; thread <= 2; thread++) {
        final int first = 4 * thread;
        final int[] pauses = pauses(2);
        scripts.put("a" + thread, log -> {
          for (int i = 0; i < 2; i++) {
            pause(pauses[i]);
            final int slot = first + 2 * i;
            log.record("admit", 0, () -> {
              final long generation = cache.generation(key);
              final byte[] entry = {(byte) (slot + content.get() - 1)};
              cache.admit(key, generation, 1, entry, -1, new HOTLeafEntry(new byte[] {1}, null));
              return 0;
            });
          }
        });
      }
      final int[] pauses = pauses(3);
      scripts.put("r1", log -> {
        for (int i = 0; i < 2; i++) {
          pause(pauses[i]);
          log.record("read", 0, () -> versions(cache.getAndGuard(key)));
        }
      });
      scripts.put("x1", log -> {
        pause(pauses[2]);
        log.record("sweep", 0, () -> {
          content.set(2);
          cache.invalidate(ignored -> true);
          return 0;
        });
      });
      final Map<String, TraceRecorder.Log> logs = TraceRecorder.run(scripts);
      final HOTMiniPage left = cache.getAndGuard(key);
      final int entries = left == null
          ? 0
          : left.getEntryCount();
      recorder.write(logs, "{\"vals\":" + versions(left) + ",\"entries\":" + entries + "}");
    });
  }

  /** Which versions a guarded mini page has entries of, as bits; gives the guard back. */
  private static int versions(final HOTMiniPage page) {
    if (page == null) {
      return 0;
    }
    int versions = 0;
    for (byte slot = 4; slot < 12; slot++) {
      if (page.find(new byte[] {slot}, -1) >= 0) {
        versions |= 1 << (slot & 1);
      }
    }
    page.releaseGuard();
    return versions;
  }

  // ------------------------------------------------------------------------------ LookupCache

  private void lookups() throws Exception {
    final HOTLookupKey key =
        HOTLookupKey.probe(1, 1, 1, IndexType.CAS, 0, new byte[] {1}, 0, 1).owned();
    record("lookup", WARM_UP, recorder -> {
      final HOTLookupCache cache = new HOTLookupCache(64);
      final AtomicInteger file = new AtomicInteger(1);
      final Map<String, TraceRecorder.Script> scripts = new LinkedHashMap<>();
      for (final String reader : List.of("a1", "a2", "a3")) {
        final int pause = pauses(1)[0];
        scripts.put(reader, log -> {
          pause(pause);
          log.record("lookup", 0, () -> {
            final long generation = cache.generation();
            final int answer = file.get();
            if (answer == 0) {
              return 2;
            }
            return cache.put(key, new long[] {answer}, generation)
                ? 1
                : 0;
          });
        });
      }
      final int pause = pauses(1)[0];
      scripts.put("x1", log -> {
        pause(pause);
        log.record("truncate", 0, () -> {
          file.set(0);
          cache.invalidateResource(1, 1);
          file.set(2);
          return 0;
        });
      });
      final Map<String, TraceRecorder.Log> logs = TraceRecorder.run(scripts);
      final long[] answer = cache.get(key);
      recorder.write(logs, "{\"answer\":" + (answer == null
          ? 0
          : answer[0]) + "}");
    });
  }

  // -------------------------------------------------------------------------- DatabaseRemoval

  private static final int REMOVED_VALUES = 2_000;

  private static Database<JsonResourceSession> createDatabase(final Path path, final int firstValue) {
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    final Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
    database.createResource(configuration());
    final StringBuilder json = new StringBuilder("[").append(firstValue);
    for (int value = 1; value < REMOVED_VALUES; value++) {
      json.append(',').append(firstValue + value);
    }
    try (JsonResourceSession session = database.beginResourceSession("traces");
        JsonNodeTrx wtx = session.beginNodeTrx()) {
      wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json.append(']').toString()));
      wtx.commit();
    }
    return database;
  }

  private void removal() throws Exception {
    final Path path = PATHS.PATH2.getFile();
    Databases.removeDatabase(path);
    final Cache<PageReference, KeyValueLeafPage> records = Databases.getGlobalBufferManager().getRecordPageCache();
    record("removal", 20, recorder -> {
      final Database<JsonResourceSession> database = createDatabase(path, 0);
      records.clear();
      final long oldId = database.getDatabaseConfig().getDatabaseId();
      final Map<String, TraceRecorder.Script> scripts = new LinkedHashMap<>();
      for (final String reader : List.of("r1", "r2")) {
        final JsonNodeReadOnlyTrx rtx = database.beginResourceSession("traces").beginNodeReadOnlyTrx();
        rtx.moveTo(6);
        final int[] pauses = pauses(2);
        scripts.put(reader, log -> {
          for (int move = 0; move < 2; move++) {
            pause(pauses[move]);
            if (log.record("move", 0, () -> {
              try {
                return rtx.moveTo(1_500)
                    ? 1
                    : 0;
              } catch (final RuntimeException refused) {
                return 0;
              }
            }) == 0) {
              return;
            }
            try {
              rtx.moveTo(6); // the other page is not modelled: the reader leaves the one that is
            } catch (final RuntimeException closed) {
              return;
            }
          }
        });
      }
      final int pause = random.nextInt(200);
      scripts.put("x1", log -> {
        pause(pause);
        log.record("remove", 0, () -> {
          Databases.removeDatabase(path);
          return 0;
        });
        log.record("read", 0, () -> {
          try (Database<JsonResourceSession> next = createDatabase(path, REMOVED_VALUES);
              JsonResourceSession session = next.beginResourceSession("traces");
              JsonNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx()) {
            rtx.moveTo(1_500);
            return rtx.getNumberValue().intValue() >= REMOVED_VALUES
                ? 2
                : 1;
          }
        });
      });
      final Map<String, TraceRecorder.Log> logs = TraceRecorder.run(scripts);
      int kept = 0;
      int guards = 0;
      for (final Map.Entry<PageReference, KeyValueLeafPage> entry : records.asMap().entrySet()) {
        if (entry.getKey().getDatabaseId() == oldId && entry.getValue().getPageKey() == 1) {
          kept++;
          guards += entry.getValue().getGuardCount();
        }
      }
      recorder.write(logs, "{\"kept\":" + kept + ",\"guards\":" + guards + "}");
      Databases.removeDatabase(path);
    });
  }

  private static int guards(final Cache<PageReference, KeyValueLeafPage> records, final long pageKey) {
    int guards = 0;
    for (final KeyValueLeafPage page : records.asMap().values()) {
      if (page.getPageKey() == pageKey) {
        guards += page.getGuardCount();
      }
    }
    return guards;
  }
}
