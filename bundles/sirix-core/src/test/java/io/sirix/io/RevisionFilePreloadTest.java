package io.sirix.io;

import com.github.benmanes.caffeine.cache.AsyncCache;
import com.github.benmanes.caffeine.cache.Caffeine;
import io.sirix.exception.SirixIOException;
import io.sirix.page.UberPage;
import org.junit.jupiter.api.Test;

import java.nio.file.Path;
import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

final class RevisionFilePreloadTest {
  private final IOStorage storage = mock(IOStorage.class, CALLS_REAL_METHODS);
  private final Reader reader = mock(Reader.class);
  private final UberPage page = mock(UberPage.class);
  private final AsyncCache<RevisionFileDataCacheKey, RevisionFileData> global =
      Caffeine.newBuilder().maximumSize(4096).executor(Runnable::run).buildAsync();
  private final PerResourceRevisionFileDataCache cache = new PerResourceRevisionFileDataCache(Path.of("a"), global);

  private void prepare(final int count) {
    when(storage.exists()).thenReturn(true);
    when(storage.createReader()).thenReturn(reader);
    when(page.getRevisionNumber()).thenReturn(count);
  }

  private static RevisionFileData revisionData(final int revision) {
    final Instant instant = Instant.ofEpochSecond(revision);
    return revision == 256
        ? RevisionFileData.pruned(instant)
        : new RevisionFileData(8192L + revision, instant, revision);
  }

  private static RevisionFileData[] records(final int first, final int count) {
    final var records = new RevisionFileData[count];
    for (int i = 0; i < count; i++) {
      records[i] = revisionData(first + i);
    }
    return records;
  }

  @Test
  void boundedContiguousReadsIncludeLastRecordAndPreserveTombstones() {
    prepare(513);
    when(reader.getRevisionFileData(anyInt(), anyInt())).thenAnswer(call -> {
      final int first = call.getArgument(0);
      final int count = call.getArgument(1);
      assertTrue(cache.asMap().size() <= first - 1 + 256);
      return records(first, count);
    });
    storage.loadRevisionFileDataIntoMemory(cache, page);
    verify(reader).getRevisionFileData(1, 256);
    verify(reader).getRevisionFileData(257, 256);
    verify(reader).getRevisionFileData(513, 1);
    verify(reader, never()).getRevisionFileData(anyInt());
    assertEquals(513, cache.asMap().size());
    for (int i = 1; i <= 513; i++) {
      assertEquals(revisionData(i), cache.synchronous().getIfPresent(i));
    }
    storage.loadRevisionFileDataIntoMemory(cache, page);
    verify(storage).createReader();
    verify(reader).close();
  }

  @Test
  void bootstrapClosesItsReaderWithoutLoadingRecords() {
    prepare(0);
    storage.loadRevisionFileDataIntoMemory(cache, page);
    verify(reader, never()).getRevisionFileData(anyInt(), anyInt());
    verify(reader).close();
    assertTrue(cache.asMap().isEmpty());
  }

  @Test
  void lateFailureDropsOnlyThisResourcesPartialPreloadAndPermitsRetry() {
    prepare(512);
    final var sibling = new PerResourceRevisionFileDataCache(Path.of("b"), global);
    sibling.synchronous().put(1, revisionData(1));
    when(reader.getRevisionFileData(1, 256)).thenReturn(records(1, 256));
    when(reader.getRevisionFileData(257, 256)).thenThrow(new SirixIOException("damaged directory"))
                                              .thenReturn(records(257, 256));
    assertThrows(RuntimeException.class, () -> storage.loadRevisionFileDataIntoMemory(cache, page));
    assertTrue(cache.asMap().isEmpty());
    assertEquals(revisionData(1), sibling.synchronous().getIfPresent(1));
    storage.loadRevisionFileDataIntoMemory(cache, page);
    verify(reader, times(2)).close();
    assertEquals(512, cache.asMap().size());
    assertEquals(revisionData(512), cache.synchronous().getIfPresent(512));
  }

  @Test
  void evictionDuringPreloadDoesNotResubmitCompletedWindows() {
    prepare(513);
    final AsyncCache<RevisionFileDataCacheKey, RevisionFileData> tiny =
        Caffeine.newBuilder().maximumSize(16).executor(Runnable::run).buildAsync();
    final var capped = new PerResourceRevisionFileDataCache(Path.of("small"), tiny);
    when(reader.getRevisionFileData(anyInt(), anyInt())).thenAnswer(
        call -> records(call.getArgument(0), call.getArgument(1)));
    storage.loadRevisionFileDataIntoMemory(capped, page);
    verify(reader).getRevisionFileData(1, 256);
    verify(reader).getRevisionFileData(257, 256);
    verify(reader).getRevisionFileData(513, 1);
    verify(reader).close();
    tiny.synchronous().cleanUp();
    assertTrue(capped.asMap().size() <= 16);
  }
}
