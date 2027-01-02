package io.sirix.io;

import com.github.benmanes.caffeine.cache.AsyncCache;
import com.github.benmanes.caffeine.cache.Caffeine;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/** TXN-404: two views of one cache, as two resources or two histories of one resource have them. */
@Verifies("TXN-404")
final class PerResourceRevisionFileDataCacheTest {

  private final AsyncCache<RevisionFileDataCacheKey, RevisionFileData> global = Caffeine.newBuilder().buildAsync();
  private final PerResourceRevisionFileDataCache first = new PerResourceRevisionFileDataCache(1, global);
  private final PerResourceRevisionFileDataCache second = new PerResourceRevisionFileDataCache(1, global);

  private static RevisionFileData data(final long offset) {
    return new RevisionFileData(offset, Instant.EPOCH);
  }

  @Test
  @DisplayName("what one view was given, it alone answers with")
  void aViewAnswersWithWhatItWasGiven() {
    final RevisionFileData given = data(10);
    first.put(3, CompletableFuture.completedFuture(given));

    assertSame(given, first.getIfPresent(3).join());
    assertSame(given, first.synchronous().getIfPresent(3));
    assertNull(second.getIfPresent(3));
    assertNull(second.synchronous().getIfPresent(3));
    assertEquals(Set.of(3), first.asMap().keySet());
    assertEquals(Set.of(), second.asMap().keySet());
  }

  @Test
  @DisplayName("a missing revision is read once, by its number, and kept for the view")
  void aMissingRevisionIsReadOnce() {
    final RevisionFileData read = data(70);
    assertSame(read, first.get(7, revision -> revision == 7
        ? read
        : fail("revision " + revision)).join());
    assertSame(read, first.get(7, revision -> fail("read again: " + revision)).join());

    final RevisionFileData later = data(80);
    assertSame(later, first.get(8, (revision, _) -> revision == 8
        ? CompletableFuture.completedFuture(later)
        : fail("revision " + revision)).join());
    assertSame(later, first.synchronous().get(8, revision -> fail("read again: " + revision)));

    final RevisionFileData ofSecond = data(71);
    assertSame(ofSecond, second.get(7, _ -> ofSecond).join());
    assertSame(read, first.getIfPresent(7).join());
  }

  @Test
  @DisplayName("of several revisions only the missing ones are read")
  void onlyMissingRevisionsAreRead() {
    final RevisionFileData one = data(1);
    final RevisionFileData two = data(2);
    first.put(1, CompletableFuture.completedFuture(one));

    assertEquals(Map.of(1, one, 2, two), first.getAll(List.of(1, 2), missing -> {
      assertEquals(Set.of(2), Set.copyOf(missing));
      return Map.of(2, two);
    }).join());
    assertSame(two, first.getIfPresent(2).join());
  }

  @Test
  @DisplayName("the synchronous view counts, lists and forgets the entries of its own view")
  void theSynchronousViewHasItsOwnEntries() {
    final var ofFirst = first.synchronous();
    final var ofSecond = second.synchronous();
    final RevisionFileData one = data(1);
    final RevisionFileData two = data(2);
    final RevisionFileData three = data(3);
    ofFirst.putAll(Map.of(1, one, 2, two, 3, three));
    ofSecond.put(1, three);
    assertEquals(3, ofFirst.estimatedSize());
    assertEquals(1, ofSecond.estimatedSize());
    assertEquals(Map.of(1, one, 3, three), ofFirst.getAllPresent(List.of(1, 3, 4)));

    ofFirst.invalidate(1);
    assertEquals(Set.of(2, 3), first.asMap().keySet());
    ofFirst.invalidateAll(List.of(3, 4));
    assertEquals(Set.of(2), first.asMap().keySet());
    ofFirst.invalidateAll();
    assertTrue(first.asMap().isEmpty());
    assertEquals(Map.of(1, three), ofSecond.getAllPresent(List.of(1, 2, 3)));
  }

  @Test
  @DisplayName("the map of a view holds the entries of its own view, and is not written through")
  void theMapHasItsOwnEntries() {
    final CompletableFuture<RevisionFileData> one = CompletableFuture.completedFuture(data(1));
    final CompletableFuture<RevisionFileData> ofSecond = CompletableFuture.completedFuture(data(1));
    first.put(1, one);
    second.put(2, ofSecond);

    assertSame(one, first.asMap().get(1));
    assertNull(first.asMap().get(2));
    assertTrue(first.asMap().containsKey(1));
    assertFalse(first.asMap().containsKey(2));
    assertTrue(first.asMap().containsValue(one));
    assertFalse(first.asMap().containsValue(ofSecond));
    assertEquals(Map.of(1, one), first.asMap());
    assertThrows(UnsupportedOperationException.class, () -> first.asMap().put(3, one));
  }
}
