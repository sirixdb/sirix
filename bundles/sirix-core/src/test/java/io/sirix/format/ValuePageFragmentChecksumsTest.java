/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.format;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.StorageEngineWriter;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.exception.SirixCorruptionException;
import io.sirix.format.ParentPageStores.StoredPage;
import io.sirix.format.StoreFrames.Frame;
import io.sirix.io.StorageType;
import io.sirix.io.bytepipe.ByteHandlerPipeline;
import io.sirix.node.ValueDictionaryEntryNode;
import io.sirix.page.PageKind;
import io.sirix.page.PageReference;
import io.sirix.page.ValuePage;
import io.sirix.page.interfaces.PageFragmentKey;
import io.sirix.settings.Constants;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SplittableRandom;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-249 below the value page (FMT-274): the value page itself, the indirect pages of its sub-tries
 * and every fragment of their record pages. The store has only what the test puts there, so each
 * page that a revision reaches from slot 15 is known, and a read of everything needs each fragment
 * that the newest revision names unless a newer one covers it.
 */
@Isolated
@Verifies("FMT-249")
@Verifies("FMT-274")
@Verifies("FMT-276")
final class ValuePageFragmentChecksumsTest {

  private static final String RESOURCE = ParentPageStores.RESOURCE;
  private static final int VALUE_PAGE = PageKind.VALUE_PAGE.getID();
  /** More than one record page has room for, so the sub-trie of the values has an indirect page. */
  private static final int VALUES_OF_THE_FIRST_REVISION = Constants.NDP_NODE_COUNT + 20;
  private static final int REVISIONS = 13;
  private static final int REVERT_AT = 8;
  private static final int REOPEN_AT = 5;

  @TempDir
  Path directory;

  private Path database;

  /** A page below a value page: the frame of its head and those of its older fragments. */
  private record Chain(PageReference reference, List<Long> keys) {
  }

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  /**
   * In every revision each reference from slot 15 down has the checksum of the head, and each head the
   * checksums of exactly the older fragments that the reference names. The test computes them from
   * the bytes of the file.
   */
  @ParameterizedTest(name = "{0}, window {1}")
  @CsvSource({"FULL, 1", "FULL, 3", "DIFFERENTIAL, 1", "DIFFERENTIAL, 2", "DIFFERENTIAL, 3", "DIFFERENTIAL, 8",
      "INCREMENTAL, 1", "INCREMENTAL, 2", "INCREMENTAL, 3", "INCREMENTAL, 8", "SLIDING_SNAPSHOT, 1",
      "SLIDING_SNAPSHOT, 2", "SLIDING_SNAPSHOT, 3", "SLIDING_SNAPSHOT, 8"})
  void everyHeadBelowAValuePageListsTheChecksumsOfItsOlderFragments(final VersioningType versioning, final int window)
      throws IOException {
    createStore(versioning, window);
    final ResourceConfiguration configuration = ParentPageStores.configuration(database);
    final Map<Long, StoredPage> pages = new HashMap<>();
    ParentPageStores.pages(database).forEach(page -> pages.put(page.offset(), page));

    int longest = 0;
    int valuePages = 0;
    int indirectPages = 0;
    for (final StoredPage root : pages.values()) {
      if (root.kind() != PageKind.REVISIONROOTPAGE) {
        continue;
      }
      final Set<PageKind> reached = new HashSet<>();
      for (final Chain chain : below(configuration, pages, root)) {
        final StoredPage head = pages.get(chain.keys.getFirst());
        final String where = versioning + ", window " + window + ", revision " + root.revision() + ": " + head.kind()
            + " at " + head.offset();
        assertTrue(chain.reference.hasHash(), where);
        assertEquals(OlderFragmentChecksumsConformanceTest.checksum(head), chain.reference.getHashAsLong(), where);
        final long[] expected = new long[chain.keys.size() - 1];
        for (int i = 0; i < expected.length; i++) {
          expected[i] = OlderFragmentChecksumsConformanceTest.checksum(pages.get(chain.keys.get(i + 1)));
        }
        assertArrayEquals(expected, OlderFragmentChecksumsConformanceTest.listOf(head), where);
        assertTrue(expected.length == 0 || head.kind() == PageKind.KEYVALUELEAFPAGE, where);
        longest = Math.max(longest, expected.length);
        reached.add(head.kind());
        valuePages += head.kind() == PageKind.VALUE_PAGE
            ? 1
            : 0;
        indirectPages += head.kind() == PageKind.INDIRECTPAGE
            ? 1
            : 0;
      }
      assertEquals(root.revision() > 0
          ? Set.of(PageKind.VALUE_PAGE, PageKind.INDIRECTPAGE, PageKind.KEYVALUELEAFPAGE)
          : Set.of(), reached, "what revision " + root.revision() + " has below slot 15");
    }
    assertEquals(REVISIONS, valuePages);
    assertEquals(REVISIONS, indirectPages);
    assertEquals(versioning == VersioningType.FULL || window == 1
        ? 0
        : versioning == VersioningType.DIFFERENTIAL
            ? 1
            : window - 1,
        longest, "the longest chain the window permits");
  }

  /**
   * Every page that the newest revision needs below slot 15, one after the other: with a changed byte,
   * with a changed byte of its checksum list, with an older fragment of the same page and with a
   * valid page of the same kind from another place. No read gives an answer, and each is refused as
   * corruption.
   */
  @ParameterizedTest(name = "{0}, window {1}")
  @CsvSource({"FULL, 3", "DIFFERENTIAL, 2", "DIFFERENTIAL, 3", "DIFFERENTIAL, 8", "INCREMENTAL, 2", "INCREMENTAL, 3",
      "INCREMENTAL, 8", "SLIDING_SNAPSHOT, 2", "SLIDING_SNAPSHOT, 3", "SLIDING_SNAPSHOT, 8"})
  void noReadAnswersFromADamagedOrAnotherPageBelowTheValuePage(final VersioningType versioning, final int window)
      throws IOException {
    createStore(versioning, window);
    final String expected = everything();
    final ResourceConfiguration configuration = ParentPageStores.configuration(database);
    final Map<Long, StoredPage> pages = new HashMap<>();
    ParentPageStores.pages(database).forEach(page -> pages.put(page.offset(), page));
    final StoredPage newest =
        pages.values()
             .stream()
             .filter(page -> page.kind() == PageKind.REVISIONROOTPAGE && page.revision() == REVISIONS)
             .findFirst()
             .orElseThrow();
    final StoreFrames frames = new StoreFrames(database.resolve("resources").resolve(RESOURCE));
    final Map<Long, Frame> byKey = new HashMap<>();
    for (final PageKind kind : PageKind.values()) {
      frames.ofKind(kind.getID()).forEach(frame -> byKey.put((long) frame.offset(), frame));
    }

    final SplittableRandom random = new SplittableRandom(window);
    int needed = 0;
    int neededOlder = 0;
    int lists = 0;
    int replaced = 0;
    boolean valuePageRefused = false;
    for (final Chain chain : below(configuration, pages, newest)) {
      for (int position = 0; position < chain.keys.size(); position++) {
        final Frame frame = byKey.get(chain.keys.get(position));
        final String where = versioning + ", window " + window + ": page " + position + " of " + chain.keys.size()
            + " of kind " + frame.kind() + " at " + frame.offset();
        frames.makeUnreadable(List.of(frame));
        if (isAnswered(expected)) {
          assertNotEquals(0, position, where + " is a head, and nothing covers a head");
          continue;
        }
        needed++;
        neededOlder += position > 0
            ? 1
            : 0;
        valuePageRefused |= frame.kind() == VALUE_PAGE;
        final byte[] image = frames.image(frame);
        for (int i = 0; i < 3; i++) {
          final int at = random.nextInt(image.length);
          frames.damage(frame.image() + at, (byte) (image[at] ^ 1 << random.nextInt(8)));
          assertRefused(where + ", byte " + at + " changed");
        }
        if (frame.kind() == PageKind.KEYVALUELEAFPAGE.getID() && (image[2] & 0x40) != 0) {
          final int at = 3 + random.nextInt(1 + (image[3] & 0xFF) * Long.BYTES);
          frames.damage(frame.image() + at, (byte) (image[at] ^ 1 << random.nextInt(8)));
          assertRefused(where + ", byte " + at + " of its list changed");
          lists++;
        }
        int others = 0;
        for (final Frame other : frames.ofKind(frame.kind())) {
          final boolean samePage = chain.keys.contains((long) other.offset());
          if (other != frame && fits(other, frame) && (samePage || others < 2)
              && !Arrays.equals(image, frames.image(other))) {
            replace(frames, frame, other);
            assertRefused(where + ", replaced by the page at " + other.offset());
            replaced++;
            others += samePage
                ? 0
                : 1;
          }
        }
      }
    }
    frames.restore();
    assertEquals(expected, everything());
    System.out.printf("%s, window %d: %d pages needed below slot 15, %d of them older fragments, %d lists damaged, "
        + "%d other pages put in their places%n", versioning, window, needed, neededOlder, lists, replaced);
    assertTrue(valuePageRefused, "the value page is needed");
    assertTrue(replaced > 0, "no page fits into the place of another");
    if (versioning != VersioningType.FULL) {
      assertTrue(neededOlder > 0, "no older fragment was needed");
      assertTrue(lists > 0, "no page has a list");
    }
  }

  /** The value page of a revision and every page below it, with their older fragments. */
  private static List<Chain> below(final ResourceConfiguration configuration, final Map<Long, StoredPage> pages,
      final StoredPage root) throws IOException {
    final List<Chain> chains = new ArrayList<>();
    final Deque<PageReference> open = new ArrayDeque<>();
    for (final PageReference child : ParentPageStores.children(configuration, root)) {
      if (child.getKey() != Constants.NULL_ID_LONG
          && pages.get(child.getKey()).kind() == PageKind.VALUE_PAGE) {
        open.add(child);
      }
    }
    while (!open.isEmpty()) {
      final PageReference reference = open.remove();
      final List<Long> keys = new ArrayList<>();
      keys.add(reference.getKey());
      for (final PageFragmentKey older : reference.getPageFragments()) {
        keys.add(older.key());
      }
      chains.add(new Chain(reference, keys));
      for (final PageReference child : ParentPageStores.children(configuration, pages.get(reference.getKey()))) {
        if (child.getKey() != Constants.NULL_ID_LONG) {
          open.add(child);
        }
      }
    }
    return chains;
  }

  private static boolean fits(final Frame page, final Frame place) {
    return page.length() <= (place.length() + Integer.BYTES + 7 & -8) - Integer.BYTES;
  }

  /** Put the valid page {@code by} with its own length into the place of {@code place}. */
  private static void replace(final StoreFrames frames, final Frame place, final Frame by) {
    final int length = by.length();
    final byte[] frame = new byte[Integer.BYTES + length];
    for (int i = 0; i < Integer.BYTES; i++) {
      frame[i] = (byte) (length >>> 8 * i);
    }
    System.arraycopy(frames.image(by), 0, frame, Integer.BYTES, length);
    frames.damage(place.offset(), frame);
  }

  private void assertRefused(final String what) {
    final String answer;
    try {
      answer = everything();
    } catch (final RuntimeException refusal) {
      Throwable cause = refusal;
      while (cause != null && !(cause instanceof SirixCorruptionException)) {
        cause = cause.getCause();
      }
      if (cause == null) {
        throw new AssertionError(what + ": not reported as corruption", refusal);
      }
      return;
    }
    throw new AssertionError(what + ": answered, with " + answer.length() + " characters");
  }

  private boolean isAnswered(final String expected) {
    try {
      assertEquals(expected, everything(), "a wrong answer");
      return true;
    } catch (final RuntimeException refusal) {
      return false;
    }
  }

  /**
   * Each revision adds a table and three values of one length, so that a fragment has room in the
   * place of another. One is a revert, and the store is opened again on the way.
   */
  private void createStore(final VersioningType versioning, final int window) {
    database = directory.resolve("database");
    Databases.createJsonDatabase(new DatabaseConfiguration(database));
    try (Database<JsonResourceSession> opened = Databases.openJsonDatabase(database)) {
      // An empty pipeline keeps the stored image equal to the page image.
      opened.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                 .versioningApproach(versioning)
                                                 .maxNumberOfRevisionsToRestore(window)
                                                 .storageType(StorageType.FILE_CHANNEL)
                                                 .byteHandlerPipeline(new ByteHandlerPipeline())
                                                 .build());
    }
    write(1, REOPEN_AT - 1);
    write(REOPEN_AT, REVISIONS);
  }

  private void write(final int first, final int last) {
    Databases.clearGlobalCaches();
    try (Database<JsonResourceSession> opened = Databases.openJsonDatabase(database);
        JsonResourceSession session = opened.beginResourceSession(RESOURCE);
        JsonNodeTrx transaction = session.beginNodeTrx()) {
      for (int revision = first; revision <= last; revision++) {
        if (revision == REVERT_AT) {
          transaction.revertTo(REVERT_AT - 2);
        }
        final StorageEngineWriter writer = transaction.getStorageEngineWriter();
        ValuePage.addSymbolTable(bytes("table " + (100 + revision)), writer);
        final int count = revision == 1
            ? VALUES_OF_THE_FIRST_REVISION
            : 3;
        final long key = ValuePage.reserveProjectionValueKeys(count, writer);
        for (int i = 0; i < count; i++) {
          ValuePage.putProjectionValue(
              new ValueDictionaryEntryNode(key + i, bytes("value " + (100 + revision) + " " + (10_000 + i))), writer);
        }
        transaction.commit();
      }
    }
  }

  private static byte[] bytes(final String text) {
    return text.getBytes(StandardCharsets.UTF_8);
  }

  /** Every table and value of the newest revision, read with empty caches. */
  private String everything() {
    Databases.clearGlobalCaches();
    final StringBuilder all = new StringBuilder(1 << 15);
    try (Database<JsonResourceSession> opened = Databases.openJsonDatabase(database);
        JsonResourceSession session = opened.beginResourceSession(RESOURCE);
        StorageEngineReader reader = session.beginStorageEngineReader(REVISIONS)) {
      final ValuePage page = reader.getValuePage(reader.getActualRevisionRootPage());
      for (long key = 1; key <= page.getLargestKey(ValuePage.SYMBOL_TABLES); key++) {
        all.append(new String(ValuePage.symbolTable(key, reader), StandardCharsets.UTF_8)).append('\n');
      }
      for (long key = 1; key <= page.getLargestKey(ValuePage.PROJECTION_VALUES); key++) {
        final ValueDictionaryEntryNode value = (ValueDictionaryEntryNode) ValuePage.projectionValue(key, reader);
        all.append(new String(value.getValue(), StandardCharsets.UTF_8)).append('\n');
      }
    }
    return all.toString();
  }
}
