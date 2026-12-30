/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.format;

import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.exception.SirixCorruptionException;
import io.sirix.format.ParentPageStores.StoredPage;
import io.sirix.format.StoreFrames.Frame;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.IndexType;
import io.sirix.index.cas.CASFilter;
import io.sirix.index.redblacktree.keyvalue.NodeReferences;
import io.sirix.io.StorageType;
import io.sirix.io.bytepipe.ByteHandlerPipeline;
import io.sirix.node.RevisionReferencesNode;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.page.ForcedForms;
import io.sirix.page.FragmentForms;
import io.sirix.page.PageKind;
import io.sirix.page.PageReference;
import io.sirix.page.interfaces.PageFragmentKey;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.Constants;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumMap;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SplittableRandom;

import static io.brackit.query.util.path.Path.parse;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Every fragment of every chain of the two newest revisions, the newest one and each older one, is
 * damaged, replaced by another fragment of the same page and replaced by a valid page from another
 * place. No read that needs the fragment gives an answer; it ends with a corruption error.
 *
 * <p>
 * Whether a read needs a fragment is found by a frame without a length, which no reader accepts.
 * {@code -Dsirix.replacement.damages=N} changes N random bytes of each fragment instead of 2 and
 * puts up to N other pages in its place.
 */
@Verifies("FMT-249")
@Verifies("FMT-202")
final class FragmentReplacementTest {

  private static final int DAMAGES = Integer.getInteger("sirix.replacement.damages", 2);
  private static final String RESOURCE = ParentPageStores.RESOURCE;
  private static final int REVISIONS = 11;
  private static final int NAMES = 30;

  @TempDir
  Path directory;

  private Path database;
  private IndexDef casIndex;

  /** What was done to the fragments of one page kind, and refused. */
  private static final class Outcomes {
    private int fragments;
    private int longest;
    private int bytes;
    private int listBytes;
    private int samePage;
    private int otherPlace;
  }

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  @ParameterizedTest(name = "{0}, window {1}, {2}")
  @CsvSource({"FULL, 3, SLOTTED", "DIFFERENTIAL, 2, SLOTTED", "DIFFERENTIAL, 3, SLOTTED", "DIFFERENTIAL, 8, SLOTTED",
      "INCREMENTAL, 2, SLOTTED", "INCREMENTAL, 3, SLOTTED", "INCREMENTAL, 8, SLOTTED",
      "SLIDING_SNAPSHOT, 2, SLOTTED", "SLIDING_SNAPSHOT, 3, SLOTTED", "SLIDING_SNAPSHOT, 8, SLOTTED",
      "FULL, 3, ROWS", "DIFFERENTIAL, 2, ROWS", "DIFFERENTIAL, 3, ROWS", "DIFFERENTIAL, 8, ROWS",
      "INCREMENTAL, 2, ROWS", "INCREMENTAL, 3, ROWS", "INCREMENTAL, 8, ROWS", "SLIDING_SNAPSHOT, 2, ROWS",
      "SLIDING_SNAPSHOT, 3, ROWS", "SLIDING_SNAPSHOT, 8, ROWS", "FULL, 3, BY_TURNS", "DIFFERENTIAL, 2, BY_TURNS",
      "DIFFERENTIAL, 3, BY_TURNS", "DIFFERENTIAL, 8, BY_TURNS", "INCREMENTAL, 2, BY_TURNS",
      "INCREMENTAL, 3, BY_TURNS", "INCREMENTAL, 8, BY_TURNS", "SLIDING_SNAPSHOT, 2, BY_TURNS",
      "SLIDING_SNAPSHOT, 3, BY_TURNS", "SLIDING_SNAPSHOT, 8, BY_TURNS"})
  void noReadAnswersFromAFragmentThatIsNotTheOneWritten(final VersioningType versioning, final int window,
      final FragmentForms forms) throws IOException {
    try (final ForcedForms _ = forms.force()) {
      createStore(versioning, window);
    }
    final String expected = everything();
    final StoreFrames frames = new StoreFrames(database.resolve("resources").resolve(RESOURCE));
    final Map<Long, Frame> byKey = new HashMap<>();
    for (final PageKind kind : List.of(PageKind.KEYVALUELEAFPAGE, PageKind.ROW_PAGE, PageKind.HOT_LEAF_PAGE,
        PageKind.NODE_HISTORY_PAGE)) {
      for (final Frame frame : frames.ofKind(kind.getID())) {
        byKey.put((long) frame.offset(), frame);
      }
    }
    final SplittableRandom random = new SplittableRandom(window);
    final Map<PageKind, Outcomes> outcomes = new EnumMap<>(PageKind.class);

    for (final List<Frame> chain : chains(byKey)) {
      for (int position = 0; position < chain.size(); position++) {
        final Frame frame = chain.get(position);
        frames.makeUnreadable(List.of(frame));
        if (isAnswered(expected)) {
          continue;
        }
        final PageKind kind = PageKind.getKind((byte) frame.kind());
        final Outcomes outcome = outcomes.computeIfAbsent(kind, _ -> new Outcomes());
        outcome.fragments++;
        outcome.longest = Math.max(outcome.longest, chain.size());
        final String where = versioning + ", window " + window + ": fragment " + position + " of " + chain.size() + ", "
            + kind + " at " + frame.offset();
        final byte[] image = frames.image(frame);

        for (int i = 0; i < DAMAGES; i++) {
          final int at = random.nextInt(image.length);
          frames.damage(frame.image() + at, (byte) (image[at] ^ 1 << random.nextInt(8)));
          assertRefused(expected, where + ", byte " + at + " changed");
          outcome.bytes++;
        }
        if ((image[2] & 0x40) != 0) {
          // The checksums of the older fragments are bytes like any other.
          final int at = 3 + random.nextInt(1 + (image[3] & 0xFF) * Long.BYTES);
          frames.damage(frame.image() + at, (byte) (image[at] ^ 1 << random.nextInt(8)));
          assertRefused(expected, where + ", byte " + at + " of its list changed");
          outcome.listBytes++;
        }
        for (final Frame other : chain) {
          if (other != frame && fits(other, frame)) {
            replace(frames, frame, other);
            assertRefused(expected, where + ", replaced by the fragment at " + other.offset());
            outcome.samePage++;
          }
        }
        int others = 0;
        for (final Frame other : frames.ofKind(frame.kind())) {
          if (others < DAMAGES && !chain.contains(other) && fits(other, frame)
              && !Arrays.equals(image, frames.image(other))) {
            replace(frames, frame, other);
            assertRefused(expected, where + ", replaced by the page at " + other.offset());
            outcome.otherPlace++;
            others++;
          }
        }
      }
    }
    frames.restore();
    assertEquals(expected, everything());

    outcomes.forEach((kind, outcome) -> System.out.printf(
        "%s, window %d, %s, %s: %d fragments, longest chain %d; refused: %d changed bytes, %d changed bytes of lists, "
            + "%d fragments of the same page, %d pages of other places%n",
        versioning, window, forms, kind, outcome.fragments, outcome.longest, outcome.bytes, outcome.listBytes,
        outcome.samePage, outcome.otherPlace));
    if (forms == FragmentForms.BY_TURNS) {
      // What one form lacks in a small store the other one has: they are the fragments of one chain.
      final Outcomes rows = outcomes.remove(PageKind.ROW_PAGE);
      final Outcomes slots = outcomes.get(PageKind.KEYVALUELEAFPAGE);
      assertTrue(rows != null && slots != null, "a form is missing: " + outcomes.keySet());
      slots.longest = Math.max(slots.longest, rows.longest);
      slots.listBytes += rows.listBytes;
      slots.samePage += rows.samePage;
    }
    final Set<PageKind> needed = forms.kinds();
    needed.addAll(EnumSet.of(PageKind.HOT_LEAF_PAGE, PageKind.NODE_HISTORY_PAGE));
    needed.retainAll(outcomes.keySet());
    assertEquals(3, needed.size(), needed.toString());
    for (final PageKind kind : needed) {
      final Outcomes outcome = outcomes.get(kind);
      assertTrue(outcome != null && outcome.fragments > 0, "no fragment of " + kind + " was needed");
      if (versioning != VersioningType.FULL) {
        assertTrue(outcome.longest > 1, "no chain of " + kind);
        assertTrue(outcome.listBytes > 0, "no list of " + kind);
        assertTrue(outcome.samePage > 0, "no fragment of " + kind + " fits into the place of another");
      }
    }
  }

  /** Whether the frame of {@code page} has room in the place of {@code place}. */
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

  /** The read must fail, and as corruption. */
  private void assertRefused(final String expected, final String what) {
    RuntimeException refusal = null;
    try {
      assertEquals(expected, everything(), what + ": a wrong answer");
    } catch (final RuntimeException e) {
      refusal = e;
    }
    assertNotNull(refusal, what + ": answered as if nothing had happened");
    Throwable cause = refusal;
    while (cause != null && !(cause instanceof SirixCorruptionException)) {
      cause = cause.getCause();
    }
    if (cause == null) {
      throw new AssertionError(what + ": not reported as corruption", refusal);
    }
  }

  /** Whether everything can be read without the frame that was made unreadable. */
  private boolean isAnswered(final String expected) {
    try {
      assertEquals(expected, everything(), "a wrong answer");
      return true;
    } catch (final RuntimeException refusal) {
      return false;
    }
  }

  /** The chains that the references written last name, one for each head. */
  private List<List<Frame>> chains(final Map<Long, Frame> byKey) throws IOException {
    final ResourceConfiguration configuration = ParentPageStores.configuration(database);
    final Map<Long, PageReference> newest = new HashMap<>();
    int revision = 0;
    for (final StoredPage page : ParentPageStores.pages(database)) {
      revision = Math.max(revision, page.revision());
      for (final PageReference child : ParentPageStores.children(configuration, page)) {
        if (child.getKey() != Constants.NULL_ID_LONG && byKey.containsKey(child.getKey())) {
          newest.put(child.getKey(), child);
        }
      }
    }
    final List<List<Frame>> chains = new ArrayList<>();
    for (final PageReference head : newest.values()) {
      final List<Frame> chain = new ArrayList<>();
      chain.add(byKey.get(head.getKey()));
      for (final PageFragmentKey older : head.getPageFragments()) {
        chain.add(byKey.get(older.key()));
      }
      chains.add(chain);
    }
    return chains;
  }

  private void createStore(final VersioningType versioning, final int window) {
    database = directory.resolve("database");
    final StringBuilder json = new StringBuilder("[{\"name\":\"name 0\"}");
    for (int i = 1; i < NAMES; i++) {
      json.append(",{\"name\":\"name ").append(i * 7919 % NAMES).append("\"}");
    }
    json.append(']');
    casIndex = IndexDefs.createCASIdxDef(false, Type.STR, Set.of(parse("/[]/name", PathParser.Type.JSON)), 0,
        IndexDef.DbType.JSON);
    Databases.createJsonDatabase(new DatabaseConfiguration(database));
    try (Database<JsonResourceSession> opened = Databases.openJsonDatabase(database)) {
      opened.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                 .versioningApproach(versioning)
                                                 .maxNumberOfRevisionsToRestore(window)
                                                 .storageType(StorageType.FILE_CHANNEL)
                                                 .byteHandlerPipeline(new ByteHandlerPipeline())
                                                 .buildPathSummary(true)
                                                 .build());
      try (JsonResourceSession session = opened.beginResourceSession(RESOURCE);
          JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json.toString()), JsonNodeTrx.Commit.NO);
        writer.moveToDocumentRoot();
        session.getWtxIndexController(writer.getRevisionNumber()).createIndexes(Set.of(casIndex), writer);
        writer.commit();
        for (int revision = 2; revision <= REVISIONS; revision++) {
          writer.moveToDocumentRoot();
          writer.moveToFirstChild();
          writer.moveToFirstChild();
          for (int record = 0; record < revision % 3; record++) {
            writer.moveToRightSibling();
          }
          writer.moveToFirstChild();
          // One length for every revision, so that a fragment has room in the place of another.
          writer.setStringValue("changed " + (100 + revision));
          writer.commit();
        }
      }
    }
  }

  /**
   * Every node, its history and every index entry of the two newest revisions, read with empty
   * caches. With a window of 2 one of two neighbouring revisions of a page is whole.
   */
  private String everything() {
    Databases.clearGlobalCaches();
    final StringBuilder all = new StringBuilder(1 << 14);
    try (Database<JsonResourceSession> opened = Databases.openJsonDatabase(database);
        JsonResourceSession session = opened.beginResourceSession(RESOURCE)) {
      for (int revision = REVISIONS - 1; revision <= REVISIONS; revision++) {
        everything(session, revision, all);
      }
    }
    return all.toString();
  }

  private void everything(final JsonResourceSession session, final int revision, final StringBuilder all) {
    try (JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
      for (long key = 0; key <= reader.getMaxNodeKey(); key++) {
        if (reader.moveTo(key)) {
          all.append(key).append(' ').append(reader.getKind()).append(' ').append(reader.getName()).append(' ');
          all.append(reader.getValue()).append(' ').append(reader.getParentKey());
          final DataRecord history = reader.getStorageEngineReader().getRecord(key, IndexType.RECORD_TO_REVISIONS, 0);
          if (history instanceof RevisionReferencesNode revisions) {
            all.append(' ').append(Arrays.toString(revisions.getRevisions()));
          }
          all.append('\n');
        }
      }
      final Iterator<NodeReferences> found =
          session.getRtxIndexController(revision)
                 .openCASIndex(reader.getStorageEngineReader(), casIndex, (CASFilter) null);
      while (found.hasNext()) {
        all.append(found.next().getNodeKeys()).append('\n');
      }
    }
  }
}
