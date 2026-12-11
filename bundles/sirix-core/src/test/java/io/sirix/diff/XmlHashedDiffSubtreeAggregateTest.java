package io.sirix.diff;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.Database;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.cache.IndexLogKey;
import io.sirix.diff.DiffFactory.DiffOptimized;
import io.sirix.diff.DiffFactory.DiffType;
import io.sirix.io.StorageType;
import io.sirix.index.IndexType;
import io.sirix.node.Bytes;
import io.sirix.node.interfaces.Node;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.service.xml.serialize.XmlSerializer;
import io.sirix.service.xml.shredder.XmlShredder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A change below an XML element must change that element's ROLLING hash and its ancestors' hashes
 * whatever happened to the element before, because the hashed diff skips a subtree whose root has
 * the same key and hash in both revisions.
 *
 * <p>
 * A move or a rename replaces the element's own hash and keeps its children's part (TXN-910).
 * Before that, both stored only the hash of the element's own record and dropped the contribution
 * of its children ({@code rollingRemove} zeroed the moved node's hash and {@code rollingAdd}
 * recomputed the own hash; {@code rollingUpdate} stored the own hash of the renamed node). A later
 * change below the element was still added to it and to its ancestors, but the next move or rename
 * dropped it again and took it out of the ancestors, so when the element returned to the place or
 * name it had, every hash on its ancestor path was what it had been before the change.
 */
final class XmlHashedDiffSubtreeAggregateTest {

  private static final String RESOURCE = "resource";

  @TempDir
  private Path directory;

  private record Difference(DiffType type, long newNodeKey, long oldNodeKey) {
  }

  @ParameterizedTest
  @ValueSource(ints = {1, 1010})
  void namespaceRenameAndRemovalPreserveHashContributionsAfterReopen(final int depth) {
    final Path path = directory.resolve("namespace");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    final long namespaceKey;
    try (final var database = Databases.openXmlDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                   .storageType(StorageType.FILE_CHANNEL)
                                                   .hashKind(HashType.ROLLING)
                                                   .useDeweyIDs(true)
                                                   .buildPathSummary(false)
                                                   .build());
      try (final var session = database.beginResourceSession(RESOURCE);
          final var writer = session.beginNodeTrx()) {
        for (int i = 0; i < depth; i++) {
          writer.insertElementAsFirstChild(new QNm("n"));
        }
        writer.insertElementAsFirstChild(new QNm("p"));
        writer.insertNamespace(new QNm("urn:before", "ns", ""));
        namespaceKey = writer.getNodeKey();
        writer.commit();
      }
    }
    Databases.clearGlobalCaches();
    try (final var database = Databases.openXmlDatabase(path);
        final var session = database.beginResourceSession(RESOURCE);
        final var persisted = session.beginNodeReadOnlyTrx();
        final var writer = session.beginNodeTrx();
        final var bytes = Bytes.elasticHeapByteBuffer()) {
      final var reader = persisted.getStorageEngineReader();
      final var loaded = reader.getRecordPage(new IndexLogKey(IndexType.DOCUMENT,
          reader.pageKey(namespaceKey, IndexType.DOCUMENT), 0, persisted.getRevisionNumber()));
      assertNotNull(loaded);
      final var page = (KeyValueLeafPage) loaded.page();
      assertEquals(depth > 1, page.getPageReference(namespaceKey) != null,
          "the reopened fixture must cover both inline and overflow namespace records");
      assertTrue(writer.moveTo(namespaceKey));
      final Node original = writer.getStorageEngineWriter().getRecord(namespaceKey, IndexType.DOCUMENT, -1);
      final long oldOwn = original.computeHash(bytes);
      final long[] keys = new long[depth + 2];
      final long[] hashes = new long[keys.length];
      for (int i = 0; i < keys.length; i++) {
        assertTrue(writer.moveToParent());
        keys[i] = writer.getNodeKey();
        hashes[i] = writer.getHash();
      }
      assertTrue(writer.moveTo(namespaceKey));
      writer.setName(new QNm("urn:after", "ns", ""));
      final Node renamed = writer.getStorageEngineWriter().getRecord(namespaceKey, IndexType.DOCUMENT, -1);
      final long newOwn = renamed.computeHash(bytes);
      assertNotEquals(oldOwn, newOwn);
      assertEquals(newOwn, writer.getHash(), "TXN-909: a namespace stores exactly its own hash");
      long factor = 77081L;
      for (int i = 0; i < keys.length; i++) {
        assertTrue(writer.moveTo(keys[i]));
        assertEquals(hashes[i] + (newOwn - oldOwn) * factor, writer.getHash(),
            "TXN-910: each ancestor receives the namespace's own-hash difference once");
        factor *= 77081L;
      }
      assertTrue(writer.moveTo(namespaceKey));
      writer.remove();
      factor = 77081L;
      for (int i = 0; i < keys.length; i++) {
        assertTrue(writer.moveTo(keys[i]));
        assertEquals(hashes[i] - oldOwn * factor, writer.getHash(),
            "removing the renamed namespace removes exactly its contribution");
        factor *= 77081L;
      }
      writer.commit();
    }
  }

  private static final class Recorder implements DiffObserver {
    private final List<Difference> differences = new ArrayList<>();
    private int sameHashes;

    @Override
    public void diffListener(final DiffType diffType, final long newNodeKey, final long oldNodeKey,
        final DiffDepth depth) {
      if (diffType == DiffType.SAMEHASH) {
        sameHashes++;
      } else if (diffType != DiffType.SAME && diffType != DiffType.REPLACEDOLD) {
        differences.add(new Difference(diffType, newNodeKey, oldNodeKey));
      }
    }

    @Override
    public void diffDone() {}
  }

  /** Revision 2 moves {@code <m>}; revision 3 changes its text and moves it away and back. */
  @Test
  void hashedDiffReportsATextChangeBelowAnElementThatMovesAwayAndBack() {
    final Consumer<XmlNodeTrx> behindB = writer -> moveBehind(writer, "m", "b");
    final Consumer<XmlNodeTrx> behindA = writer -> moveBehind(writer, "m", "a");
    assertHashedDiffEqualsFullDiff("<root><p><a/><m>1</m><b/><c/></p></root>", 2, 3, behindB,
        ((Consumer<XmlNodeTrx>) writer -> setText(writer, "m", "2")).andThen(behindA).andThen(behindB));
  }

  /** The same with one operation per revision: revision 2 against revision 5. */
  @Test
  void hashedDiffReportsATextChangeBelowAnElementThatMovedAwayAndBackInLaterRevisions() {
    assertHashedDiffEqualsFullDiff("<root><p><a/><m>1</m><b/><c/></p></root>", 2, 5,
        writer -> moveBehind(writer, "m", "b"), writer -> setText(writer, "m", "2"),
        writer -> moveBehind(writer, "m", "a"), writer -> moveBehind(writer, "m", "b"));
  }

  /**
   * Revision 2 renames {@code <m>} to {@code <x>}; revision 3 changes its text, renames it and
   * renames it back.
   */
  @Test
  void hashedDiffReportsATextChangeBelowAnElementThatIsRenamedAndRenamedBack() {
    assertHashedDiffEqualsFullDiff("<root><p><a/><m>1</m><b/></p></root>", 2, 3, writer -> rename(writer, "m", "x"),
        writer -> {
          setText(writer, "x", "2");
          rename(writer, "x", "y");
          rename(writer, "y", "x");
        });
  }

  /** Passed before the fix too: with no earlier move or rename the children's part was kept. */
  @Test
  void hashedDiffReportsATextChangeBelowAnElementThatWasNeverMovedBefore() {
    assertHashedDiffEqualsFullDiff("<root><p><a/><m>1</m><b/><c/></p></root>", 1, 2, writer -> {
      setText(writer, "m", "2");
      moveBehind(writer, "m", "b");
      moveBehind(writer, "m", "a");
    });
  }

  @SafeVarargs
  private void assertHashedDiffEqualsFullDiff(final String document, final int oldRevision, final int newRevision,
      final Consumer<XmlNodeTrx>... commits) {
    try (final var database = database("db" + System.nanoTime());
        final var session = database.beginResourceSession(RESOURCE)) {
      try (final XmlNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(document), XmlNodeTrx.Commit.No);
        writer.commit();
        for (final Consumer<XmlNodeTrx> commit : commits) {
          commit.accept(writer);
          writer.commit();
        }
      }
      final String before = serialize(session, oldRevision);
      final String after = serialize(session, newRevision);
      assertNotEquals(before, after, "the two revisions must differ");
      final Recorder full = diff(session, oldRevision, newRevision, DiffOptimized.NO);
      final Recorder hashed = diff(session, oldRevision, newRevision, DiffOptimized.HASHED);
      assertFalse(full.differences.isEmpty(), "the full comparison must report the change");
      assertEquals(full.differences, hashed.differences,
          "the hashed diff must report the differences of the full comparison (it skipped " + hashed.sameHashes
              + " subtree(s) as SAMEHASH) for " + before + " -> " + after);
    }
  }

  private static Recorder diff(final XmlResourceSession session, final int oldRevision, final int newRevision,
      final DiffOptimized optimized) {
    final Recorder recorder = new Recorder();
    DiffFactory.invokeFullXmlDiff(new DiffFactory.Builder<XmlNodeReadOnlyTrx, XmlNodeTrx>(session, newRevision,
        oldRevision, optimized, Set.of(recorder)).isGUI(false).skipSubtrees(true));
    return recorder;
  }

  private static void moveBehind(final XmlNodeTrx writer, final String moved, final String anchor) {
    assertTrue(moveToElement(writer, moved));
    final long key = writer.getNodeKey();
    assertTrue(moveToElement(writer, anchor));
    writer.moveSubtreeToRightSibling(key);
  }

  private static void setText(final XmlNodeTrx writer, final String element, final String value) {
    assertTrue(moveToElement(writer, element));
    assertTrue(writer.moveToFirstChild());
    writer.setValue(value);
  }

  private static void rename(final XmlNodeTrx writer, final String from, final String to) {
    assertTrue(moveToElement(writer, from));
    writer.setName(new QNm(to));
  }

  private static boolean moveToElement(final XmlNodeTrx writer, final String name) {
    writer.moveToDocumentRoot();
    return descend(writer, name);
  }

  private static boolean descend(final XmlNodeTrx writer, final String name) {
    if (!writer.moveToFirstChild()) {
      return false;
    }
    do {
      final QNm current = writer.getName();
      if (current != null && name.equals(current.getLocalName())) {
        return true;
      }
      final long key = writer.getNodeKey();
      if (descend(writer, name)) {
        return true;
      }
      assertTrue(writer.moveTo(key));
    } while (writer.moveToRightSibling());
    return false;
  }

  private static String serialize(final XmlResourceSession session, final int revision) {
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    XmlSerializer.newBuilder(session, out, revision).build().call();
    return out.toString(StandardCharsets.UTF_8);
  }

  private Database<XmlResourceSession> database(final String name) {
    final Path path = directory.resolve(name);
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    final var database = Databases.openXmlDatabase(path);
    database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                 .storageType(StorageType.FILE_CHANNEL)
                                                 .hashKind(HashType.ROLLING)
                                                 .build());
    return database;
  }
}
