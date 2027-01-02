package io.sirix.access.trx.node.xml;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.budget.ZeroAllocationBudget;
import io.sirix.budget.ZeroAllocationBudget.Lane;
import io.sirix.index.IndexType;
import io.sirix.io.StorageType;
import io.sirix.node.NodeKind;
import io.sirix.node.interfaces.Node;
import io.sirix.node.interfaces.StructNode;
import io.sirix.service.xml.shredder.XmlShredder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** TXN-909. Replay the hash work of an import and its inverse over already writable records. */
@Isolated
final class XmlHashFoldAllocationBudgetTest {
  private static final int FOLDS = 4096;

  @Test
  void importAndRemovalReuseTheirStorage(@TempDir final Path directory) throws Throwable {
    final Path path = directory.resolve("xml");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (final var database = Databases.openXmlDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("resource")
                                                   .storageType(StorageType.FILE_CHANNEL)
                                                   .hashType(HashType.ROLLING)
                                                   .build());
      try (final var session = database.beginResourceSession("resource"); final var writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader("<root><e>value</e><n/></root>"),
            XmlNodeTrx.Commit.No);
        final long root = writer.getNodeKey();
        final long original = writer.getHash();
        assertTrue(writer.moveToFirstChild());
        final long element = writer.getNodeKey();
        final long neighbour = writer.getRightSiblingKey();
        assertTrue(writer.moveToFirstChild());
        final long text = writer.getNodeKey();
        // The fail-before gate also compiles this source against the former writer. Resolve the new
        // operations once, outside measurement. Exact calls preserve primitive arguments and results.
        final var lookup = MethodHandles.privateLookupIn(XmlNodeTrxImpl.class, MethodHandles.lookup());
        final var hashing = (XmlNodeHashing) lookup
                                                   .findVirtual(XmlNodeTrxImpl.class, "xmlHashing",
                                                       MethodType.methodType(XmlNodeHashing.class))
                                                   .invokeExact((XmlNodeTrxImpl) writer);
        final var before = lookup.findVirtual(XmlNodeHashing.class, "beforeRelink",
            MethodType.methodType(long.class, StructNode.class));
        final var relink = lookup.findVirtual(XmlNodeHashing.class, "relinkLeft",
            MethodType.methodType(long.class, StructNode.class, long.class));
        final var removed =
            lookup.findVirtual(XmlNodeHashing.class, "removedHash", MethodType.methodType(long.class, long.class, long.class));
        final var namePart = lookup.findVirtual(XmlNodeHashing.class, "namePartOfRemoved",
            MethodType.methodType(long.class, Node.class));
        final var insert = lookup.findVirtual(XmlNodeHashing.class, "inserted",
            MethodType.methodType(void.class, long.class, NodeKind.class, long.class, long.class, long.class));
        final var finish = lookup.findVirtual(XmlNodeHashing.class, "finishImport", MethodType.methodType(void.class));
        final var change = lookup.findVirtual(XmlNodeHashing.class, "applyChange",
            MethodType.methodType(void.class, long.class, long.class, long.class, long.class));
        final var records = writer.getStorageEngineWriter();
        hashing.setBulkInsert(true);
        // Detach and restore e's contribution and the surviving neighbour's left link. Replay the
        // fold over the same records to isolate hash work from parsing and node creation.
        final var windows = ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER,
            "XML rolling import fold and removal", FOLDS, 3, (operations, plantedObjects) -> {
              long matching = 0;
              for (int i = 0; i < operations; i++) {
                try {
                  final long subtree = (long) removed.invokeExact(hashing, element, (long) namePart.invokeExact(hashing,
                      (Node) records.prepareRecordForModification(element, IndexType.DOCUMENT, -1)));
                  final StructNode right = records.prepareRecordForModification(neighbour, IndexType.DOCUMENT, -1);
                  final long detached = (long) relink.invokeExact(hashing, right, -1L);
                  final StructNode parent = records.prepareRecordForModification(root, IndexType.DOCUMENT, -1);
                  change.invokeExact(hashing, root, (long) before.invokeExact(hashing, parent), -2L,
                      detached - subtree);
                  final StructNode sibling = records.prepareRecordForModification(neighbour, IndexType.DOCUMENT, -1);
                  final long attached = (long) relink.invokeExact(hashing, sibling, element);
                  final StructNode updated = records.prepareRecordForModification(root, IndexType.DOCUMENT, -1);
                  insert.invokeExact(hashing, element, NodeKind.ELEMENT, root,
                      (long) before.invokeExact(hashing, updated), attached);
                  insert.invokeExact(hashing, text, NodeKind.TEXT, element, 0L, 0L);
                  finish.invokeExact(hashing);
                } catch (final Throwable failure) {
                  throw new AssertionError(failure);
                }
                final StructNode restored = records.prepareRecordForModification(root, IndexType.DOCUMENT, -1);
                if (restored.getHash() == original) {
                  matching++;
                }
                if (i < plantedObjects) {
                  ZeroAllocationBudget.plant();
                }
              }
              return matching;
            });
        hashing.setBulkInsert(false);
        for (int window = 0; window < windows.results().length; window++) {
          assertEquals(FOLDS * (1L + (window & 1)), windows.results()[window]);
        }
        writer.rollback();
      }
    }
  }
}
