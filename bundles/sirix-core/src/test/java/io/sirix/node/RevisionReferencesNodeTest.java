package io.sirix.node;

import io.sirix.node.BytesOut;
import io.sirix.node.Bytes;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import io.sirix.JsonTestHelper;
import io.sirix.api.StorageEngineWriter;

import java.io.IOException;
import java.nio.ByteBuffer;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertSame;

public final class RevisionReferencesNodeTest {

  private StorageEngineWriter storageEngineWriter;

  @Before
  public void setUp() {
    JsonTestHelper.deleteEverything();
    final var database = JsonTestHelper.getDatabase(JsonTestHelper.PATHS.PATH1.getFile());
    storageEngineWriter = database.beginResourceSession(JsonTestHelper.RESOURCE).beginStorageEngineWriter();
  }

  @After
  public void tearDown() {
    JsonTestHelper.deleteEverything();
  }

  @Test
  public void test() throws IOException {
    final var node = new RevisionReferencesNode(1, new int[] {3, 7, 8});
    assertArrayEquals(new int[] {3, 7, 8}, node.getRevisions());
    node.addRevision(13);
    checkNode(node);

    // Serialize and deserialize node.
    final BytesOut<?> data = Bytes.elasticOffHeapByteBuffer();
    node.getKind().serialize(data, node, storageEngineWriter.getResourceSession().getResourceConfig());
    final RevisionReferencesNode node2 =
        (RevisionReferencesNode) node.getKind()
                                     .deserialize(data.asBytesIn(), node.getNodeKey(), null,
                                         storageEngineWriter.getResourceSession().getResourceConfig());
    checkNode(node2);
  }

  private void checkNode(RevisionReferencesNode node) {
    assertEquals(NodeKind.REVISION_REFERENCES_NODE, node.getKind());
    assertEquals(1, node.getNodeKey());
    assertArrayEquals(new int[] {3, 7, 8, 13}, node.getRevisions());

    final var otherNode = new RevisionReferencesNode(1, new int[] {3, 7, 8, 13});
    assertEquals(node, otherNode);
    assertEquals(otherNode, node);

    final var otherUnequalNodeDueToValue = new RevisionReferencesNode(1, new int[] {3, 7, 8});
    assertNotEquals(node, otherUnequalNodeDueToValue);
    assertNotEquals(otherUnequalNodeDueToValue, node);
  }

  /** VER-207: a revision is listed once however often its commit writes the record. */
  @Test
  public void aRevisionIsListedOnceHoweverOftenItIsAdded() {
    final var node = new RevisionReferencesNode(1, new int[] {3, 7});
    assertSame(node, node.addRevision(8));
    assertSame("adding the newest revision again changes nothing and still answers with the node", node,
        node.addRevision(8));
    assertArrayEquals(new int[] {3, 7, 8}, node.getRevisions());
    node.addRevision(9);
    assertArrayEquals(new int[] {3, 7, 8, 9}, node.getRevisions());
  }

  @Test
  public void aNodeWithoutRevisionsTakesItsFirst() {
    final var node = new RevisionReferencesNode(1, new int[] {});
    assertSame(node, node.addRevision(4));
    assertArrayEquals(new int[] {4}, node.getRevisions());
  }

  @Test(expected = UnsupportedOperationException.class)
  public void testGetRevisionMethodOperationNotSupportedException() {
    final var node = new RevisionReferencesNode(1, new int[] {});

    node.getPreviousRevisionNumber();
  }
}
