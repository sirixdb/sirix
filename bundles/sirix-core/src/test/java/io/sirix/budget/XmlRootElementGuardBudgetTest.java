package io.sirix.budget;

import com.sun.management.ThreadMXBean;
import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AbstractNodeReadOnlyTrx;
import io.sirix.access.trx.node.AbstractNodeTrxImpl;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineWriter;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.lang.management.ManagementFactory;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * JAPI-304 clause 6: whether the document has a root element is asked for an element at the top
 * level and for no other one. A top level of many comments makes the question expensive, so an edit
 * below the root element that asked it would read more pages there than in a document without them.
 * The suite runs in the lane without a top compilation tier: escape analysis removes an allocation
 * in one of the two compared documents and not in the other, which says nothing about the rule.
 */
@Isolated
@Verifies(value = "JAPI-304", kind = "budget")
final class XmlRootElementGuardBudgetTest {

  private static final int COMMENTS = 300;
  private static final int EDITS = 512;

  /** Not measured: the first pass of a transaction allocates another number of bytes. */
  private static final int WARM_UPS = 2;
  private static final int MEASURED = 4;
  private static final QNm NAME = new QNm("n");

  /** The edits below the root element; each leaves the cursor on the element it is about. */
  private enum Edit {
    FIRST_CHILD {
      @Override
      void run(final XmlNodeTrx writer, final long root, final long child, final long other) {
        writer.moveTo(root);
        writer.insertElementAsFirstChild(NAME);
      }
    },
    LEFT_SIBLING {
      @Override
      void run(final XmlNodeTrx writer, final long root, final long child, final long other) {
        writer.moveTo(child);
        writer.insertElementAsLeftSibling(NAME);
      }
    },
    RIGHT_SIBLING {
      @Override
      void run(final XmlNodeTrx writer, final long root, final long child, final long other) {
        writer.moveTo(child);
        writer.insertElementAsRightSibling(NAME);
      }
    },
    MOVE {
      @Override
      void run(final XmlNodeTrx writer, final long root, final long child, final long other) {
        writer.moveTo(child);
        if (writer.getRightSiblingKey() == other) {
          writer.moveTo(other);
          writer.moveSubtreeToRightSibling(child);
        } else {
          writer.moveSubtreeToRightSibling(other);
        }
      }
    };

    abstract void run(XmlNodeTrx writer, long root, long child, long other);
  }

  @TempDir
  Path directory;

  @ParameterizedTest
  @EnumSource(Edit.class)
  void anEditBelowTheRootElementReadsNothingForTheRule(final Edit edit) throws Exception {
    final long alone = pageLookups(edit, 0);
    final long besideComments = pageLookups(edit, COMMENTS);
    System.out.printf("ROOT_ELEMENT_GUARD %s lookups=%d with %d comments=%d%n", edit, alone, COMMENTS, besideComments);
    assertTrue(alone > 0, "the edits look their pages up through the counted writer");
    assertEquals(alone, besideComments);
  }

  @ParameterizedTest
  @EnumSource(Edit.class)
  void anEditBelowTheRootElementAllocatesNothingForTheRule(final Edit edit) {
    final long alone = allocated(edit, 0);
    final long besideComments = allocated(edit, COMMENTS);
    System.out.printf("ROOT_ELEMENT_GUARD %s bytes=%d with %d comments=%d%n", edit, alone / EDITS, COMMENTS,
        besideComments / EDITS);
    assertEquals(alone / EDITS, besideComments / EDITS);
  }

  /** The question itself reads each top-level node once, up to the root element. */
  @Test
  void aRootElementCostsOneWalkOverTheTopLevelNodes() throws Exception {
    final long[] lookups = new long[2];
    for (int i = 0; i < 2; i++) {
      final int comments = i * COMMENTS;
      final int run = i;
      open("top" + i, comments, (writer, root) -> {
        writer.moveTo(root);
        writer.remove();
        writer.moveToDocumentRoot();
        try (final PageLookups counted = new PageLookups(writer)) {
          writer.insertElementAsFirstChild(NAME);
          lookups[run] = counted.count;
        }
      });
    }
    assertEquals(COMMENTS, lookups[1] - lookups[0], COMMENTS / 10.0);
  }

  private long pageLookups(final Edit edit, final int comments) throws Exception {
    final long[] lookups = new long[1];
    open("lookups" + comments, comments, (writer, root) -> {
      final long child = writer.insertElementAsFirstChild(NAME).getNodeKey();
      final long other = writer.insertElementAsRightSibling(NAME).getNodeKey();
      try (final PageLookups counted = new PageLookups(writer)) {
        for (int i = 0; i < 8; i++) {
          edit.run(writer, root, child, other);
        }
        lookups[0] = counted.count;
      }
    });
    return lookups[0];
  }

  private long allocated(final Edit edit, final int comments) {
    final ThreadMXBean counter = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    assertTrue(counter.isThreadAllocatedMemoryEnabled());
    final long thread = Thread.currentThread().threadId();
    final long[] bytes = {Long.MAX_VALUE};
    open("bytes" + comments, comments, (writer, root) -> {
      final long child = writer.insertElementAsFirstChild(NAME).getNodeKey();
      final long other = writer.insertElementAsRightSibling(NAME).getNodeKey();
      for (int pass = 0; pass < WARM_UPS + MEASURED; pass++) {
        final long before = counter.getThreadAllocatedBytes(thread);
        for (int i = 0; i < EDITS; i++) {
          edit.run(writer, root, child, other);
        }
        final long used = counter.getThreadAllocatedBytes(thread) - before;
        if (pass >= WARM_UPS) {
          bytes[0] = Math.min(bytes[0], used);
        }
      }
    });
    return bytes[0];
  }

  private void open(final String name, final int comments, final Work work) {
    Databases.createXmlDatabase(new DatabaseConfiguration(directory.resolve(name)));
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(directory.resolve(name))) {
      database.createResource(ResourceConfiguration.newBuilder("resource").buildPathSummary(false).build());
      try (final XmlResourceSession session = database.beginResourceSession("resource");
          final XmlNodeTrx writer = session.beginNodeTrx()) {
        final long root = writer.insertElementAsFirstChild(new QNm("r")).getNodeKey();
        for (int i = 0; i < comments; i++) {
          writer.moveTo(root);
          writer.insertCommentAsLeftSibling("c");
        }
        writer.commit();
        writer.moveTo(root);
        work.run(writer, root);
        writer.rollback();
      } catch (final ReflectiveOperationException failure) {
        throw new AssertionError(failure);
      }
    }
  }

  private interface Work {
    void run(XmlNodeTrx writer, long root) throws ReflectiveOperationException;
  }

  /** Counts the pages the write cursor looks up, one for each node it moves to. */
  private static final class PageLookups implements AutoCloseable {
    private final Object cursor;
    private final Field writerField;
    private final StorageEngineWriter original;
    private long count;

    private PageLookups(final XmlNodeTrx transaction) throws ReflectiveOperationException {
      final Field cursorField = AbstractNodeTrxImpl.class.getDeclaredField("nodeReadOnlyTrx");
      cursorField.setAccessible(true);
      cursor = cursorField.get(transaction);
      writerField = AbstractNodeReadOnlyTrx.class.getDeclaredField("cachedWriter");
      writerField.setAccessible(true);
      original = (StorageEngineWriter) writerField.get(cursor);
      writerField.set(cursor, Proxy.newProxyInstance(StorageEngineWriter.class.getClassLoader(),
          new Class<?>[] {StorageEngineWriter.class}, (proxy, method, arguments) -> {
            if (method.getName().equals("getModifiedPageForRead")) {
              count++;
            }
            try {
              return method.invoke(original, arguments);
            } catch (final InvocationTargetException failure) {
              throw failure.getCause();
            }
          }));
    }

    @Override
    public void close() throws IllegalAccessException {
      writerField.set(cursor, original);
    }
  }
}
