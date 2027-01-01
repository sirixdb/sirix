package io.sirix.axis.temporal;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import io.sirix.Holder;
import io.sirix.XmlTestHelper;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.axis.IncludeSelf;
import io.sirix.test.IteratorTester;
import io.sirix.utils.XmlDocumentCreator;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * Verifies that {@link PrefetchedPastAxis} yields the same sequence as the sequential
 * {@link PastAxis} — pinning correctness across the look-ahead / virtual-thread pipeline.
 */
public final class PrefetchedPastAxisTest {

  private static final int ITERATIONS = 5;

  private Holder holder;

  @Before
  public void setUp() {
    XmlTestHelper.deleteEverything();
    try (final XmlNodeTrx wtx = Holder.generateWtx().getXmlNodeTrx()) {
      XmlDocumentCreator.createVersioned(wtx);
    }
    holder = Holder.generateRtx();
  }

  @After
  public void tearDown() {
    holder.close();
    XmlTestHelper.closeEverything();
  }

  @Test
  public void testPastOrSelfAxis() {
    final XmlNodeReadOnlyTrx firstRtx = holder.getResourceSession().beginNodeReadOnlyTrx(1);
    final XmlNodeReadOnlyTrx secondRtx = holder.getResourceSession().beginNodeReadOnlyTrx(2);
    final XmlNodeReadOnlyTrx thirdRtx = holder.getXmlNodeReadTrx();

    new IteratorTester<>(ITERATIONS, List.of(thirdRtx, secondRtx, firstRtx),
        () -> new PrefetchedPastAxis<>(thirdRtx.getResourceSession(), thirdRtx, IncludeSelf.YES)).test();
  }

  @Test
  public void testPastAxis() {
    final XmlNodeReadOnlyTrx firstRtx = holder.getResourceSession().beginNodeReadOnlyTrx(1);
    final XmlNodeReadOnlyTrx secondRtx = holder.getResourceSession().beginNodeReadOnlyTrx(2);
    final XmlNodeReadOnlyTrx thirdRtx = holder.getXmlNodeReadTrx();

    new IteratorTester<>(ITERATIONS, List.of(secondRtx, firstRtx),
        () -> new PrefetchedPastAxis<>(thirdRtx.getResourceSession(), thirdRtx)).test();
  }

  @Test
  public void testPastAxisWithRemovedNode() {
    try (final XmlNodeTrx wtx = holder.getResourceSession().beginNodeTrx()) {
      // Revision 4.
      wtx.commit();
      // Revision 5.
      wtx.commit();
    }

    try (final XmlNodeReadOnlyTrx thirdReader = holder.getResourceSession().beginNodeReadOnlyTrx(3);
        final XmlNodeReadOnlyTrx fourthReader = holder.getResourceSession().beginNodeReadOnlyTrx(4);
        final XmlNodeReadOnlyTrx fifthReader = holder.getResourceSession().beginNodeReadOnlyTrx(5)) {
      thirdReader.moveTo(16);
      fourthReader.moveTo(16);
      fifthReader.moveTo(16);

      new IteratorTester<>(ITERATIONS, List.of(fifthReader, fourthReader, thirdReader),
          () -> new PrefetchedPastAxis<>(fifthReader.getResourceSession(), fifthReader, IncludeSelf.YES)).test();
    }
  }

  /**
   * The reader of the first revision without the node cannot say how far its keys reach. The axis
   * passes the failure on and leaves no reader open: neither that one nor the one that was fetched
   * ahead for the revision below.
   */
  @Test
  public void failedFrontierReadReleasesTheReadersFetchedAhead() {
    try (final XmlNodeTrx wtx = holder.getResourceSession().beginNodeTrx()) {
      // Revision 4.
      wtx.commit();
      // Revision 5.
      wtx.commit();
    }
    final XmlResourceSession real = holder.getResourceSession();
    final IllegalStateException unreadable = new IllegalStateException("the frontier cannot be read");
    final CountDownLatch fetchedAhead = new CountDownLatch(1);
    // Revision 2 is the first without node 16 and revision 1 the one fetched ahead of it.
    final XmlResourceSession session = proxy(XmlResourceSession.class, real, (ignored, method, arguments) -> {
      final Object result = invoke(real, method, arguments);
      if (!method.getName().equals("beginNodeReadOnlyTrx") || arguments == null || arguments.length != 1
          || !(arguments[0] instanceof Integer revision)) {
        return result;
      }
      final XmlNodeReadOnlyTrx reader = (XmlNodeReadOnlyTrx) result;
      if (revision == 1) {
        fetchedAhead.countDown();
        return reader;
      }
      if (revision != 2) {
        return reader;
      }
      return proxy(XmlNodeReadOnlyTrx.class, reader, (alsoIgnored, read, values) -> {
        if (read.getName().equals("getMaxNodeKey")) {
          assertTrue("the reader of revision 1 is fetched ahead", fetchedAhead.await(30, TimeUnit.SECONDS));
          throw unreadable;
        }
        return invoke(reader, read, values);
      });
    });

    try (final XmlNodeReadOnlyTrx fifthReader = real.beginNodeReadOnlyTrx(5)) {
      fifthReader.moveTo(16);
      final int openBefore = real.activeTrxCount();
      final PrefetchedPastAxis<XmlNodeReadOnlyTrx, XmlNodeTrx> axis =
          new PrefetchedPastAxis<>(session, fifthReader, IncludeSelf.YES);
      final int[] found = {0};

      final IllegalStateException failure = assertThrows(IllegalStateException.class, () -> {
        while (axis.hasNext()) {
          try (XmlNodeReadOnlyTrx past = axis.next()) {
            assertEquals(16, past.getNodeKey());
            found[0]++;
          }
        }
      });

      assertSame(unreadable, failure);
      assertEquals("revisions 5, 4 and 3 hold the node", 3, found[0]);
      assertEquals("every reader of the axis is closed", openBefore, real.activeTrxCount());
    }
  }

  private static <T> T proxy(final Class<T> type, final T target, final InvocationHandler handler) {
    return type.cast(Proxy.newProxyInstance(target.getClass().getClassLoader(), new Class<?>[] {type}, handler));
  }

  private static Object invoke(final Object target, final Method method, final Object[] arguments) throws Throwable {
    try {
      return method.invoke(target, arguments);
    } catch (final InvocationTargetException failure) {
      throw failure.getCause();
    }
  }
}
