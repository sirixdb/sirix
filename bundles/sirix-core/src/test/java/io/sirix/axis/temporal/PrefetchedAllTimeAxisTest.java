package io.sirix.axis.temporal;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import io.sirix.Holder;
import io.sirix.XmlTestHelper;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.test.IteratorTester;
import io.sirix.utils.XmlDocumentCreator;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.spy;

/**
 * Verifies that {@link PrefetchedAllTimeAxis} yields the same sequence as the
 * sequential {@link AllTimeAxis} — pinning correctness across the look-ahead /
 * virtual-thread pipeline introduced by the prefetcher.
 */
public final class PrefetchedAllTimeAxisTest {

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
  public void testAxis() {
    try (final XmlNodeReadOnlyTrx firstReader = holder.getResourceSession().beginNodeReadOnlyTrx(1);
        final XmlNodeReadOnlyTrx secondReader = holder.getResourceSession().beginNodeReadOnlyTrx(2);
        final XmlNodeReadOnlyTrx thirdReader = holder.getXmlNodeReadTrx()) {
      new IteratorTester<>(ITERATIONS, List.of(firstReader, secondReader, thirdReader), () ->
          new PrefetchedAllTimeAxis<>(holder.getResourceSession(), holder.getXmlNodeReadTrx())
      ).test();
    }
  }

  @Test
  public void testAxisWithDeletedNode() {
    try (final XmlNodeTrx wtx = holder.getResourceSession().beginNodeTrx()) {
      wtx.moveTo(4);
      wtx.insertCommentAsRightSibling("foooooo");

      // Revision 4.
      wtx.commit();

      wtx.moveTo(4);
      wtx.remove();

      // Revision 5.
      wtx.commit();
    }

    try (final XmlNodeReadOnlyTrx firstReader = holder.getResourceSession().beginNodeReadOnlyTrx(1);
        final XmlNodeReadOnlyTrx secondReader = holder.getResourceSession().beginNodeReadOnlyTrx(2);
        final XmlNodeReadOnlyTrx thirdReader = holder.getResourceSession().beginNodeReadOnlyTrx(3);
        final XmlNodeReadOnlyTrx fourthReader = holder.getResourceSession().beginNodeReadOnlyTrx(4)) {

      firstReader.moveTo(4);
      secondReader.moveTo(4);
      thirdReader.moveTo(4);
      fourthReader.moveTo(4);

      new IteratorTester<>(ITERATIONS, List.of(firstReader, secondReader, thirdReader, fourthReader), () ->
          new PrefetchedAllTimeAxis<>(fourthReader.getResourceSession(), fourthReader)
      ).test();
    }
  }

  /**
   * Three concurrent contracts of the prefetcher must hold:
   *
   * <ul>
   *   <li><b>Full iteration:</b> every rtx the axis opens is either yielded (and closed
   *       by the consumer) or closed by the axis. activeTrxCount returns to baseline.</li>
   *   <li><b>Constructor-without-iterate:</b> the lazy ramp-up means constructing the
   *       axis must not open any rtx; close() then is a no-op.</li>
   *   <li><b>Mid-iteration abandon:</b> consumer pulls one rtx, calls close(); every rtx an
   *       in-flight task opened must be released BY THE TIME close() returns —
   *       {@code RevisionPrefetcher.close()} drains its tasks rather than cancelling them, so
   *       activeTrxCount is back at baseline immediately, with nothing left in flight.</li>
   * </ul>
   */
  @Test
  public void prefetchedAllTimeAxis_noLeakUnderFullIteration() {
    final int baseline = holder.getResourceSession().activeTrxCount();

    final XmlNodeReadOnlyTrx pivot = holder.getXmlNodeReadTrx();
    final PrefetchedAllTimeAxis<XmlNodeReadOnlyTrx, XmlNodeTrx> axis =
        new PrefetchedAllTimeAxis<>(pivot.getResourceSession(), pivot);
    while (axis.hasNext()) {
      axis.next().close();
    }
    axis.close();

    assertEquals("PrefetchedAllTimeAxis must not leak rtxs after full iteration",
        baseline, holder.getResourceSession().activeTrxCount());
  }

  @Test
  public void prefetchedAllTimeAxis_constructorWithoutIterate_isLazyAndLeakFree() {
    final int baseline = holder.getResourceSession().activeTrxCount();

    final XmlNodeReadOnlyTrx pivot = holder.getXmlNodeReadTrx();
    final PrefetchedAllTimeAxis<XmlNodeReadOnlyTrx, XmlNodeTrx> axis =
        new PrefetchedAllTimeAxis<>(pivot.getResourceSession(), pivot);
    // Don't iterate. The lazy contract says no opens until first poll; closing
    // immediately must keep activeTrxCount at baseline.
    axis.close();

    assertEquals(
        "PrefetchedAllTimeAxis constructed without iteration must open no rtx",
        baseline, holder.getResourceSession().activeTrxCount());
  }

  @Test
  public void prefetchedAllTimeAxis_abandonAfterOneItem_releasesPrefetched() {
    final int baseline = holder.getResourceSession().activeTrxCount();

    final XmlNodeReadOnlyTrx pivot = holder.getXmlNodeReadTrx();
    final PrefetchedAllTimeAxis<XmlNodeReadOnlyTrx, XmlNodeTrx> axis =
        new PrefetchedAllTimeAxis<>(pivot.getResourceSession(), pivot);
    if (axis.hasNext()) {
      axis.next().close();
    }
    axis.close();

    // Asserted straight after close(), with no polling: RevisionPrefetcher.close() drains its
    // in-flight tasks, so releasing the prefetched rtxs is part of its contract rather than
    // something that merely happens soon afterwards. Waiting here would hide a regression in that
    // contract behind a timeout — and did, flakily, when the runner was loaded.
    assertEquals(
        "PrefetchedAllTimeAxis must release prefetched rtxs when consumer abandons mid-iteration",
        baseline, holder.getResourceSession().activeTrxCount());
  }

  @Test
  public void boundedWalkNeverOpensPastItsCeiling() {
    final XmlResourceSession session = spy(holder.getResourceSession());
    final AtomicInteger highestOpened = new AtomicInteger();
    doAnswer(invocation -> {
      final int revision = invocation.getArgument(0);
      highestOpened.accumulateAndGet(revision, Math::max);
      return invocation.callRealMethod();
    }).when(session).beginNodeReadOnlyTrx(anyInt());
    final List<List<Integer>> inclusive = List.of(List.of(), List.of(1), List.of(1, 2), List.of(1, 2, 3));
    final int baseline = session.activeTrxCount();
    try (final XmlNodeReadOnlyTrx pivot = holder.getResourceSession().beginNodeReadOnlyTrx(1)) {
      for (final int ceiling : new int[] {0, 1, 2, 3}) {
        highestOpened.set(0);
        final List<Integer> revisions = new ArrayList<>();
        try (final PrefetchedAllTimeAxis<XmlNodeReadOnlyTrx, XmlNodeTrx> axis =
            new PrefetchedAllTimeAxis<>(session, pivot, ceiling)) {
          while (axis.hasNext()) {
            try (final XmlNodeReadOnlyTrx reader = axis.next()) {
              revisions.add(reader.getRevisionNumber());
            }
          }
        }
        final List<Integer> expected = inclusive.get(ceiling);
        assertEquals(expected, revisions);
        assertEquals(expected.isEmpty() ? 0 : ceiling, highestOpened.get());
        assertEquals(baseline + 1, session.activeTrxCount());
      }
    }
    assertEquals(baseline, session.activeTrxCount());
  }

  @Test
  public void negativeCeilingIsRefused() {
    final XmlResourceSession session = holder.getResourceSession();
    final XmlNodeReadOnlyTrx pivot = holder.getXmlNodeReadTrx();
    assertThrows(IllegalArgumentException.class, () -> new PrefetchedAllTimeAxis<>(session, pivot, -1));
  }
}
