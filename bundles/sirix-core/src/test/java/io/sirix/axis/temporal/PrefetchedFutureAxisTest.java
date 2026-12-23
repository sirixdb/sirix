package io.sirix.axis.temporal;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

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
import static org.junit.Assert.assertThrows;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.spy;

/**
 * Verifies that {@link PrefetchedFutureAxis} yields the same sequence as the sequential
 * {@link FutureAxis} — pinning correctness across the look-ahead / virtual-thread pipeline.
 */
public final class PrefetchedFutureAxisTest {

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
  public void testFutureOrSelfAxis() {
    final XmlNodeReadOnlyTrx firstRtx = holder.getResourceSession().beginNodeReadOnlyTrx(1);
    final XmlNodeReadOnlyTrx secondRtx = holder.getResourceSession().beginNodeReadOnlyTrx(2);
    final XmlNodeReadOnlyTrx thirdRtx = holder.getXmlNodeReadTrx();

    new IteratorTester<>(ITERATIONS, List.of(firstRtx, secondRtx, thirdRtx),
        () -> new PrefetchedFutureAxis<>(firstRtx.getResourceSession(), firstRtx, IncludeSelf.YES)).test();
  }

  @Test
  public void testFutureAxis() {
    final XmlNodeReadOnlyTrx firstRtx = holder.getResourceSession().beginNodeReadOnlyTrx(1);
    final XmlNodeReadOnlyTrx secondRtx = holder.getResourceSession().beginNodeReadOnlyTrx(2);
    final XmlNodeReadOnlyTrx thirdRtx = holder.getXmlNodeReadTrx();

    new IteratorTester<>(ITERATIONS, List.of(secondRtx, thirdRtx),
        () -> new PrefetchedFutureAxis<>(firstRtx.getResourceSession(), firstRtx)).test();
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

    try (final XmlNodeReadOnlyTrx thirdReader = holder.getResourceSession().beginNodeReadOnlyTrx(3);
        final XmlNodeReadOnlyTrx fourthReader = holder.getResourceSession().beginNodeReadOnlyTrx(4)) {
      thirdReader.moveTo(4);
      fourthReader.moveTo(4);

      new IteratorTester<>(ITERATIONS, List.of(thirdReader, fourthReader),
          () -> new PrefetchedFutureAxis<>(thirdReader.getResourceSession(), thirdReader, IncludeSelf.YES)).test();
    }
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
        for (final IncludeSelf include : IncludeSelf.values()) {
          highestOpened.set(0);
          final List<Integer> revisions = new ArrayList<>();
          try (final PrefetchedFutureAxis<XmlNodeReadOnlyTrx, XmlNodeTrx> axis =
              new PrefetchedFutureAxis<>(session, pivot, include, ceiling)) {
            while (axis.hasNext()) {
              try (final XmlNodeReadOnlyTrx reader = axis.next()) {
                revisions.add(reader.getRevisionNumber());
              }
            }
          }
          final List<List<Integer>> exclusive = List.of(List.of(), List.of(), List.of(2), List.of(2, 3));
          final List<Integer> expected = (include == IncludeSelf.YES
              ? inclusive
              : exclusive).get(ceiling);
          assertEquals(expected, revisions);
          assertEquals(expected.isEmpty()
              ? 0
              : ceiling, highestOpened.get());
          assertEquals(baseline + 1, session.activeTrxCount());
        }
      }
    }
    assertEquals(baseline, session.activeTrxCount());
  }

  @Test
  public void negativeCeilingIsRefused() {
    final XmlResourceSession session = holder.getResourceSession();
    final XmlNodeReadOnlyTrx pivot = holder.getXmlNodeReadTrx();
    assertThrows(IllegalArgumentException.class, () -> new PrefetchedFutureAxis<>(session, pivot, IncludeSelf.NO, -1));
  }
}
