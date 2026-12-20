package io.sirix.page.pax;

import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.JsonResourceSessionImpl;
import io.sirix.api.StorageEngineReader;
import io.sirix.index.IndexType;
import io.sirix.io.IOStorage;
import io.sirix.io.Reader;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.PageFragmentKeyImpl;
import io.sirix.page.PageReference;
import io.sirix.page.RevisionRootPage;
import io.sirix.settings.VersioningType;
import java.util.List;
import org.junit.jupiter.api.Test;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** IH-7. Exercise the I/O boundary with addresses that cannot be created by a normal commit. */
final class IntegerHistoryAddressTest {
  private static final long FIRST = IOStorage.DATA_REGION_START;
  private static final IndexType HISTORY = IndexType.RECORD_TO_REVISIONS;
  private final StorageEngineReader pin = mock(StorageEngineReader.class);
  private final Reader io = mock(Reader.class);
  private final ResourceConfiguration config = ResourceConfiguration.newBuilder("prices")
                                                                    .versioningApproach(VersioningType.SLIDING_SNAPSHOT)
                                                                    .storeIntegerHistory(true)
                                                                    .build();

  private void prepare(long address, int revision, long predecessor, int previousRevision) {
    final var session = mock(JsonResourceSessionImpl.class);
    final var root = mock(RevisionRootPage.class);
    doReturn(session).when(pin).getResourceSession();
    when(session.getResourceConfig()).thenReturn(config);
    when(pin.getRevisionNumber()).thenReturn(3);
    when(pin.getReader()).thenReturn(io);
    when(pin.getActualRevisionRootPage()).thenReturn(root);
    when(root.getMaxNodeKeyInDocumentIndex()).thenReturn(7L);
    final var head = new PageReference();
    head.setKey(address);
    head.setHash(984L);
    head.setPageFragments(List.of(new PageFragmentKeyImpl(previousRevision, predecessor, 0, 0)));
    when(pin.getLeafPageReference(0, 0, HISTORY)).thenReturn(head);
    final var page = mock(KeyValueLeafPage.class);
    when(page.getIndexType()).thenReturn(HISTORY);
    when(page.getRevision()).thenReturn(revision);
    when(io.readRecordPageLazily(head, config)).thenReturn(page);
    final var priorRoot = mock(RevisionRootPage.class);
    when(pin.loadRevRoot(previousRevision)).thenReturn(priorRoot);
    final var prior = new PageReference();
    prior.setKey(predecessor);
    prior.setHash(735L);
    when(pin.getReferenceToLeafOfSubtree(null, 0, 0, HISTORY, priorRoot)).thenReturn(prior);
    new CoveringLongHistory(pin, 0).prepare(7);
    if (revision == 0)
      verify(page, never()).hasSlot(anyInt());
  }

  @Test
  void firstDataOffsetAndFirstCommitAreUsable() {
    prepare(FIRST + 1024, 2, FIRST, 1);
    verify(io, times(2)).readRecordPageLazily(any(), any());
  }

  @Test
  void firstFrameIsReadableButItsBootstrapPredecessorIsNot() {
    prepare(FIRST, 1, 0, 0);
    verify(io).readRecordPageLazily(any(), any());
    verify(pin, never()).loadRevRoot(anyInt());
  }

  @Test
  void aReservedOrSpillAddressMustNotIssueAnyRead() {
    prepare(FIRST - 1, 2, FIRST, 1);
    prepare(IOStorage.spillKey(1, 128), 2, FIRST, 1);
    verify(io, never()).readRecordPageLazily(any(), any());
  }

  @Test
  void impossibleLinksStopBeforeReadingAnotherRoot() {
    prepare(FIRST + 1024, 2, FIRST - 1, 1);
    prepare(FIRST + 1024, 2, FIRST, 2);
    prepare(FIRST + 1024, 2, FIRST + 1024, 1);
    prepare(FIRST + 1024, 0, FIRST, 1);
    verify(pin, never()).loadRevRoot(anyInt());
  }
}
