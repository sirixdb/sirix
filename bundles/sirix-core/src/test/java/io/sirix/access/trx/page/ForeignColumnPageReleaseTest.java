/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.page;

import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.RevisionEpochTracker;
import io.sirix.access.trx.RevisionEpochTracker.Ticket;
import io.sirix.access.trx.node.InternalResourceSession;
import io.sirix.cache.BufferManager;
import io.sirix.cache.EmptyCache;
import io.sirix.cache.IndexLogKey;
import io.sirix.exception.SirixIOException;
import io.sirix.index.IndexType;
import io.sirix.io.Reader;
import io.sirix.page.PageReference;
import io.sirix.page.RegionsOnlyPage;
import io.sirix.page.UberPage;
import io.sirix.page.pax.RegionTable;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** The columns of a page lie in native memory, so a page that is refused gives them back. */
@Verifies("FMT-245")
final class ForeignColumnPageReleaseTest {

  @Test
  @DisplayName("the columns of a page of another place are released before the page is refused")
  void aRefusedPageReleasesItsColumns() {
    final InternalResourceSession<?, ?> session = mock(InternalResourceSession.class);
    final RevisionEpochTracker tracker = mock(RevisionEpochTracker.class);
    when(tracker.register(anyInt())).thenReturn(mock(Ticket.class));
    when(session.getRevisionEpochTracker()).thenReturn(tracker);
    when(session.getResourceConfig()).thenReturn(
        ResourceConfiguration.newBuilder("r").versioningApproach(VersioningType.FULL).build());
    final BufferManager buffers = mock(BufferManager.class);
    when(buffers.getRecordPageCache()).thenReturn(new EmptyCache<>());
    final RegionTable columns = mock(RegionTable.class);
    final Reader disk = mock(Reader.class);
    when(disk.readRegionsOnly(any(PageReference.class), any(ResourceConfiguration.class), anyInt(),
        anyInt())).thenReturn(new RegionsOnlyPage(1, 1, 0, 0L, columns));
    when(disk.readRegionsOnly(any(PageReference.class), any(ResourceConfiguration.class), anyInt(), anyInt(),
        any())).thenCallRealMethod(); // which asks for the columns alone
    final NodeStorageEngineReader reader = spy(new NodeStorageEngineReader(1, session, new UberPage(), 1, disk, buffers,
        mock(RevisionRootPageReader.class), null));
    doReturn(new PageReference().setKey(4_096)).when(reader).getLeafPageReference(2, -1, IndexType.DOCUMENT);

    final var indexLogKey = new IndexLogKey(IndexType.DOCUMENT, 2, -1, 1);
    assertThrows(SirixIOException.class, () -> reader.getRecordPageRegionsOnly(indexLogKey, RegionTable.ALL_KINDS, 0));

    verify(columns).close();
  }
}
