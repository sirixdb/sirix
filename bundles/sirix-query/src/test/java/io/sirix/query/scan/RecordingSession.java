package io.sirix.query.scan;

import io.sirix.access.trx.page.AbstractForwardingStorageEngineReader;
import io.sirix.access.trx.page.NodeStorageEngineReader;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.cache.IndexLogKey;
import io.sirix.index.IndexType;
import io.sirix.page.RegionsOnlyPage;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import org.jspecify.annotations.Nullable;

/**
 * A resource session whose readers note what a scan asks of them: the pages it reads as records, as
 * columns and as fragments, and the pages it wants prefetched. For scans of one thread.
 */
final class RecordingSession {

  /** One column read: the page, the columns left compressed until needed, and what came back. */
  record ColumnRead(long page, int deferred, @Nullable RegionsOnlyPage columns) {
  }

  final List<Long> recordReads = new ArrayList<>();
  final List<ColumnRead> columnReads = new ArrayList<>();
  final List<List<RegionsOnlyPage>> fragmentReads = new ArrayList<>();
  final List<Long> prefetched = new ArrayList<>();
  final JsonResourceSession session;

  private final int prefetchBatch;
  private Runnable beforeColumnRead = () -> {
  };

  /**
   * @param prefetchBatch pages the storage takes per prefetch, {@code 0} for storage that takes none
   */
  RecordingSession(final JsonResourceSession delegate, final int prefetchBatch) {
    this.prefetchBatch = prefetchBatch;
    session = proxy(JsonResourceSession.class, delegate, (method, result) -> result instanceof JsonNodeReadOnlyTrx rtx
        ? recording(rtx)
        : result);
  }

  void beforeColumnRead(final Runnable action) {
    beforeColumnRead = action;
  }

  private JsonNodeReadOnlyTrx recording(final JsonNodeReadOnlyTrx rtx) {
    final StorageEngineReader reader = new RecordingReader(rtx.getStorageEngineReader());
    return proxy(JsonNodeReadOnlyTrx.class, rtx, (method, result) -> method.getName().equals("getStorageEngineReader")
        ? reader
        : result);
  }

  private interface ResultMapping {
    @Nullable
    Object map(Method method, @Nullable Object result);
  }

  private static <T> T proxy(final Class<T> type, final T delegate, final ResultMapping mapping) {
    final InvocationHandler handler = (_, method, arguments) -> {
      try {
        return mapping.map(method, method.invoke(delegate, arguments));
      } catch (final InvocationTargetException e) {
        throw e.getCause();
      }
    };
    return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type}, handler));
  }

  private final class RecordingReader extends AbstractForwardingStorageEngineReader {
    private final StorageEngineReader delegate;

    private RecordingReader(final StorageEngineReader delegate) {
      this.delegate = delegate;
    }

    @Override
    protected StorageEngineReader delegate() {
      return delegate;
    }

    @Override
    public NodeStorageEngineReader.PageReferenceToPage getRecordPage(final IndexLogKey key) {
      recordReads.add(key.getRecordPageKey());
      return delegate.getRecordPage(key);
    }

    @Override
    public RegionsOnlyPage getRecordPageRegionsOnly(final IndexLogKey key, final int kinds, final int deferred) {
      beforeColumnRead.run();
      final RegionsOnlyPage columns = delegate.getRecordPageRegionsOnly(key, kinds, deferred);
      if (columns != null) {
        requireFieldNames(columns);
      }
      columnReads.add(new ColumnRead(key.getRecordPageKey(), deferred, columns));
      return columns;
    }

    @Override
    public RegionsOnlyPage[] getRecordPageFragmentRegions(final IndexLogKey key, final int kinds) {
      final RegionsOnlyPage[] fragments = delegate.getRecordPageFragmentRegions(key, kinds);
      if (fragments != null) {
        for (final RegionsOnlyPage fragment : fragments) {
          requireFieldNames(fragment);
        }
        fragmentReads.add(List.of(fragments));
      }
      return fragments;
    }

    /** A released page has no field names any more, so one without them would look released. */
    private static void requireFieldNames(final RegionsOnlyPage page) {
      Objects.requireNonNull(page.nameKeyPayload(), "fixture: a page that lists its field names");
    }

    @Override
    public int recordPagePrefetchBatch() {
      return prefetchBatch;
    }

    @Override
    public void prefetchRecordPages(final long[] pages, final int count, final IndexType indexType) {
      for (int i = 0; i < count; i++) {
        prefetched.add(pages[i]);
      }
    }
  }
}
