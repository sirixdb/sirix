/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.io.fault;

import io.sirix.access.ResourceConfiguration;
import io.sirix.exception.SirixIOException;
import io.sirix.io.IOStorage;
import io.sirix.io.Reader;
import io.sirix.io.StorageProvider;
import io.sirix.io.StorageProviders;
import io.sirix.io.StorageType;
import io.sirix.io.Writer;
import io.sirix.page.interfaces.Page;
import org.jspecify.annotations.Nullable;

import java.lang.reflect.Field;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

/**
 * Counts the pages that the engine reads from the storage, by the class of the page. It stands
 * between the engine and the file channel storage of every resource that is opened while it is
 * installed, so a page out of a cache is not counted and a page of a batch is.
 */
public final class PageReadCounts implements AutoCloseable {

  private static final String PROVIDER = "FILE_CHANNEL";

  private final Map<String, Integer> pages = new TreeMap<>();
  private final Deque<Consumer<Page[]>> batches = new ArrayDeque<>();
  private @Nullable String refused;
  private int readers;
  private int open;
  private final StorageProvider provider = new StorageProvider() {
    @Override
    public String getName() {
      return PROVIDER;
    }

    @Override
    public boolean isAvailable() {
      return true;
    }

    @Override
    public IOStorage createStorage(final ResourceConfiguration configuration) {
      final IOStorage storage = StorageType.FILE_CHANNEL.getInstance(configuration);
      return proxy(IOStorage.class, storage, (method, result) -> switch (result) {
        case final Writer writer -> proxy(Writer.class, writer, PageReadCounts.this::count);
        case final Reader reader -> {
          addReader();
          final AtomicBoolean closed = new AtomicBoolean();
          yield proxy(Reader.class, reader, (call, read) -> {
            if (call.equals("close") && closed.compareAndSet(false, true)) {
              closeReader();
            }
            return count(call, read);
          });
        }
        case null, default -> result;
      });
    }
  };

  private PageReadCounts() {}

  /** Counts from now on, for resources that are opened from now on. */
  public static PageReadCounts install() {
    final PageReadCounts counts = new PageReadCounts();
    if (providers().putIfAbsent(PROVIDER, counts.provider) != null) {
      throw new IllegalStateException("Another test has replaced the file channel storage");
    }
    return counts;
  }

  /**
   * Hands the pages of the next read of several pages to {@code between} before the engine gets them, for
   * what another thread does in between or for a page that is not the right one. A second call stands for
   * the read after that one.
   */
  public synchronized void interceptNextBatch(final Consumer<Page[]> between) {
    batches.add(between);
  }

  private synchronized @Nullable Consumer<Page[]> nextInterceptor() {
    return batches.poll();
  }

  /** Lets every read that brings a page of this class fail from now on. */
  public synchronized void refuse(final String simpleName) {
    refused = simpleName;
  }

  /** How many readers of the storage are open now, of those that were opened since this was installed. */
  public synchronized int openReaders() {
    return open;
  }

  /** How many readers of the storage were opened since the last call. */
  public synchronized int takeReaders() {
    final int opened = readers;
    readers = 0;
    return opened;
  }

  private synchronized void closeReader() {
    open--;
  }

  private synchronized void addReader() {
    readers++;
    open++;
  }

  /** The pages read since the last call, by the simple name of their class. */
  public synchronized Map<String, Integer> take() {
    final Map<String, Integer> read = new TreeMap<>(pages);
    pages.clear();
    return read;
  }

  @Override
  public void close() {
    providers().remove(PROVIDER, provider);
  }

  private @Nullable Object count(final String method, final @Nullable Object result) {
    switch (result) {
      case final Page page -> add(page);
      case final Page[] batch -> {
        for (final Page page : batch) {
          if (page != null) {
            add(page);
          }
        }
        final Consumer<Page[]> between = nextInterceptor();
        if (between != null) {
          between.accept(batch);
        }
      }
      case final CompletableFuture<?> future -> {
        return future.thenApply(page -> count(method, page));
      }
      case null, default -> {
        // No page was read.
      }
    }
    return result;
  }

  private synchronized void add(final Page page) {
    final String name = page.getClass().getSimpleName();
    if (name.equals(refused)) {
      throw new SirixIOException("refused: " + name);
    }
    pages.merge(name, 1, Integer::sum);
  }

  /** What becomes of the result of a call. */
  @FunctionalInterface
  private interface Results {
    @Nullable
    Object of(String method, @Nullable Object result);
  }

  private static <T> T proxy(final Class<T> type, final T target, final Results results) {
    final InvocationHandler handler = (self, method, arguments) -> {
      try {
        return results.of(method.getName(), method.invoke(target, arguments));
      } catch (final InvocationTargetException e) {
        throw e.getCause();
      }
    };
    return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type}, handler));
  }

  @SuppressWarnings("unchecked")
  private static Map<String, StorageProvider> providers() {
    try {
      final Field field = StorageProviders.class.getDeclaredField("PROVIDERS");
      field.setAccessible(true);
      return (Map<String, StorageProvider>) field.get(null);
    } catch (final ReflectiveOperationException e) {
      throw new IllegalStateException("Cannot reach the storage providers", e);
    }
  }
}
