/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.io.fault;

import io.sirix.access.ResourceConfiguration;
import io.sirix.io.IOStorage;
import io.sirix.io.Reader;
import io.sirix.io.RevisionIndexHolder;
import io.sirix.io.StorageProvider;
import io.sirix.io.StorageProviders;
import io.sirix.io.StorageType;
import io.sirix.io.Writer;
import io.sirix.io.bytepipe.ByteHandler;

import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.Map;

/** Shows each call of the readers and writers of one storage type to a test after it returned. */
public final class InterceptingProvider implements StorageProvider {

  /** What a test does with a call. */
  @FunctionalInterface
  public interface AfterCall {

    /**
     * Runs on the thread of the call.
     *
     * @param method the method that returned
     * @param arguments its arguments, {@code null} if it has none
     * @param result what it returned
     * @return what the caller gets
     * @throws Throwable what the caller gets instead
     */
    Object apply(Method method, Object[] arguments, Object result) throws Throwable;
  }

  private final StorageType type;

  private final AfterCall reader;

  private final AfterCall writer;

  private InterceptingProvider(final StorageType type, final AfterCall reader, final AfterCall writer) {
    this.type = type;
    this.reader = reader;
    this.writer = writer;
  }

  /**
   * Installs the provider for every storage that is created from now on.
   *
   * @param type the storage type
   * @param reader sees the calls of readers
   * @param writer sees the calls of writers
   * @throws ReflectiveOperationException if the registry is not where it is expected
   */
  public static void install(final StorageType type, final AfterCall reader, final AfterCall writer)
      throws ReflectiveOperationException {
    providers().put(type.name(), new InterceptingProvider(type, reader, writer));
  }

  /**
   * Removes the provider again.
   *
   * @param type the storage type
   * @throws ReflectiveOperationException if the registry is not where it is expected
   */
  public static void uninstall(final StorageType type) throws ReflectiveOperationException {
    providers().remove(type.name());
  }

  @SuppressWarnings("unchecked")
  private static Map<String, StorageProvider> providers() throws ReflectiveOperationException {
    final Field field = StorageProviders.class.getDeclaredField("PROVIDERS");
    field.setAccessible(true);
    return (Map<String, StorageProvider>) field.get(null);
  }

  @Override
  public String getName() {
    return type.name();
  }

  @Override
  public boolean isAvailable() {
    return true;
  }

  @Override
  public IOStorage createStorage(final ResourceConfiguration configuration) {
    final IOStorage storage = type.getInstance(configuration);
    return new IOStorage() {
      @Override
      public Reader createReader() {
        return intercepted(Reader.class, storage.createReader(), reader);
      }

      @Override
      public Writer createWriter() {
        return intercepted(Writer.class, storage.createWriter(), writer);
      }

      @Override
      public void close() {
        storage.close();
      }

      @Override
      public boolean exists() {
        return storage.exists();
      }

      @Override
      public ByteHandler getByteHandler() {
        return storage.getByteHandler();
      }

      @Override
      public RevisionIndexHolder getRevisionIndexHolder() {
        return storage.getRevisionIndexHolder();
      }
    };
  }

  private static <T> T intercepted(final Class<T> type, final T target, final AfterCall after) {
    return type.cast(
        Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type}, (proxy, method, arguments) -> {
          final Object result;
          try {
            result = method.invoke(target, arguments);
          } catch (final InvocationTargetException failure) {
            throw failure.getCause();
          }
          // A fluent call has to stay on the proxy.
          return after.apply(method, arguments, result == target
              ? proxy
              : result);
        }));
  }
}
