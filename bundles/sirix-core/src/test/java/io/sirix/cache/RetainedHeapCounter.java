/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.cache;

import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.PageReference;
import io.sirix.page.interfaces.Page;
import net.bytebuddy.agent.ByteBuddyAgent;

import java.lang.instrument.Instrumentation;
import java.lang.reflect.Array;
import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;
import java.util.function.ToLongFunction;

/**
 * Counts the Java heap an object graph occupies: every object once, at the size the running JVM
 * gives it ({@link Instrumentation#getObjectSize}). Nothing is estimated.
 *
 * <p>
 * Frame-holding leaf pages are outside MEM-303 and are not entered; neither are objects the whole
 * process shares (classes, enum constants).
 * </p>
 */
final class RetainedHeapCounter {

  private static final Instrumentation INSTRUMENTATION = ByteBuddyAgent.install();

  private static final Map<Class<?>, Field[]> FIELDS = new HashMap<>();

  private RetainedHeapCounter() {
    throw new AssertionError("no instances");
  }

  /** What the parent pages of {@code cache} keep alive: the keys, the pages and all they reach. */
  static long retainedByParentPages(final PageCache cache) {
    final List<Object> roots = new ArrayList<>();
    for (final Map.Entry<PageReference, Page> entry : cache.asMap().entrySet()) {
      roots.add(entry.getKey());
      roots.add(entry.getValue());
    }
    return bytes(roots, RetainedHeapCounter::isParentPageHeap, INSTRUMENTATION::getObjectSize);
  }

  /** What {@code page} keeps alive by itself, other pages not entered. */
  static long retainedByPage(final Page page) {
    return bytes(List.of(page), object -> isParentPageHeap(object) && !isOtherPage(object),
        INSTRUMENTATION::getObjectSize);
  }

  /** The same for a JVM without compressed references, where every object is largest. */
  static long retainedByPageUncompressed(final Page page) {
    return bytes(List.of(page), object -> isParentPageHeap(object) && !isOtherPage(object),
        RetainedHeapCounter::uncompressedSize);
  }

  /**
   * The object's header and its fields or elements with references of eight bytes, aligned to eight.
   */
  private static long uncompressedSize(final Object object) {
    final Class<?> type = object.getClass();
    long bytes = 0;
    if (type.isArray()) {
      bytes = 16 + (long) Array.getLength(object) * sizeOf(type.getComponentType());
    } else {
      for (Class<?> owner = type; owner != null; owner = owner.getSuperclass()) {
        for (final Field field : owner.getDeclaredFields()) {
          if (!Modifier.isStatic(field.getModifiers())) {
            bytes += sizeOf(field.getType());
          }
        }
      }
      bytes += 12;
    }
    return Math.max(bytes + 7 & ~7L, INSTRUMENTATION.getObjectSize(object));
  }

  private static int sizeOf(final Class<?> type) {
    if (type == boolean.class || type == byte.class) {
      return 1;
    }
    if (type == short.class || type == char.class) {
      return 2;
    }
    return type == int.class || type == float.class
        ? 4
        : 8;
  }

  private static boolean isOtherPage(final Object object) {
    return object instanceof Page && !object.getClass().getPackageName().equals("io.sirix.page.delegates");
  }

  private static boolean isParentPageHeap(final Object object) {
    return !(object instanceof KeyValueLeafPage || object instanceof HOTLeafPage || object instanceof Class<?>
        || object instanceof Enum<?>);
  }

  private static synchronized long bytes(final Collection<?> roots, final Predicate<Object> enter,
      final ToLongFunction<Object> size) {
    final Set<Object> seen = Collections.newSetFromMap(new IdentityHashMap<>());
    final ArrayDeque<Object> pending = new ArrayDeque<>();
    for (final Object root : roots) {
      if (seen.add(root)) {
        pending.add(root);
      }
    }
    long sum = 0;
    while (!pending.isEmpty()) {
      final Object object = pending.poll();
      sum += size.applyAsLong(object);
      if (object instanceof Object[] elements) {
        for (final Object element : elements) {
          visit(element, enter, seen, pending);
        }
      } else if (!object.getClass().isArray()) {
        for (final Field field : referenceFields(object.getClass())) {
          visit(read(field, object), enter, seen, pending);
        }
      }
    }
    return sum;
  }

  private static void visit(final Object object, final Predicate<Object> enter, final Set<Object> seen,
      final ArrayDeque<Object> pending) {
    if (object != null && enter.test(object) && seen.add(object)) {
      pending.add(object);
    }
  }

  private static Object read(final Field field, final Object object) {
    try {
      return field.get(object);
    } catch (final IllegalAccessException inaccessible) {
      throw new AssertionError(inaccessible);
    }
  }

  private static Field[] referenceFields(final Class<?> type) {
    return FIELDS.computeIfAbsent(type, key -> {
      final List<Field> fields = new ArrayList<>();
      for (Class<?> owner = key; owner != null; owner = owner.getSuperclass()) {
        for (final Field field : owner.getDeclaredFields()) {
          if (!Modifier.isStatic(field.getModifiers()) && !field.getType().isPrimitive()) {
            openForTest(owner);
            field.setAccessible(true);
            fields.add(field);
          }
        }
      }
      return fields.toArray(new Field[0]);
    });
  }

  private static void openForTest(final Class<?> owner) {
    INSTRUMENTATION.redefineModule(owner.getModule(), Set.of(), Map.of(),
        Map.of(owner.getPackageName(), Set.of(RetainedHeapCounter.class.getModule())), Set.of(), Map.of());
  }
}
