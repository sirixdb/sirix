/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.io;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.InputStream;
import java.lang.foreign.ValueLayout;
import java.lang.invoke.VarHandle;
import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.net.URL;
import java.util.Enumeration;
import java.util.HashSet;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * The loop of the page checksum over a segment reads its words through a constant of a native
 * image.
 *
 * <p>
 * A native image folds a {@code VarHandle} only when it is a static final of a class that the image
 * initializes while it is built. A read through any other handle goes through the general path of
 * method handles: measured with GraalVM 25.0.3 on this loop, 18 microseconds for a page of 1,000
 * bytes instead of 1. A layout of the class's own, handed to {@code MemorySegment.get}, is such a
 * read, because the handle is fetched from the layout when the read runs. So the class holds the
 * handle itself, is listed for initialization at build time, and holds nothing that a running
 * process changes. The first two are checked against the configuration that the image build reads.
 */
final class SegmentXxh3ConstantsTest {

  private static final String CONFIGURATION = "META-INF/native-image/io.sirix/sirix-core/native-image.properties";

  private static final String BUILD_TIME_FLAG = "--initialize-at-build-time=";

  @Test
  @DisplayName("the class is initialized when an image is built")
  // The property is split at white space and commas, as the image builder splits it.
  @SuppressWarnings("StringSplitter")
  void theClassIsInitializedAtBuildTime() throws IOException {
    final Set<String> configured = new HashSet<>();
    final Enumeration<URL> resources = SegmentXxh3ConstantsTest.class.getClassLoader().getResources(CONFIGURATION);
    assertTrue(resources.hasMoreElements(), CONFIGURATION + " is not on the test class path");
    while (resources.hasMoreElements()) {
      final Properties properties = new Properties();
      try (InputStream in = resources.nextElement().openStream()) {
        properties.load(in);
      }
      for (final String argument : properties.getProperty("Args", "").split("\\s+")) {
        if (argument.startsWith(BUILD_TIME_FLAG)) {
          configured.addAll(List.of(argument.substring(BUILD_TIME_FLAG.length()).split(",")));
        }
      }
    }
    assertTrue(configured.contains(SegmentXxh3.class.getName()),
        SegmentXxh3.class.getName() + " is not initialized at build time: " + configured);
  }

  @Test
  @DisplayName("its state is one handle and constants, and no layout of its own")
  void theClassHoldsOneHandleAndConstants() {
    int handles = 0;
    for (final Field field : SegmentXxh3.class.getDeclaredFields()) {
      if (field.isSynthetic()) {
        continue;
      }
      final Class<?> type = field.getType();
      final String name = field.getName();
      assertTrue(Modifier.isStatic(field.getModifiers()) && Modifier.isFinal(field.getModifiers()),
          name + " is not a constant; the image would keep the value it had when the image was built");
      assertTrue(!ValueLayout.class.isAssignableFrom(type),
          name + " is a layout: a read through a layout fetches its handle when it runs, which no image folds");
      assertTrue(type.isPrimitive() || type == long[].class || type == VarHandle.class,
          name + " is neither a number, the words of a secret nor the handle");
      if (type == VarHandle.class) {
        handles++;
      }
    }
    assertEquals(1, handles, "the handle of the words of a segment");
  }
}
