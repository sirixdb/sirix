/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.node;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.InputStream;
import java.lang.classfile.ClassFile;
import java.lang.classfile.ClassModel;
import java.lang.classfile.instruction.InvokeInstruction;
import java.lang.foreign.ValueLayout;
import java.lang.reflect.AccessFlag;
import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.net.URISyntaxException;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Enumeration;
import java.util.HashSet;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A memory layout is a constant of the native image, or every access through it is interpreted.
 *
 * <p>
 * The image builder compiles {@code segment.get(layout, offset)} to a plain load only when the
 * layout is a constant while it parses the method. The layouts of the JDK are, and so are the
 * static finals of a class initialized at build time. A layout that a class derives for itself, and
 * a copy of a constant layout in a class that is initialized at run time, are not: each access then
 * goes through the generic method-handle path, at about 800 instructions instead of two. HotSpot
 * compiles every form to the same code, so no JVM test notices.
 */
final class SegmentLayoutHoldersTest {

  private static final String CONFIGURATION = "META-INF/native-image/io.sirix/sirix-core/native-image.properties";

  private static final String BUILD_TIME_FLAG = "--initialize-at-build-time=";

  private static final String FOREIGN = "java/lang/foreign/";

  @Test
  void theSharedLayoutsAreInitializedAtBuildTimeAndHoldNothingElse() throws IOException {
    final Set<String> configured = classesInitializedAtBuildTime();
    assertTrue(configured.contains(LE.class.getName()), LE.class.getName() + " is not listed: " + configured);

    // Build-time initialization fixes the static state in the image, so only immutable values belong
    // there.
    int layouts = 0;
    for (final Field field : LE.class.getDeclaredFields()) {
      if (field.isSynthetic()) {
        continue;
      }
      assertTrue(
          Modifier.isStatic(field.getModifiers()) && Modifier.isFinal(field.getModifiers())
              && ValueLayout.class.isAssignableFrom(field.getType()),
          "LE." + field.getName() + " is not a constant layout");
      layouts++;
    }
    assertTrue(layouts >= 10, "the field walk saw " + layouts + " layouts; the holder was not read");
  }

  /**
   * No access of a native image on a supported platform goes through the layouts of these classes.
   */
  private static final Set<String> NOT_IN_AN_IMAGE = Set.of("io/sirix/node/NodeLayout", // used by nothing
      "io/sirix/io/Kernel32Calls$Native"); // Windows only; the layout of the error state belongs to the linker

  @Test
  void onlyClassesInitializedAtBuildTimeDeriveOrKeepALayout() throws IOException, URISyntaxException {
    final Set<String> permitted = new HashSet<>(NOT_IN_AN_IMAGE);
    for (final String name : classesInitializedAtBuildTime()) {
      permitted.add(name.replace('.', '/'));
    }
    final Path classes = Path.of(LE.class.getProtectionDomain().getCodeSource().getLocation().toURI());
    final List<Path> files;
    try (Stream<Path> walk = Files.walk(classes)) {
      files = walk.filter(file -> file.toString().endsWith(".class")).toList();
    }
    assertTrue(files.size() > 1_000, "the scan reached " + files.size() + " classes below " + classes);

    final List<String> findings = new ArrayList<>();
    for (final Path file : files) {
      final ClassModel type = ClassFile.of().parse(file);
      if (!permitted.contains(type.thisClass().asInternalName())) {
        findings.addAll(ownLayouts(type));
      }
    }
    assertEquals(List.of(), findings, "name the constants of LE at the access; for big-endian bytes reverse them");
  }

  @Test
  void aKeptAndADerivedLayoutAreFound() throws IOException {
    // The two classes that own their layouts show that the scan sees both forms.
    assertTrue(ownLayouts(LE.class).stream().anyMatch(finding -> finding.contains("keeps the layout LONG")));
    assertTrue(ownLayouts(LE.class).stream().anyMatch(finding -> finding.contains("calls withOrder")));
    assertTrue(ownLayouts(SegmentAccess.class).stream().anyMatch(finding -> finding.contains("calls varHandle")));
  }

  private static List<String> ownLayouts(final Class<?> type) throws IOException {
    final String resource = "/" + type.getName().replace('.', '/') + ".class";
    try (InputStream in = type.getResourceAsStream(resource)) {
      return ownLayouts(ClassFile.of().parse(in.readAllBytes()));
    }
  }

  /**
   * The layouts a class keeps in a static field, and its calls that derive a layout or its handle.
   */
  private static List<String> ownLayouts(final ClassModel type) {
    final String name = type.thisClass().asInternalName();
    final List<String> findings = new ArrayList<>();
    for (final var field : type.fields()) {
      final String descriptor = field.fieldType().stringValue();
      if (field.flags().has(AccessFlag.STATIC) && descriptor.startsWith("L" + FOREIGN)
          && descriptor.contains("Layout")) {
        findings.add(name + " keeps the layout " + field.fieldName().stringValue());
      }
    }
    for (final var method : type.methods()) {
      method.code().ifPresent(code -> code.forEach(element -> {
        if (element instanceof InvokeInstruction call && derivesLayout(call)) {
          findings.add(name + "." + method.methodName().stringValue() + " calls " + call.name().stringValue());
        }
      }));
    }
    return findings;
  }

  private static boolean derivesLayout(final InvokeInstruction call) {
    final String owner = call.owner().asInternalName();
    final String name = call.name().stringValue();
    return owner.startsWith(FOREIGN) && owner.contains("Layout")
        && (name.startsWith("with") || name.endsWith("arHandle"));
  }

  // String splitting follows the native-image property's whitespace and comma delimiters
  @SuppressWarnings("StringSplitter")
  private static Set<String> classesInitializedAtBuildTime() throws IOException {
    final Set<String> configured = new HashSet<>();
    final Enumeration<URL> resources = SegmentLayoutHoldersTest.class.getClassLoader().getResources(CONFIGURATION);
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
    return configured;
  }
}
