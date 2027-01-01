/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot;

import io.sirix.access.Databases;
import io.sirix.index.IndexType;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import net.jqwik.api.lifecycle.AddLifecycleHook;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.URISyntaxException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The checks of an insert judge what the insert made and that it kept the rest. The exhaustive
 * form, which reads every child of every node on the way, is behind a switch; the property, stress
 * and power-loss tests of the HOT index run with it, and this class proves that they do.
 */
@Verifies("FMT-311")
@ExtendWith(ExhaustiveStructuralChecks.class)
final class HOTExhaustiveStructuralChecksTest {
  @TempDir
  private Path directory;

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  /**
   * What a class carries, it gets: here the switch is on, and an insert which makes a node walks its
   * route in full.
   */
  @Test
  void theSwitchIsOnInAClassWhichCarriesIt() {
    assertTrue(AbstractHOTIndexWriter.exhaustiveStructuralChecks());
    try (HOTRawTrie trie = new HOTRawTrie(directory.resolve("database"), IndexType.PROJECTION, VersioningType.FULL)) {
      final long walks = AbstractHOTIndexWriter.EXHAUSTIVE_STRUCTURAL_WALKS.get();
      // Three values fit a leaf page; the fourth splits it and makes the first node.
      for (int key = 1; key <= 4; key++) {
        trie.put(new byte[] {(byte) (key << 4)}, HOTRawTrie.value(20_000, key));
      }
      trie.check();
      assertTrue(AbstractHOTIndexWriter.EXHAUSTIVE_STRUCTURAL_WALKS.get() > walks,
          "the split of the leaf has to be judged exhaustively");
    }
  }

  /** Every property and stress test of the HOT index and every power-loss test carries the switch. */
  @Test
  void thePropertyStressAndPowerLossTestsCarryTheSwitch() throws IOException, URISyntaxException {
    final Path classes =
        Path.of(HOTExhaustiveStructuralChecksTest.class.getProtectionDomain().getCodeSource().getLocation().toURI());
    final List<String> without = new ArrayList<>();
    int judged = 0;
    for (final String name : testClasses(classes)) {
      final Class<?> test;
      try {
        test = Class.forName(name, false, HOTExhaustiveStructuralChecksTest.class.getClassLoader());
      } catch (final ClassNotFoundException missing) {
        throw new AssertionError(missing);
      }
      judged++;
      if (!carriesTheSwitch(test)) {
        without.add(name);
      }
    }
    assertTrue(judged >= 14, "property, stress and power-loss tests were found: " + judged);
    assertEquals(List.of(), without, "these run without the exhaustive structural checks");
  }

  private static List<String> testClasses(final Path classes) throws IOException {
    final List<String> names = new ArrayList<>();
    for (final String directory : new String[] {"io/sirix/index/hot", "io/sirix/crash"}) {
      final boolean hot = directory.endsWith("hot");
      final Path packageDirectory = classes.resolve(directory);
      if (!Files.isDirectory(packageDirectory)) {
        continue; // a run over another output directory which holds one of the two packages only
      }
      try (Stream<Path> files = Files.list(packageDirectory)) {
        files.map(file -> file.getFileName().toString())
             .filter(file -> file.endsWith(".class") && file.indexOf('$') < 0)
             .map(file -> file.substring(0, file.length() - ".class".length()))
             .filter(file -> hot
                 ? file.endsWith("PropertyTest") || file.endsWith("StressTest")
                 : file.contains("PowerLoss") && file.endsWith("Test"))
             .sorted()
             .forEach(file -> names.add(directory.replace('/', '.') + '.' + file));
      }
    }
    return names;
  }

  private static boolean carriesTheSwitch(final Class<?> test) {
    for (final ExtendWith extension : test.getAnnotationsByType(ExtendWith.class)) {
      for (final Class<?> carried : extension.value()) {
        if (carried == ExhaustiveStructuralChecks.class) {
          return true;
        }
      }
    }
    for (final AddLifecycleHook hook : test.getAnnotationsByType(AddLifecycleHook.class)) {
      if (hook.value() == ExhaustiveStructuralChecks.class) {
        return true;
      }
    }
    return false;
  }
}
