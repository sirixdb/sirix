/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access;

import io.sirix.access.InMemoryLifetimeFixture.Model;
import io.sirix.api.Database;
import io.sirix.api.ResourceReplacement;
import io.sirix.api.ResourceSession;
import io.sirix.counts.CountSubprocess;
import io.sirix.exception.CommitOutcomeUnknownException;
import io.sirix.io.DurableFiles;
import io.sirix.io.StorageType;
import io.sirix.io.fault.ForceFaults;
import io.sirix.io.fault.ForceFaults.Loss;
import io.sirix.spec.Verifies;
import io.sirix.utils.SirixFiles;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.io.PrintWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.Timeout.ThreadMode;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.platform.launcher.core.LauncherDiscoveryRequestBuilder;
import org.junit.platform.launcher.core.LauncherFactory;
import org.junit.platform.launcher.listeners.SummaryGeneratingListener;
import org.mockito.MockedStatic;

import static io.sirix.access.InMemoryLifetimeFixture.commitFirstValue;
import static io.sirix.access.InMemoryLifetimeFixture.commitNextValue;
import static io.sirix.access.InMemoryLifetimeFixture.createDatabase;
import static io.sirix.access.InMemoryLifetimeFixture.createResource;
import static io.sirix.access.InMemoryLifetimeFixture.open;
import static io.sirix.access.InMemoryLifetimeFixture.resourceNames;
import static io.sirix.access.InMemoryLifetimeFixture.valueAt;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.platform.engine.discovery.DiscoverySelectors.selectClass;
import static org.junit.platform.engine.discovery.DiscoverySelectors.selectMethod;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mockStatic;

/**
 * TXN-405: replacement must progress with common-pool callers and preserve failure semantics under
 * a clamped allocator. Child JVMs establish pool size before initialization. Ordinary CI runs this
 * suite; it is deliberately not associated with changed-line PIT, which cannot mutate child JVMs.
 */
final class ResourceReplacementForkedJvmTest {
  private static final String TARGET = "orders";

  @TempDir
  Path directory;

  @BeforeEach
  void usePhysicalPaths() throws IOException {
    // The database resolves aliases such as macOS /var -> /private/var before opening channels.
    directory = directory.toRealPath();
  }

  @ParameterizedTest
  @ValueSource(ints = {1, 2})
  void replacementsCompleteWithASmallCommonPool(final int parallelism) throws Exception {
    final Path output = directory.resolve("pool-" + parallelism + ".log");
    final List<String> command =
        new ArrayList<>(List.of(Path.of(System.getProperty("java.home"), "bin", "java").toString(), "-Xmx256m",
            "--enable-preview", "--enable-native-access=ALL-UNNAMED", "--add-modules=jdk.incubator.vector",
            "-Djava.util.concurrent.ForkJoinPool.common.parallelism=" + parallelism, "-Dsirix.allocator.maxSize=64M",
            "-Djava.io.tmpdir=" + directory));
    // Inline boundary mocks in the two existing failure scenarios need the same startup agent.
    ManagementFactory.getRuntimeMXBean()
                     .getInputArguments()
                     .stream()
                     .filter(argument -> argument.startsWith("-javaagent:") && argument.contains("byte-buddy-agent"))
                     .forEach(command::add);
    command.addAll(List.of("-cp", System.getProperty("java.class.path"), Child.class.getName()));
    final Process child = new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(output.toFile()).start();
    try {
      assertTrue(child.waitFor(60, TimeUnit.SECONDS), "replacement child stalled: " + readOutput(output));
      assertEquals(0, child.exitValue(), () -> readOutput(output));
    } finally {
      child.destroyForcibly();
      child.waitFor(10, TimeUnit.SECONDS);
    }
  }

  /**
   * TXN-705 clause 5: a crash at every step from the refused publish of an uncertain staged resource
   * to the end of its cleanup leaves the old resource, read back in a new process. The steps are the
   * refusal, the rename of the staged resource before and after its directory entry is durable, and
   * each deletion below it. {@code KEPT} is a process that dies, {@code LOST} a device that never
   * stored what the failed force should have covered.
   */
  @ParameterizedTest
  @EnumSource(Loss.class)
  @Verifies("TXN-705")
  void aCrashAtAnyStepOfARefusedPublishKeepsTheOldResource(final Loss loss) throws Exception {
    final Path databasePath = Files.createDirectory(directory.resolve("database"));
    final List<Path> crashes = new ArrayList<>();
    createDatabase(Model.JSON, databasePath);
    try (ForceFaults faults = ForceFaults.install(databasePath);
        Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      stage(database, TARGET, "old");
      final ResourceReplacement replacement = database.beginResourceReplacement(TARGET);
      final String staged = replacement.stagedResourceName();
      stage(database, staged, "new");
      try (ResourceSession<?, ?> session = database.beginResourceSession(staged)) {
        faults.arm(1, loss);
        assertThrows(CommitOutcomeUnknownException.class, () -> commitNextValue(session, Model.JSON, 2, "uncertain"));
      }
      try (MockedStatic<DurableFiles> files = mockStatic(DurableFiles.class, CALLS_REAL_METHODS);
          MockedStatic<SirixFiles> removals = mockStatic(SirixFiles.class, CALLS_REAL_METHODS)) {
        files.when(() -> DurableFiles.rename(any(Path.class), any(Path.class))).thenAnswer(rename -> {
          crashes.add(crashImage(databasePath, crashes.size()));
          final Path to = rename.getArgument(1);
          Files.move(rename.getArgument(0), to, StandardCopyOption.ATOMIC_MOVE);
          crashes.add(crashImage(databasePath, crashes.size()));
          DurableFiles.syncDirectory(to.getParent());
          return null;
        });
        removals.when(() -> SirixFiles.recursiveRemove(any(Path.class))).thenAnswer(removal -> {
          final List<Path> entries;
          try (Stream<Path> tree = Files.walk(removal.getArgument(0))) {
            entries = tree.sorted(Comparator.reverseOrder()).toList();
          }
          for (final Path entry : entries) {
            Files.delete(entry);
            crashes.add(crashImage(databasePath, crashes.size()));
          }
          return null;
        });
        assertTrue(assertThrows(CommitOutcomeUnknownException.class, replacement::publish).isRefusal());
        assertTrue(crashes.isEmpty(), "a refused publish renames and removes nothing");
        crashes.add(crashImage(databasePath, crashes.size()));
        replacement.close();
      }
    }
    assertTrue(crashes.size() > 5, "the cleanup renames the staged resource and deletes its files: " + crashes);
    for (final Path crash : crashes) {
      assertSameFiles(targetOf(crashes.getFirst()), targetOf(crash));
    }
    final String[] images = crashes.stream().map(Path::toString).toArray(String[]::new);
    assertEquals(Collections.nCopies(crashes.size(), "[orders] 1 old [orders]"),
        CountSubprocess.run(directory, Reader.class, List.of(), images).lines().toList(),
        "resources, head, content and directories after a crash at each step");
  }

  private static Path targetOf(final Path database) {
    return database.resolve(DatabaseConfiguration.DatabasePaths.DATA.getFile()).resolve(TARGET);
  }

  /** The bytes themselves: no cache of the reading process can hide a change of the old resource. */
  private static void assertSameFiles(final Path expected, final Path actual) throws IOException {
    final List<Path> files = filesBelow(expected);
    assertEquals(files, filesBelow(actual));
    for (final Path file : files) {
      assertEquals(-1, Files.mismatch(expected.resolve(file), actual.resolve(file)),
          () -> "changed: " + actual.resolve(file));
    }
  }

  private static List<Path> filesBelow(final Path root) throws IOException {
    try (Stream<Path> tree = Files.walk(root)) {
      return tree.filter(Files::isRegularFile).map(root::relativize).sorted().toList();
    }
  }

  private Path crashImage(final Path databasePath, final int step) throws IOException {
    final Path image = directory.resolve("crash-" + step);
    // The open database holds this file locked; Windows forbids reading it even for a copy. The image
    // does not need it: opening a database creates its lock file.
    final Path lock = databasePath.resolve(DatabaseConfiguration.DatabasePaths.LOCK.getFile());
    final List<Path> entries;
    try (Stream<Path> tree = Files.walk(databasePath)) {
      entries = tree.filter(entry -> !entry.equals(lock)).toList();
    }
    for (final Path entry : entries) {
      Files.copy(entry, image.resolve(databasePath.relativize(entry).toString()));
    }
    return image;
  }

  /**
   * Opens each database as a new process does and prints its resources, the head and the content of
   * the old one, and the resource directories that are left.
   */
  static final class Reader {
    private Reader() {
      throw new AssertionError("no instances");
    }

    public static void main(final String[] arguments) throws IOException {
      for (final String argument : arguments) {
        final Path path = Path.of(argument);
        final String seen;
        try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, path);
            ResourceSession<?, ?> session = database.beginResourceSession(TARGET)) {
          final int revision = session.getMostRecentRevisionNumber();
          seen = resourceNames(database) + " " + revision + " " + valueAt(session, Model.JSON, revision, 2);
        }
        try (Stream<Path> left = Files.list(path.resolve(DatabaseConfiguration.DatabasePaths.DATA.getFile()))) {
          System.out.println(seen + " " + left.map(directory -> directory.getFileName().toString()).toList());
        }
      }
    }
  }

  private static void stage(final Database<? extends ResourceSession<?, ?>> database, final String name,
      final String value) {
    createResource(database, name, StorageType.FILE_CHANNEL);
    try (ResourceSession<?, ?> session = database.beginResourceSession(name)) {
      commitFirstValue(session, Model.JSON, value);
    }
  }

  private static String readOutput(final Path output) {
    try {
      return Files.readString(output);
    } catch (final Exception failure) {
      return failure.toString();
    }
  }

  public static final class Child {
    public static void main(final String[] arguments) {
      final SummaryGeneratingListener result = new SummaryGeneratingListener();
      LauncherFactory.create()
                     .execute(
                         LauncherDiscoveryRequestBuilder.request()
                                                        .selectors(selectClass(CommonPoolCase.class),
                                                            selectMethod(ResourceReplacementTest.class,
                                                                "failedRestorationRefusesAccessUntilReopen"),
                                                            selectMethod(ResourceReplacementTest.class,
                                                                "aFailedPublicationRestoresTheTargetWithoutReopeningTheDatabase",
                                                                int.class))
                                                        .configurationParameter("junit.jupiter.execution.timeout.mode",
                                                            "enabled")
                                                        .configurationParameter("junit.jupiter.conditions.deactivate",
                                                            "org.junit.jupiter.engine.extension.DisabledCondition")
                                                        .build(),
                         result);
      result.getSummary().printFailuresTo(new PrintWriter(System.err, true));
      assertEquals(6, result.getSummary().getTestsSucceededCount(), "all six replacement cases must succeed");
      assertEquals(0, result.getSummary().getTestsFailedCount());
    }

  }

  @Disabled("Executed only by the fork with a pinned common pool")
  @ExtendWith(TimeoutThreadDumpExtension.class)
  static final class CommonPoolCase {
    @TempDir
    Path databasePath;

    /** TXN-405's content/history/no-leftover oracle rejects either starvation or a partial swap. */
    @Test
    @Timeout(value = 20, unit = TimeUnit.SECONDS, threadMode = ThreadMode.SEPARATE_THREAD)
    void concurrentReplacement() throws Exception {
      createDatabase(Model.JSON, databasePath);
      try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
        stage(database, "orders", "old");
        // Wrapping execute prevents CompletableFuture's thread-per-task fallback at parallelism 1:
        // these must be real common-pool callers, the application interleaving under regression.
        final CompletableFuture<Void> first =
            CompletableFuture.runAsync(() -> replace(database, "first"), ForkJoinPool.commonPool()::execute);
        final CompletableFuture<Void> second =
            CompletableFuture.runAsync(() -> replace(database, "second"), ForkJoinPool.commonPool()::execute);
        CompletableFuture.allOf(first, second).join();
        assertEquals(Set.of("orders"), resourceNames(database));
        try (ResourceSession<?, ?> session = database.beginResourceSession("orders")) {
          assertEquals(1, session.getMostRecentRevisionNumber());
          assertTrue(Set.of("first", "second").contains(valueAt(session, Model.JSON, 1, 2)));
        }
        try (var entries = Files.list(databasePath.resolve(DatabaseConfiguration.DatabasePaths.DATA.getFile()))) {
          assertEquals(List.of("orders"), entries.map(path -> path.getFileName().toString()).toList());
        }
      }
    }

    private static void replace(final Database<? extends ResourceSession<?, ?>> database, final String value) {
      try (ResourceReplacement replacement = database.beginResourceReplacement("orders")) {
        stage(database, replacement.stagedResourceName(), value);
        replacement.publish();
      }
    }
  }
}
