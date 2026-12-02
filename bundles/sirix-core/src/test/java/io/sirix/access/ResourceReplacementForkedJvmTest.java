/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access;

import io.sirix.access.InMemoryLifetimeFixture.Model;
import io.sirix.api.Database;
import io.sirix.api.ResourceReplacement;
import io.sirix.api.ResourceSession;
import io.sirix.io.StorageType;
import java.lang.management.ManagementFactory;
import java.io.PrintWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.Timeout.ThreadMode;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.platform.launcher.core.LauncherDiscoveryRequestBuilder;
import org.junit.platform.launcher.core.LauncherFactory;
import org.junit.platform.launcher.listeners.SummaryGeneratingListener;

import static io.sirix.access.InMemoryLifetimeFixture.commitFirstValue;
import static io.sirix.access.InMemoryLifetimeFixture.createDatabase;
import static io.sirix.access.InMemoryLifetimeFixture.createResource;
import static io.sirix.access.InMemoryLifetimeFixture.open;
import static io.sirix.access.InMemoryLifetimeFixture.resourceNames;
import static io.sirix.access.InMemoryLifetimeFixture.valueAt;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.platform.engine.discovery.DiscoverySelectors.selectClass;
import static org.junit.platform.engine.discovery.DiscoverySelectors.selectMethod;

/**
 * TXN-405: replacement must progress with common-pool callers and preserve failure semantics under
 * a clamped allocator. Child JVMs establish pool size before initialization. Ordinary CI runs this
 * suite; it is deliberately not associated with changed-line PIT, which cannot mutate child JVMs.
 */
final class ResourceReplacementForkedJvmTest {
  @TempDir
  Path directory;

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

    private static void stage(final Database<? extends ResourceSession<?, ?>> database, final String name,
        final String value) {
      createResource(database, name, StorageType.FILE_CHANNEL);
      try (ResourceSession<?, ?> session = database.beginResourceSession(name)) {
        commitFirstValue(session, Model.JSON, value);
      }
    }
  }
}
