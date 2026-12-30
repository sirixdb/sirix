/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access;

import io.sirix.access.InMemoryLifetimeFixture.Model;
import io.sirix.access.trx.node.AbstractResourceSession;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import io.sirix.api.Database;
import io.sirix.api.NodeTrx;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.ResourceReplacement;
import io.sirix.api.ResourceSession;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.aggregate.DerivedIndexMaintainer;
import io.sirix.index.path.summary.PathSummaryReader;
import io.sirix.exception.SirixPreconditionFailedException;
import io.sirix.exception.SirixUsageException;
import io.sirix.exception.SirixIOException;
import io.sirix.io.DurableFiles;
import io.sirix.io.DurabilityFence;
import io.sirix.io.DurabilityFence.BarrierRefusedException;
import java.io.File;
import java.nio.channels.FileChannel;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicReference;
import io.sirix.io.fault.ForceFaults;
import io.sirix.io.fault.ForceFaults.InjectedBarrierFailure;
import io.sirix.io.fault.ForceFaults.Loss;
import io.sirix.exception.CommitOutcomeUnknownException;
import io.sirix.page.UberPage;
import io.sirix.spec.Verifies;
import io.sirix.io.bytepipe.ByteHandlerPipeline;
import io.sirix.io.bytepipe.Encryptor;
import io.sirix.io.IOStorage;
import io.sirix.io.PageHasher;
import io.sirix.io.StorageType;
import io.sirix.io.ram.RAMStorage;
import io.sirix.io.SuperblockValidator;
import io.sirix.utils.SirixFiles;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.UUID;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.OpenOption;
import java.nio.file.AccessDeniedException;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.List;
import java.util.Set;
import java.util.HashSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.Timeout.ThreadMode;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.extension.TestExecutionExceptionHandler;
import org.mockito.MockedStatic;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.Arguments;
import java.util.stream.Stream;

import static io.sirix.access.InMemoryLifetimeFixture.commitFirstValue;
import static io.sirix.access.InMemoryLifetimeFixture.commitNextValue;
import static io.sirix.access.InMemoryLifetimeFixture.createDatabase;
import static io.sirix.access.InMemoryLifetimeFixture.createResource;
import static io.sirix.access.InMemoryLifetimeFixture.open;
import static io.sirix.access.InMemoryLifetimeFixture.resourceNames;
import static io.sirix.access.InMemoryLifetimeFixture.valueAt;
import static java.util.Objects.requireNonNull;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.never;
import static org.mockito.ArgumentMatchers.anyBoolean;

/**
 * TXN-405 (spec/TXN-transactions-durability.md#txn-405--atomic-resource-replacement): a replacement
 * publishes a complete new history or changes nothing observable, is refused while a session holds
 * the target or when the resource is in memory, hides its internal names, and leaves the database
 * with one complete resource and no leftover after any interrupted publish.
 *
 * <p>
 * The interrupted publishes are the on-disk states TXN-405 enumerates, built between two database
 * instances — which is what a crash leaves behind, since the recovery decision is taken from disk
 * alone. What the tests assert afterwards is read through the public API.
 * </p>
 */
@ExtendWith(TimeoutThreadDumpExtension.class)
final class ResourceReplacementTest {

  private static final String TARGET = "orders";

  private static final String OLD = "old";

  private static final String NEW = "new";

  @TempDir
  private Path databasePath;

  private String interruptedPublishBeforeRecovery = "";

  private int diagnosticRevisions = 1;

  @RegisterExtension
  final TestExecutionExceptionHandler recoveryDiagnostics = (context, failure) -> {
    if (!interruptedPublishBeforeRecovery.isEmpty()) {
      System.err.println("Interrupted publication failed: " + context.getDisplayName() + "\n"
          + interruptedPublishBeforeRecovery + "After recovery attempt:\n" + recoveryDiskFacts());
      // Preserve the refusal's key/declared-length message, causes and suppressed failures.
      failure.printStackTrace(System.err);
    }
    throw failure;
  };

  @BeforeEach
  void canonicalizeFixtureRoot() throws IOException {
    // Production canonicalizes resource parents; aliases such as macOS /var must match too.
    databasePath = databasePath.toRealPath();
  }

  /** Clause 1: the target holds the staged content with a history of its own after the publish. */
  @Test
  void publishedReplacementPublishesTheStagedContentUnderTheTargetName() {
    createDatabase(Model.JSON, databasePath);
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      createResource(database, TARGET, StorageType.FILE_CHANNEL);
      final long oldKey;
      try (ResourceSession<?, ?> session = database.beginResourceSession(TARGET)) {
        oldKey = commitFirstValue(session, Model.JSON, OLD);
        // A second revision, so the replaced resource provably had a history.
        InMemoryLifetimeFixture.commitNextValue(session, Model.JSON, oldKey, "later");
      }

      try (ResourceReplacement replacement = database.beginResourceReplacement(TARGET)) {
        assertEquals(TARGET, replacement.targetResourceName());
        stage(database, replacement.stagedResourceName(), NEW);
        final long stagedId = database.getResourceID(replacement.stagedResourceName());
        replacement.publish();
        assertEquals(stagedId, database.getResourceID(TARGET));
        assertEquals(TARGET, database.getResourceName(stagedId));
      }

      assertEquals(Set.of(TARGET), resourceNames(database), "only the target must remain");
      try (ResourceSession<?, ?> session = database.beginResourceSession(TARGET)) {
        assertEquals(1, session.getMostRecentRevisionNumber(), "the published history starts over");
        assertEquals(NEW, firstValue(session), "the target must hold the staged content");
      }
      assertNoLeftovers();
    }
    assertSurvivesReopen(NEW, 1);
  }

  /** Clause 1: an abandoned replacement leaves the replaced resource and no staged leftover. */
  @Test
  void abandonedReplacementLeavesTheReplacedResourceIntact() {
    createDatabase(Model.JSON, databasePath);
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      createResource(database, TARGET, StorageType.FILE_CHANNEL);
      try (ResourceSession<?, ?> session = database.beginResourceSession(TARGET)) {
        commitFirstValue(session, Model.JSON, OLD);
      }

      final String stagedName;
      try (ResourceReplacement replacement = database.beginResourceReplacement(TARGET)) {
        stagedName = replacement.stagedResourceName();
        stage(database, stagedName, NEW);
        // No publish: the handle discards the staging resource when it closes.
      }

      assertEquals(Set.of(TARGET), resourceNames(database));
      assertFalse(Files.exists(resourceDirectory(stagedName)), "the staging resource must be gone");
      try (ResourceSession<?, ?> session = database.beginResourceSession(TARGET)) {
        assertEquals(1, session.getMostRecentRevisionNumber());
        assertEquals(OLD, firstValue(session), "the replaced resource must be untouched");
      }
      assertNoLeftovers();
    }
    assertSurvivesReopen(OLD, 1);
  }

  /** Clause: refused before anything is written while a reader or a writer holds the target. */
  @ParameterizedTest
  @EnumSource(Holder.class)
  @Timeout(value = 2, unit = TimeUnit.MINUTES, threadMode = ThreadMode.SEPARATE_THREAD)
  void replacementIsRefusedWhileASessionHoldsTheTarget(final Holder holder) throws Exception {
    createDatabase(Model.JSON, databasePath);
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      createResource(database, TARGET, StorageType.FILE_CHANNEL);
      try (ResourceSession<?, ?> writer = database.beginResourceSession(TARGET)) {
        commitFirstValue(writer, Model.JSON, OLD);
      }
      try (Database<? extends ResourceSession<?, ?>> otherCaller = open(Model.JSON, databasePath);
          ResourceSession<?, ?> held = otherCaller.beginResourceSession(TARGET);
          AutoCloseable transaction = holder == Holder.WRITER
              ? held.beginNodeTrx()
              : held.beginNodeReadOnlyTrx()) {
        assertNotNull(transaction);
        final SirixUsageException refusal =
            assertThrows(SirixUsageException.class, () -> database.beginResourceReplacement(TARGET));
        assertTrue(refusal.getMessage().contains(TARGET), "the refusal must name the held resource");
        assertEquals(Set.of(TARGET), resourceNames(database), "nothing may be staged");
      }
      try (ResourceSession<?, ?> session = database.beginResourceSession(TARGET)) {
        assertEquals(OLD, firstValue(session), "the target must be unchanged");
      }
      // The refusal is about the holder, not the resource: once it is gone, the retry publishes.
      try (ResourceReplacement replacement = database.beginResourceReplacement(TARGET)) {
        stage(database, replacement.stagedResourceName(), NEW);
        replacement.publish();
      }
      try (ResourceSession<?, ?> session = database.beginResourceSession(TARGET)) {
        assertEquals(NEW, firstValue(session), "the retry must publish");
      }
      assertNoLeftovers();
    }
  }

  /** Which kind of session another caller holds while the replacement is attempted. */
  enum Holder {
    READER, WRITER
  }

  /** TXN-405: a session admitted after staging starts still prevents publication. */
  @ParameterizedTest
  @EnumSource(Holder.class)
  @Timeout(value = 2, unit = TimeUnit.MINUTES, threadMode = ThreadMode.SEPARATE_THREAD)
  void aSessionOpenedDuringStagingRefusesPublication(final Holder holder) throws Exception {
    createDatabase(Model.JSON, databasePath);
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      stage(database, TARGET, OLD);
      try (ResourceReplacement replacement = database.beginResourceReplacement(TARGET)) {
        stage(database, replacement.stagedResourceName(), NEW);
        try (Database<? extends ResourceSession<?, ?>> caller = open(Model.JSON, databasePath);
            ResourceSession<?, ?> session = caller.beginResourceSession(TARGET);
            AutoCloseable transaction = holder == Holder.WRITER
                ? session.beginNodeTrx()
                : session.beginNodeReadOnlyTrx()) {
          assertNotNull(transaction);
          assertThrows(SirixUsageException.class, replacement::publish);
          assertEquals(OLD, firstValue(session));
        }
        replacement.publish();
      }
      try (ResourceSession<?, ?> session = database.beginResourceSession(TARGET)) {
        assertEquals(NEW, firstValue(session));
      }
    }
  }

  /**
   * REST-217: a conditional publish requires the target to be at the state the precondition was
   * decided against. The replacement's hold orders operations on the name, not writers inside the
   * resource, so a commit can land on the target while the new content is staged: the publish refuses
   * it instead of discarding it, and the commit survives a cold reopen with the target's history and
   * path summary.
   */
  @ParameterizedTest
  @EnumSource(Model.class)
  void aConditionalPublishRefusesACommitThatLandedOnTheTarget(final Model model) {
    createDatabase(model, databasePath);
    final TargetState expected;
    final long laterKey;
    try (Database<? extends ResourceSession<?, ?>> database = open(model, databasePath)) {
      expected = createConditionalTarget(database, model);

      try (ResourceReplacement replacement = database.beginResourceReplacement(TARGET)) {
        stage(database, replacement.stagedResourceName(), NEW, model);
        try (ResourceSession<?, ?> session = database.beginResourceSession(TARGET)) {
          laterKey = commitNextValue(session, model, expected.valueKey(), "later");
        }
        final SirixPreconditionFailedException refusal = assertThrows(SirixPreconditionFailedException.class,
            () -> replacement.publish(expected.incarnationId(), expected.headRevision()));
        assertEquals(SirixPreconditionFailedException.Failure.TARGET_CHANGED, refusal.getFailure());
        assertEquals(expected.incarnationId(), refusal.getCurrentIncarnationId(),
            "the commit kept the incarnation the token named");
        assertEquals(expected.headRevision() + 1, refusal.getHeadRevision(),
            "the refusal must name the head the client has to re-read");
      }

      assertEquals(Set.of(TARGET), resourceNames(database), "a refused publish must stage nothing");
      assertNoLeftovers(model);
    }
    try (Database<? extends ResourceSession<?, ?>> database = open(model, databasePath);
        ResourceSession<?, ?> session = database.beginResourceSession(TARGET)) {
      assertEquals(expected.headRevision() + 1, session.getMostRecentRevisionNumber(),
          "the refused publish must keep the history it would have discarded");
      assertEquals(OLD, valueAt(session, model, session.getMostRecentRevisionNumber(), expected.valueKey()));
      assertEquals("later", valueAt(session, model, session.getMostRecentRevisionNumber(), laterKey),
          "the commit the publish refused to discard must be readable");
      assertEquals(expected.paths(), pathCount(session), "the target keeps its path summary");
    }
  }

  /**
   * REST-217: a conditional publish is refused when the target no longer carries the incarnation id
   * the token named, which is what a truncate, a restore or an earlier replacement leaves behind.
   */
  @ParameterizedTest
  @EnumSource(Model.class)
  void aConditionalPublishRefusesAnotherIncarnationOfTheTarget(final Model model) {
    createDatabase(model, databasePath);
    try (Database<? extends ResourceSession<?, ?>> database = open(model, databasePath)) {
      final TargetState expected = createConditionalTarget(database, model);

      try (ResourceReplacement replacement = database.beginResourceReplacement(TARGET)) {
        stage(database, replacement.stagedResourceName(), NEW, model);
        ResourceConfiguration.publishFreshIncarnationId(resourceDirectory(TARGET));
        final SirixPreconditionFailedException refusal = assertThrows(SirixPreconditionFailedException.class,
            () -> replacement.publish(expected.incarnationId(), expected.headRevision()));
        assertEquals(SirixPreconditionFailedException.Failure.INCARNATION_MISMATCH, refusal.getFailure());
        assertNotEquals(expected.incarnationId(), refusal.getCurrentIncarnationId());
      }

      assertEquals(Set.of(TARGET), resourceNames(database), "a refused publish must stage nothing");
      assertNoLeftovers(model);
      try (ResourceSession<?, ?> session = database.beginResourceSession(TARGET)) {
        assertEquals(expected.headRevision(), session.getMostRecentRevisionNumber());
        assertEquals(OLD, valueAt(session, model, expected.headRevision(), expected.valueKey()),
            "the target must hold what it held before the refusal");
      }
    }
  }

  /**
   * REST-217: with the target still at the expected state, the conditional publish carries through.
   */
  @ParameterizedTest
  @EnumSource(Model.class)
  void aConditionalPublishCarriesAnUnchangedTargetThrough(final Model model) {
    createDatabase(model, databasePath);
    final long publishedKey;
    try (Database<? extends ResourceSession<?, ?>> database = open(model, databasePath)) {
      final TargetState expected = createConditionalTarget(database, model);

      try (ResourceReplacement replacement = database.beginResourceReplacement(TARGET)) {
        publishedKey = stage(database, replacement.stagedResourceName(), NEW, model);
        replacement.publish(expected.incarnationId(), expected.headRevision());
      }

      assertEquals(Set.of(TARGET), resourceNames(database));
      assertNoLeftovers(model);
    }
    try (Database<? extends ResourceSession<?, ?>> database = open(model, databasePath);
        ResourceSession<?, ?> session = database.beginResourceSession(TARGET)) {
      assertEquals(1, session.getMostRecentRevisionNumber(), "the published history starts over");
      assertEquals(NEW, valueAt(session, model, 1, publishedKey), "the target must hold the staged content");
    }
  }

  /** The state of a target a conditional publish is given, as the precondition check reads it. */
  private record TargetState(long incarnationId, int headRevision, long valueKey, long paths) {
  }

  /** A target with a path summary and one committed value, and the state a token would name. */
  private TargetState createConditionalTarget(final Database<? extends ResourceSession<?, ?>> database,
      final Model model) {
    assertTrue(database.createResource(
        ResourceConfiguration.newBuilder(TARGET).storageType(StorageType.FILE_CHANNEL).buildPathSummary(true).build()),
        "the target must be creatable");
    try (ResourceSession<?, ?> session = database.beginResourceSession(TARGET)) {
      final long valueKey = commitFirstValue(session, model, OLD);
      return new TargetState(session.getResourceConfig().getIncarnationId(), session.getMostRecentRevisionNumber(),
          valueKey, pathCount(session));
    }
  }

  /** The number of path-summary records: the derived state a refused publish must leave alone. */
  private long pathCount(final ResourceSession<?, ?> session) {
    try (final PathSummaryReader summary = session.openPathSummary()) {
      return summary.getMaxNodeKey();
    }
  }

  /** TXN-405: a refused begin must release its hold so a different caller can retry. */
  @Test
  @Timeout(value = 2, unit = TimeUnit.MINUTES, threadMode = ThreadMode.SEPARATE_THREAD)
  void aRefusedReplacementReleasesItsHoldForOtherThreads() throws Exception {
    createDatabase(Model.JSON, databasePath);
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      assertThrows(SirixUsageException.class, () -> database.beginResourceReplacement(TARGET));
      CompletableFuture.runAsync(() -> {
        stage(database, TARGET, OLD);
        try (ResourceReplacement replacement = database.beginResourceReplacement(TARGET)) {
          stage(database, replacement.stagedResourceName(), NEW);
          replacement.publish();
        }
      }).get(10, TimeUnit.SECONDS);
      try (ResourceSession<?, ?> session = database.beginResourceSession(TARGET)) {
        assertEquals(NEW, firstValue(session));
      }
    }
  }

  /** Clause: a replacement of an absent resource is refused, and so is a publish with no content. */
  @Test
  void absentTargetAndEmptyStagingAreRefused() throws IOException {
    createDatabase(Model.JSON, databasePath);
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      assertThrows(SirixUsageException.class, () -> database.beginResourceReplacement("missing"));

      createResource(database, TARGET, StorageType.FILE_CHANNEL);
      try (ResourceSession<?, ?> session = database.beginResourceSession(TARGET)) {
        commitFirstValue(session, Model.JSON, OLD);
      }
      try (ResourceReplacement replacement = database.beginResourceReplacement(TARGET)) {
        Files.createDirectory(resourceDirectory(replacement.stagedResourceName()));
        assertThrows(SirixUsageException.class, replacement::publish);
      }
      try (ResourceSession<?, ?> session = database.beginResourceSession(TARGET)) {
        assertEquals(OLD, firstValue(session), "a refused publish leaves the target alone");
      }
      assertNoLeftovers();
    }
  }

  /**
   * Clause: an in-memory resource cannot be replaced — its committed state lives in the process keyed
   * by its path and does not move with the resource (TXN-615) — and stays as it was.
   */
  @Test
  void anInMemoryResourceCannotBeReplaced() {
    createDatabase(Model.JSON, databasePath);
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      createResource(database, TARGET, StorageType.IN_MEMORY);
      try (ResourceSession<?, ?> session = database.beginResourceSession(TARGET)) {
        commitFirstValue(session, Model.JSON, OLD);
      }
      final SirixUsageException refusal =
          assertThrows(SirixUsageException.class, () -> database.beginResourceReplacement(TARGET));
      assertTrue(refusal.getMessage().contains(TARGET), "the refusal must name the resource: " + refusal.getMessage());
      assertEquals(Set.of(TARGET), resourceNames(database), "nothing may be staged");
      try (ResourceSession<?, ?> session = database.beginResourceSession(TARGET)) {
        assertEquals(OLD, firstValue(session), "the resource must be unchanged");
      }
    }
  }

  /**
   * Clause: concurrent replacements of one name serialise on the target, so the database ends with
   * one complete resource holding one of the two contents and no leftover.
   */
  @Test
  @Timeout(value = 2, unit = TimeUnit.MINUTES, threadMode = ThreadMode.SEPARATE_THREAD)
  void concurrentReplacementsOfOneNameLeaveOneCompleteResource() throws Exception {
    createDatabase(Model.JSON, databasePath);
    try (var executor = Executors.newFixedThreadPool(2);
        Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      createResource(database, TARGET, StorageType.FILE_CHANNEL);
      try (ResourceSession<?, ?> session = database.beginResourceSession(TARGET)) {
        commitFirstValue(session, Model.JSON, OLD);
      }
      final CountDownLatch ready = new CountDownLatch(2);
      final CompletableFuture<String> first = replaceConcurrently(database, "first-writer", ready, executor);
      final CompletableFuture<String> second = replaceConcurrently(database, "second-writer", ready, executor);
      assertTrue(ready.await(30, TimeUnit.SECONDS), "both replacements must start");
      final String firstOutcome = first.get(120, TimeUnit.SECONDS);
      final String secondOutcome = second.get(120, TimeUnit.SECONDS);
      assertTrue(firstOutcome.startsWith("published") || secondOutcome.startsWith("published"),
          "at least one replacement must publish: " + firstOutcome + " / " + secondOutcome);

      assertEquals(Set.of(TARGET), resourceNames(database), "no leftover may be listed");
      try (ResourceSession<?, ?> session = database.beginResourceSession(TARGET)) {
        assertEquals(1, session.getMostRecentRevisionNumber(), "the surviving history starts at 1");
        assertTrue(Set.of("first-writer", "second-writer").contains(firstValue(session)),
            "the target must hold one of the two staged contents");
      }
      assertNoLeftovers();
    }
  }

  /**
   * Clause: a staged resource is not listed, and a replacement name no open replacement reserves can
   * be neither created nor opened — which is what a leftover of another process's crash is.
   */
  @Test
  void replacementNamesAreInternal() {
    createDatabase(Model.JSON, databasePath);
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      createResource(database, TARGET, StorageType.FILE_CHANNEL);
      try (ResourceSession<?, ?> session = database.beginResourceSession(TARGET)) {
        commitFirstValue(session, Model.JSON, OLD);
      }

      final String unreserved = ReplacementNames.stagedName("other");
      assertThrows(SirixUsageException.class,
          () -> database.createResource(
              ResourceConfiguration.newBuilder(unreserved).storageType(StorageType.FILE_CHANNEL).build()),
          "an unreserved replacement name must not be creatable");

      try (ResourceReplacement replacement = database.beginResourceReplacement(TARGET)) {
        final String staged = replacement.stagedResourceName();
        stage(database, staged, NEW);
        assertEquals(Set.of(TARGET), resourceNames(database), "a staged resource is not listed");
        replacement.publish();
        assertThrows(SirixUsageException.class, () -> database.beginResourceSession(staged),
            "the staged name must not be openable once the replacement is published");
      }
    }
  }

  /**
   * Clause: every on-disk state TXN-405's recovery table enumerates yields one complete resource
   * under the target name, with no staged resource, no superseded resource and no record left.
   */
  @ParameterizedTest
  @EnumSource(InterruptedPublish.class)
  void anInterruptedPublishIsResolvedOnReopen(final InterruptedPublish state) {
    final String expected = buildInterruptedPublish(state);
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      assertEquals(Set.of(TARGET), resourceNames(database), state + ": only the target must remain");
      try (ResourceSession<?, ?> session = database.beginResourceSession(TARGET)) {
        assertEquals(1, session.getMostRecentRevisionNumber(), state.toString());
        assertEquals(expected, firstValue(session), state.toString());
      }
    }
    assertNoLeftovers();
    // The resolution is durable: a second open finds nothing left to do and the same content.
    assertSurvivesReopen(expected, 1);
  }

  @Test
  void inMemoryStagingCannotReplacePersistentHistory() {
    createDatabase(Model.JSON, databasePath);
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      createResource(database, TARGET, StorageType.FILE_CHANNEL);
      try (ResourceSession<?, ?> session = database.beginResourceSession(TARGET)) {
        final long key = commitFirstValue(session, Model.JSON, OLD);
        InMemoryLifetimeFixture.commitNextValue(session, Model.JSON, key, "later");
      }
      try (ResourceReplacement replacement = database.beginResourceReplacement(TARGET)) {
        createResource(database, replacement.stagedResourceName(), StorageType.IN_MEMORY);
        try (ResourceSession<?, ?> session = database.beginResourceSession(replacement.stagedResourceName())) {
          commitFirstValue(session, Model.JSON, NEW);
        }
        assertThrows(SirixUsageException.class, replacement::publish);
      }
      try (ResourceSession<?, ?> session = database.beginResourceSession(TARGET)) {
        assertEquals(OLD, firstValue(session));
        assertEquals("later", valueAt(session, Model.JSON, 2, 3));
        assertEquals(OLD, valueAt(session, Model.JSON, 1, 2));
        assertEquals(2, session.getMostRecentRevisionNumber());
      }
    }
    assertSurvivesReopen(OLD, 2);
  }

  /** TXN-405: abandoning staging closes its readers and releases RAM ownership before returning. */
  @ParameterizedTest
  @EnumSource(value = StorageType.class, names = {"FILE_CHANNEL", "MEMORY_MAPPED", "IN_MEMORY"})
  void abandonedStagingClosesItsSessionAndReaders(final StorageType storageType) throws Exception {
    createDatabase(Model.JSON, databasePath);
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      stage(database, TARGET, OLD);
      final ResourceReplacement replacement = database.beginResourceReplacement(TARGET);
      final String staged = replacement.stagedResourceName();
      createResource(database, staged, storageType);
      final ResourceSession<?, ?> session = database.beginResourceSession(staged);
      commitFirstValue(session, Model.JSON, NEW);
      final RAMStorage ram = storageType == StorageType.IN_MEMORY
          ? new RAMStorage(session.getResourceConfig())
          : null;
      if (ram != null) {
        assertTrue(ram.exists(), "staging has committed in-memory content");
      }
      final var reader = session.beginNodeReadOnlyTrx();
      try (replacement; session; reader) {
        replacement.close();
        assertTrue(session.isClosed(), "abandoned staging must not retain an open session");
        assertTrue(reader.isClosed(), "staging owns the readers its session admitted");
        if (ram != null) {
          assertFalse(ram.exists(), "abandoning staging must clear its committed in-memory content");
        }
        assertEquals(Set.of(TARGET), resourceNames(database));
        assertNoLeftovers();
      }
      try (ResourceSession<?, ?> target = database.beginResourceSession(TARGET)) {
        assertEquals(OLD, firstValue(target));
      }
    }
  }

  /** TXN-405: retirement stops derived work before moving or deleting either member of its pair. */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void replacementRetiresDerivedOwnersBeforeTheirDirectoriesMove(final boolean publish) {
    createDatabase(Model.JSON, databasePath);
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      final DerivedIndexMaintainer.Resource oldDerived = stageWithDerivedOwner(database, TARGET, OLD);
      final DerivedIndexMaintainer.Resource stagedDerived;
      final Path stagedMetadata;
      final StorageEngineReader companionReader;
      try (ResourceReplacement replacement = database.beginResourceReplacement(TARGET)) {
        stagedDerived = stageWithDerivedOwner(database, replacement.stagedResourceName(), NEW);
        companionReader = stagedDerived.openSummaryReader();
        stagedMetadata = databasePath.resolve(DatabaseConfiguration.DatabasePaths.DATA.getFile())
                                     .resolve(replacement.stagedResourceName() + DerivedIndexMaintainer.SUFFIX)
                                     .resolve(ResourceConfiguration.ResourcePaths.DATA.getPath())
                                     .resolve(IOStorage.FILENAME);
        assertTrue(StorageType.REVISION_INDEX_REPOSITORY.containsKey(stagedMetadata),
            "positive control: maintenance owns a real companion metadata cache");
        if (publish) {
          replacement.publish();
        }
      }
      assertFalse(stagedDerived.maintainNextBatch(), "retired staging cannot perform more derived work");
      assertTrue(companionReader.isClosed(), "terminal staging releases its companion reader");
      assertFalse(StorageType.REVISION_INDEX_REPOSITORY.containsKey(stagedMetadata),
          "terminal retirement retains zero companion metadata owners under the staging path");
      assertNull(stagedDerived.failure(), "retirement must stop maintenance without poisoning it");
      assertThrows(IllegalStateException.class, stagedDerived::lag, "retirement closes its source storage owner");
      if (publish) {
        assertFalse(oldDerived.maintainNextBatch());
        assertNull(oldDerived.failure());
        assertThrows(IllegalStateException.class, oldDerived::lag);
      } else {
        assertEquals(0, oldDerived.lag(), "abandoning staging keeps the old derived owner available");
      }
      try (ResourceSession<?, ?> session = database.beginResourceSession(TARGET)) {
        assertEquals(publish
            ? NEW
            : OLD, firstValue(session));
        assertEquals(1, session.getMostRecentRevisionNumber());
      }
    }
    assertSurvivesReopen(publish
        ? NEW
        : OLD, 1);
  }

  /** TXN-405 recovery may follow another process's interrupted publish after this owner closed. */
  @ParameterizedTest
  @EnumSource(value = StorageType.class, names = {"FILE_CHANNEL", "MEMORY_MAPPED"})
  void recoveryInvalidatesTheDestinationCompanionsEarlierHistory(final StorageType storage) {
    createDatabase(Model.JSON, databasePath);
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      for (final String name : List.of(TARGET, "pending", "old-companion", "new-companion")) {
        createResource(database, name, storage);
        try (ResourceSession<?, ?> session = database.beginResourceSession(name)) {
          final long first = commitFirstValue(session, Model.JSON, name);
          if (name.equals("new-companion")) {
            commitNextValue(session, Model.JSON, first, "second-new-companion-value");
          }
        }
      }
    }
    renameResource("old-companion", TARGET + DerivedIndexMaintainer.SUFFIX);
    try (Database<JsonResourceSession> database = openInternalDatabase();
        ResourceSession<?, ?> companion = database.beginResourceSession(TARGET + DerivedIndexMaintainer.SUFFIX)) {
      assertEquals("old-companion", firstValue(companion));
      assertEquals(1, companion.getMostRecentRevisionNumber());
    }
    final Path destinationMetadata =
        resourceDirectory(TARGET + DerivedIndexMaintainer.SUFFIX)
                                                                 .resolve(
                                                                     ResourceConfiguration.ResourcePaths.DATA.getPath())
                                                                 .resolve(IOStorage.FILENAME);
    assertTrue(StorageType.REVISION_INDEX_REPOSITORY.containsKey(destinationMetadata),
        "positive control: an earlier database owner retains destination offsets");

    // Another process can reach this legal interrupted state while this owner has no open handle.
    final String staged = ReplacementNames.stagedName(TARGET);
    final String superseded = ReplacementNames.supersededName(TARGET);
    renameResource("pending", staged);
    renameResource("new-companion", staged + DerivedIndexMaintainer.SUFFIX);
    ReplacementNames.writePublishMarker(resourceDirectory(staged), TARGET);
    ReplacementNames.writePublishMarker(resourceDirectory(TARGET), TARGET);
    renameResource(TARGET + DerivedIndexMaintainer.SUFFIX, superseded + DerivedIndexMaintainer.SUFFIX);
    renameResource(TARGET, superseded);
    try (Database<JsonResourceSession> database = openInternalDatabase()) {
      ((LocalDatabase<?, ?>) database).recoverInterruptedReplacements();
      try (ResourceSession<?, ?> target = database.beginResourceSession(TARGET);
          ResourceSession<?, ?> companion = database.beginResourceSession(TARGET + DerivedIndexMaintainer.SUFFIX)) {
        assertEquals("pending", firstValue(target));
        assertEquals(2, companion.getMostRecentRevisionNumber());
        assertEquals("new-companion", valueAt(companion, Model.JSON, 1, 2));
        assertEquals("second-new-companion-value", valueAt(companion, Model.JSON, 2, 3));
      }
    }
  }

  /** Exercise the engine factory boundary: user handles deliberately refuse hidden companions. */
  private Database<JsonResourceSession> openInternalDatabase() {
    return Databases.MANAGER.jsonDatabaseFactory()
                            .createDatabase(DatabaseConfiguration.deserialize(databasePath),
                                new User("cache-owner", UUID.randomUUID()));
  }

  private DerivedIndexMaintainer.Resource stageWithDerivedOwner(
      final Database<? extends ResourceSession<?, ?>> database, final String name, final String value) {
    assertTrue(database.createResource(ResourceConfiguration.newBuilder(name).validTimePaths("lo", "hi").build()));
    try (ResourceSession<?, ?> session = database.beginResourceSession(name)) {
      commitFirstValue(session, Model.JSON, value);
      final AbstractResourceSession<?, ?> shared = (AbstractResourceSession<?, ?>) session;
      shared.enableDerivedIndexes();
      final DerivedIndexMaintainer.Resource derived = shared.getDerivedResource();
      assertNotNull(derived);
      derived.pause();
      derived.drain();
      assertNull(derived.failure());
      return derived;
    }
  }

  /** A replacement handle cannot publish through a database whose lifetime has ended. */
  @Test
  void aClosedDatabaseRefusesPublicationAndKeepsTheOldHistory() {
    createDatabase(Model.JSON, databasePath);
    final Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath);
    stage(database, TARGET, OLD);
    final ResourceReplacement replacement = database.beginResourceReplacement(TARGET);
    stage(database, replacement.stagedResourceName(), NEW);
    database.close();
    try {
      assertThrows(IllegalStateException.class, replacement::publish);
    } finally {
      try {
        replacement.close();
      } catch (final IllegalStateException closedOwner) {
        // The owner is closed; reopening below owns cleanup of any unpublished staging.
      }
    }
    assertSurvivesReopen(OLD, 1);
    assertNoLeftovers();
  }

  @Test
  void encryptedReplacementSurvivesPublicationAndReopen() {
    createDatabase(Model.JSON, databasePath);
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      createEncryptedResource(database, TARGET, OLD);
      try (ResourceReplacement replacement = database.beginResourceReplacement(TARGET)) {
        createEncryptedResource(database, replacement.stagedResourceName(), NEW);
        replacement.publish();
      }
      try (ResourceSession<?, ?> session = database.beginResourceSession(TARGET)) {
        assertEquals(NEW, firstValue(session));
      }
    }
    assertSurvivesReopen(NEW, 1);
  }

  @Test
  void ordinaryEncryptedResourcesKeepExplicitExternalKeyLocations() {
    createDatabase(Model.JSON, databasePath);
    final Path keyOwner = databasePath.resolve("key-owner");
    createDatabase(Model.JSON, keyOwner);
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, keyOwner)) {
      createEncryptedResource(database, TARGET, OLD);
    }
    final Path externalResource = keyOwner.resolve(DatabaseConfiguration.DatabasePaths.DATA.getFile()).resolve(TARGET);
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      assertTrue(database.createResource(
          ResourceConfiguration.newBuilder(TARGET)
                               .storageType(StorageType.FILE_CHANNEL)
                               .buildPathSummary(false)
                               .byteHandlerPipeline(new ByteHandlerPipeline(new Encryptor(externalResource)))
                               .build()));
      try (ResourceSession<?, ?> session = database.beginResourceSession(TARGET)) {
        commitFirstValue(session, Model.JSON, NEW);
      }
    }
    assertSurvivesReopen(NEW, 1);
  }

  @ParameterizedTest
  @EnumSource(InterruptedPublish.class)
  void encryptedInterruptedPublicationRemainsReadable(final InterruptedPublish state) {
    final String expected = buildInterruptedPublish(state, true);
    assertSurvivesReopen(expected, 1);
  }

  @ParameterizedTest
  @ValueSource(strings = {" orders", "orders\u2003"})
  void recoveryPreservesWhitespaceInResourceNames(final String spaced) {
    // Leading ASCII and trailing Unicode whitespace are valid path components on every CI OS.
    createDatabase(Model.JSON, databasePath);
    final String staged = ReplacementNames.stagedName(spaced);
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      stage(database, TARGET, OLD);
      stage(database, spaced, "spaced");
      stage(database, "pending", NEW);
    }
    renameResource("pending", staged);
    ReplacementNames.writePublishMarker(resourceDirectory(staged), spaced);
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      assertEquals(Set.of(TARGET, spaced), resourceNames(database));
      try (ResourceSession<?, ?> session = database.beginResourceSession(TARGET)) {
        assertEquals(OLD, firstValue(session));
      }
      try (ResourceSession<?, ?> session = database.beginResourceSession(spaced)) {
        assertEquals(NEW, firstValue(session));
      }
    }
  }

  @Test
  void recoveryRefusesARecordNamingAnotherResourceWithoutMovingEither() {
    createDatabase(Model.JSON, databasePath);
    final String staged = ReplacementNames.stagedName(TARGET);
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      stage(database, TARGET, OLD);
      stage(database, "other", "other");
      stage(database, "pending", NEW);
    }
    renameResource("pending", staged);
    ReplacementNames.writePublishMarker(resourceDirectory(staged), "other");
    assertThrows(SirixIOException.class, () -> {
      try (Database<? extends ResourceSession<?, ?>> ignored = open(Model.JSON, databasePath)) {
        throw new AssertionError("invalid record must refuse database open");
      }
    });
    ReplacementNames.removePublishMarker(resourceDirectory(staged));
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      assertEquals(Set.of(TARGET, "other"), resourceNames(database));
      try (ResourceSession<?, ?> session = database.beginResourceSession(TARGET)) {
        assertEquals(OLD, firstValue(session));
      }
      try (ResourceSession<?, ?> session = database.beginResourceSession("other")) {
        assertEquals("other", firstValue(session));
      }
    }
  }

  @ParameterizedTest
  @ValueSource(ints = {0, 1, 2, 3})
  void aFailedPublicationRestoresTheTargetWithoutReopeningTheDatabase(final int failurePoint) {
    createDatabase(Model.JSON, databasePath);
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      stage(database, TARGET, OLD);
      try (ResourceSession<?, ?> session = database.beginResourceSession(TARGET)) {
        InMemoryLifetimeFixture.commitNextValue(session, Model.JSON, 2, "later");
      }
      final long oldId = database.getResourceID(TARGET);
      try (ResourceReplacement replacement = database.beginResourceReplacement(TARGET)) {
        stage(database, replacement.stagedResourceName(), NEW);
        try (MockedStatic<DurableFiles> files = mockStatic(DurableFiles.class, CALLS_REAL_METHODS)) {
          final Path from = resourceDirectory(failurePoint < 2
              ? TARGET
              : replacement.stagedResourceName());
          files.when(() -> DurableFiles.rename(eq(from), any(Path.class))).thenAnswer(invocation -> {
            if ((failurePoint & 1) != 0) {
              invocation.callRealMethod();
            }
            throw new IOException("injected rename failure");
          });
          assertAll(() -> assertThrows(SirixIOException.class, replacement::publish),
              () -> files.verify(() -> DurableFiles.rename(eq(from), any(Path.class)),
                  atLeastOnce().description("the rename injection never ran")));
        }
      }
      assertEquals(Set.of(TARGET), resourceNames(database));
      assertEquals(oldId, database.getResourceID(TARGET));
      assertEquals(TARGET, database.getResourceName(oldId));
      try (ResourceSession<?, ?> session = database.beginResourceSession(TARGET)) {
        assertEquals(OLD, firstValue(session));
        assertEquals("later", valueAt(session, Model.JSON, 2, 3));
        assertEquals(OLD, valueAt(session, Model.JSON, 1, 2));
        assertEquals(2, session.getMostRecentRevisionNumber());
      }
    }
    assertSurvivesReopen(OLD, 2);
  }

  @ParameterizedTest
  @ValueSource(ints = {0, 1, 2, 3})
  @Verifies("TXN-705")
  void failedReplacementRetainsTheTargetsFence(final int failurePoint) {
    createDatabase(Model.JSON, databasePath);
    try (ForceFaults faults = ForceFaults.install(databasePath);
        Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      stage(database, TARGET, OLD);
      failNextCommit(database, TARGET, faults);
      try (ResourceReplacement replacement = database.beginResourceReplacement(TARGET)) {
        stage(database, replacement.stagedResourceName(), NEW);
        try (MockedStatic<DurableFiles> files = mockStatic(DurableFiles.class, CALLS_REAL_METHODS)) {
          final Path from = resourceDirectory(failurePoint < 2
              ? TARGET
              : replacement.stagedResourceName());
          files.when(() -> DurableFiles.rename(eq(from), any(Path.class))).thenAnswer(invocation -> {
            if ((failurePoint & 1) != 0) {
              invocation.callRealMethod();
            }
            throw new IOException("injected move failure");
          });
          assertThrows(SirixIOException.class, replacement::publish);
        }
      }
      assertWriterRefused(database, TARGET, faults);
    }
  }

  @ParameterizedTest
  @EnumSource(value = StorageType.class, names = {"FILE_CHANNEL", "MEMORY_MAPPED"})
  @Verifies("TXN-705")
  void uncertainStagingCannotPublish(final StorageType storage) throws IOException {
    createDatabase(Model.JSON, databasePath);
    try (ForceFaults faults = ForceFaults.install(databasePath)) {
      try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
        stage(database, TARGET, OLD);
        try (ResourceReplacement replacement = database.beginResourceReplacement(TARGET)) {
          createResource(database, replacement.stagedResourceName(), storage);
          try (ResourceSession<?, ?> session = database.beginResourceSession(replacement.stagedResourceName())) {
            commitFirstValue(session, Model.JSON, NEW);
          }
          failNextCommit(database, replacement.stagedResourceName(), faults);
          final int barriers = faults.barriers();
          final CommitOutcomeUnknownException refusal =
              assertThrows(CommitOutcomeUnknownException.class, replacement::publish);
          assertTrue(refusal.isRefusal());
          assertEquals(barriers, faults.barriers());
          assertWriterRefused(database, replacement.stagedResourceName(), faults);
          try (ResourceSession<?, ?> session = database.beginResourceSession(TARGET)) {
            assertEquals(OLD, firstValue(session));
          }
          assertNull(ReplacementNames.readPublishMarker(resourceDirectory(TARGET)));
          assertNull(ReplacementNames.readPublishMarker(resourceDirectory(replacement.stagedResourceName())));
        }
      }
      faults.powerLoss();
      assertSurvivesReopen(OLD, 1);
    }
  }

  /**
   * Clause 3 for a truncation: no commit is in doubt, but the staged files may hold either history,
   * so they are not published in place of the target.
   */
  @Test
  @Verifies("TXN-705")
  void stagingWhoseTruncationFailedCannotPublish() {
    createDatabase(Model.JSON, databasePath);
    try (ForceFaults faults = ForceFaults.install(databasePath)) {
      try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
        stage(database, TARGET, OLD);
        try (ResourceReplacement replacement = database.beginResourceReplacement(TARGET)) {
          final String staged = replacement.stagedResourceName();
          stage(database, staged, NEW);
          try (ResourceSession<?, ?> session = database.beginResourceSession(staged)) {
            commitNextValue(session, Model.JSON, 2, "truncated");
            try (NodeTrx writer = session.beginNodeTrx()) {
              faults.arm(1, Loss.KEPT);
              assertThrows(RuntimeException.class, () -> writer.truncateTo(1));
            }
            assertFalse(fenceOf(resourceDirectory(staged)).isFenced(), "no commit is in doubt");
          }

          final int barriers = faults.barriers();
          final SirixIOException refusal = assertThrows(SirixIOException.class, replacement::publish);
          assertInstanceOf(InjectedBarrierFailure.class, refusal.getCause(), "it names the first failure");
          assertEquals(barriers, faults.barriers());
          assertNull(ReplacementNames.readPublishMarker(resourceDirectory(TARGET)));
          assertNull(ReplacementNames.readPublishMarker(resourceDirectory(staged)));
        }
      }
    }
    assertSurvivesReopen(OLD, 1);
  }

  @Test
  @Verifies("TXN-705")
  void failedStagingRemovalRetainsItsFence() {
    createDatabase(Model.JSON, databasePath);
    try (ForceFaults faults = ForceFaults.install(databasePath);
        Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      stage(database, TARGET, OLD);
      final ResourceReplacement replacement = database.beginResourceReplacement(TARGET);
      final String staged = replacement.stagedResourceName();
      stage(database, staged, NEW);
      failNextCommit(database, staged, faults);
      try (MockedStatic<DurableFiles> files = mockStatic(DurableFiles.class, CALLS_REAL_METHODS)) {
        files.when(() -> DurableFiles.rename(eq(resourceDirectory(staged)), any(Path.class)))
             .thenThrow(new IOException("injected removal failure"));
        assertThrows(SirixIOException.class, replacement::close);
      }
      assertFenceRefusesBarrier(resourceDirectory(staged));
    }
  }

  @Test
  @Verifies("TXN-705")
  void failedSupersededRemovalRetainsTheRelocatedFence() {
    createDatabase(Model.JSON, databasePath);
    try (ForceFaults faults = ForceFaults.install(databasePath);
        Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      stage(database, TARGET, OLD);
      failNextCommit(database, TARGET, faults);
      final AtomicReference<Path> superseded = new AtomicReference<>();
      try (ResourceReplacement replacement = database.beginResourceReplacement(TARGET)) {
        stage(database, replacement.stagedResourceName(), NEW);
        try (MockedStatic<DurableFiles> files = mockStatic(DurableFiles.class, CALLS_REAL_METHODS)) {
          files.when(() -> DurableFiles.rename(any(Path.class), any(Path.class))).thenAnswer(invocation -> {
            final Path source = invocation.getArgument(0);
            if (ReplacementNames.isSupersededName(source.getFileName().toString())) {
              superseded.set(source);
              throw new IOException("injected superseded removal failure");
            }
            return invocation.callRealMethod();
          });
          assertThrows(SirixIOException.class, replacement::publish);
        }
      }
      assertNotNull(superseded.get());
      assertFenceRefusesBarrier(superseded.get());
      try (ResourceSession<?, ?> session = database.beginResourceSession(TARGET)) {
        commitNextValue(session, Model.JSON, 2, "healthy");
      }
    }
  }

  @Test
  @Verifies("TXN-705")
  void failedCreationCleanupRetainsItsFence() {
    createDatabase(Model.JSON, databasePath);
    try (ForceFaults faults = ForceFaults.install(databasePath);
        Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      try (MockedStatic<DurableFiles> files = mockStatic(DurableFiles.class, CALLS_REAL_METHODS)) {
        files.when(() -> DurableFiles.rename(eq(resourceDirectory(TARGET)), any(Path.class)))
             .thenThrow(new IOException("injected creation cleanup failure"));
        faults.arm(1, Loss.KEPT);
        assertThrows(CommitOutcomeUnknownException.class,
            () -> createResource(database, TARGET, StorageType.FILE_CHANNEL));
      }
      assertWriterRefused(database, TARGET, faults);
    }
  }

  /**
   * Clause 3: a resource whose first commit is uncertain has published nothing. It does not open, and
   * the repair of an interrupted first commit neither empties nor forces its files.
   */
  @ParameterizedTest
  @CsvSource({"2, KEPT", "2, LOST", "3, KEPT", "4, KEPT"})
  @Verifies("TXN-705")
  void anUncertainFirstCommitIsNotRepairedWhileItsFenceStands(final int barrier, final Loss loss) {
    createDatabase(Model.JSON, databasePath);
    try (ForceFaults faults = ForceFaults.install(databasePath);
        Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      try (MockedStatic<DurableFiles> files = mockStatic(DurableFiles.class, CALLS_REAL_METHODS)) {
        files.when(() -> DurableFiles.rename(eq(resourceDirectory(TARGET)), any(Path.class)))
             .thenThrow(new IOException("injected creation cleanup failure"));
        faults.arm(barrier, loss);
        assertThrows(CommitOutcomeUnknownException.class,
            () -> createResource(database, TARGET, StorageType.FILE_CHANNEL));
      }
      final Path data = resourceDirectory(TARGET).resolve(ResourceConfiguration.ResourcePaths.DATA.getPath());
      final Map<String, Long> sizes = fileSizes(data);
      assertTrue(sizes.values().stream().allMatch(size -> size > 0), sizes::toString);
      final CommitOutcomeUnknownException refusal =
          assertThrows(CommitOutcomeUnknownException.class, () -> database.beginResourceSession(TARGET));
      assertTrue(refusal.isRefusal());
      assertEquals(0, refusal.getRevision());
      assertEquals(1, refusal.getSuppressed().length, "the refusal carries why the files did not open");
      assertInstanceOf(RuntimeException.class, refusal.getSuppressed()[0]);
      assertEquals(sizes, fileSizes(data));
      assertEquals(0, faults.barriersAfterFailure());

      database.removeResource(TARGET);
      stage(database, TARGET, NEW);
    }
    assertSurvivesReopen(NEW, 1);
  }

  /**
   * The precondition of a conditional publish is compared with the published head, not with the
   * uncertain one the beacons name.
   */
  @Test
  @Verifies("TXN-705")
  void aConditionalPublishComparesWithThePublishedHeadOfAFencedTarget() {
    createDatabase(Model.JSON, databasePath);
    try (ForceFaults faults = ForceFaults.install(databasePath);
        Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      stage(database, TARGET, OLD);
      final int head;
      final long incarnation;
      try (ResourceSession<?, ?> session = database.beginResourceSession(TARGET)) {
        head = session.getMostRecentRevisionNumber();
        incarnation = session.getResourceConfig().getIncarnationId();
        // The second barrier follows the write of the beacons.
        faults.arm(2, Loss.KEPT);
        assertThrows(CommitOutcomeUnknownException.class, () -> commitNextValue(session, Model.JSON, 2, "uncertain"));
      }
      try (ResourceReplacement replacement = database.beginResourceReplacement(TARGET)) {
        stage(database, replacement.stagedResourceName(), NEW);
        final SirixPreconditionFailedException refusal =
            assertThrows(SirixPreconditionFailedException.class, () -> replacement.publish(incarnation, head + 1));
        assertEquals(head, refusal.getHeadRevision(), "the refusal names the published head");
        replacement.publish(incarnation, head);
      }
      try (ResourceSession<?, ?> session = database.beginResourceSession(TARGET)) {
        assertEquals(NEW, firstValue(session));
        commitNextValue(session, Model.JSON, 2, "next");
      }
    }
  }

  private static Map<String, Long> fileSizes(final Path directory) {
    final Map<String, Long> sizes = new TreeMap<>();
    for (final File file : requireNonNull(directory.toFile().listFiles())) {
      sizes.put(file.getName(), file.length());
    }
    return sizes;
  }

  /**
   * The fence of the replaced resource goes with it: the published content is another resource, whose
   * writer is admitted, and nothing is left fenced under any name the replacement used.
   */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  @Verifies("TXN-705")
  void aPublishedReplacementLeavesNoFenceBehind(final boolean uncertainTarget) {
    createDatabase(Model.JSON, databasePath);
    try (ForceFaults faults = ForceFaults.install(databasePath)) {
      try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
        stage(database, TARGET, OLD);
        if (uncertainTarget) {
          failNextCommit(database, TARGET, faults);
        }
        final Set<Path> names = new HashSet<>(Set.of(resourceDirectory(TARGET)));
        try (ResourceReplacement replacement = database.beginResourceReplacement(TARGET);
            MockedStatic<DurableFiles> files = mockStatic(DurableFiles.class, CALLS_REAL_METHODS)) {
          stage(database, replacement.stagedResourceName(), NEW);
          files.when(() -> DurableFiles.rename(any(Path.class), any(Path.class))).thenAnswer(rename -> {
            names.add(rename.getArgument(0));
            names.add(rename.getArgument(1));
            return rename.callRealMethod();
          });
          replacement.publish();
        }
        assertEquals(4, names.size(), "target, staged, superseded and tombstone: " + names);
        for (final Path name : names) {
          final DurabilityFence fence = fenceOf(name);
          assertFalse(fence.isFenced(), "an unknown outcome is left under " + name);
          assertNull(fence.failedBarrier(), "a failed barrier is left under " + name);
        }
        try (ResourceSession<?, ?> session = database.beginResourceSession(TARGET)) {
          commitNextValue(session, Model.JSON, 2, "next");
        }
      }
      assertSurvivesReopen(NEW, 2);
    }
  }

  /** The fence of a derived companion follows it aside and back when the paired publication fails. */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  @Verifies("TXN-705")
  void aFailedPairedPublicationRetainsTheCompanionsFence(final boolean afterSourceMove) {
    createDatabase(Model.JSON, databasePath);
    createPairedTarget();
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      final Path companion = resourceDirectory(TARGET + DerivedIndexMaintainer.SUFFIX);
      latchUnknownOutcome(companion);
      try (ResourceReplacement replacement = database.beginResourceReplacement(TARGET)) {
        final String staged = replacement.stagedResourceName();
        stage(database, staged, NEW);
        try (MockedStatic<DurableFiles> files = mockStatic(DurableFiles.class, CALLS_REAL_METHODS)) {
          files.when(() -> DurableFiles.rename(resourceDirectory(staged), resourceDirectory(TARGET)))
               .thenAnswer(rename -> {
                 if (afterSourceMove) {
                   rename.callRealMethod();
                 }
                 throw new IOException("injected paired source move failure");
               });
          assertThrows(SirixIOException.class, replacement::publish);
          files.verify(() -> DurableFiles.rename(eq(companion), any(Path.class)), atLeastOnce());
        }
      }
      assertTrue(Files.exists(companion), "the companion is back under its name");
      assertFenceRefusesBarrier(companion);
      assertTrue(fenceOf(companion).isFenced());
    }
    assertSurvivesReopen(OLD, 1);
  }

  /**
   * A staged resource whose companion has an unknown outcome is no more publishable than its source.
   */
  @Test
  @Verifies("TXN-705")
  void anUncertainStagedCompanionCannotPublish() {
    createDatabase(Model.JSON, databasePath);
    createPairedTarget();
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      try (ResourceReplacement replacement = database.beginResourceReplacement(TARGET)) {
        final String staged = replacement.stagedResourceName();
        stage(database, staged, NEW);
        stage(database, "new-companion", "new-derived");
        renameResource("new-companion", staged + DerivedIndexMaintainer.SUFFIX);
        latchUnknownOutcome(resourceDirectory(staged + DerivedIndexMaintainer.SUFFIX));
        try (MockedStatic<DurableFiles> files = mockStatic(DurableFiles.class, CALLS_REAL_METHODS)) {
          assertTrue(assertThrows(CommitOutcomeUnknownException.class, replacement::publish).isRefusal());
          files.verify(() -> DurableFiles.rename(any(Path.class), any(Path.class)), never());
        }
        assertNull(ReplacementNames.readPublishMarker(resourceDirectory(TARGET)));
        assertNull(ReplacementNames.readPublishMarker(resourceDirectory(staged)));
      }
    }
    assertSurvivesReopen(OLD, 1);
    assertNoLeftovers();
  }

  /** A target with a companion under the derived name, built from two ordinary resources. */
  private void createPairedTarget() {
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      stage(database, TARGET, OLD);
      stage(database, "old-companion", "old-derived");
    }
    renameResource("old-companion", TARGET + DerivedIndexMaintainer.SUFFIX);
  }

  private static DurabilityFence fenceOf(final Path resource) {
    return DurabilityFence.of(resource.resolve(ResourceConfiguration.ResourcePaths.DATA.getPath()));
  }

  private static void latchUnknownOutcome(final Path resource) {
    fenceOf(resource).commitOutcomeUnknown("database", resource.getFileName().toString(), 2, 1L, new UberPage(2),
        new IOException("injected force failure"));
  }

  private static void assertFenceRefusesBarrier(final Path resource) {
    final FileChannel device = mock(FileChannel.class);
    final FileChannel guarded = DurabilityFence.of(resource.resolve("data")).guard(device, false);
    assertThrows(BarrierRefusedException.class, () -> guarded.force(true));
    try {
      verify(device, never()).force(anyBoolean());
    } catch (final IOException failure) {
      throw new AssertionError(failure);
    }
  }

  private static void failNextCommit(final Database<? extends ResourceSession<?, ?>> database, final String resource,
      final ForceFaults faults) {
    try (ResourceSession<?, ?> session = database.beginResourceSession(resource)) {
      faults.arm(1, Loss.KEPT);
      assertThrows(CommitOutcomeUnknownException.class, () -> commitNextValue(session, Model.JSON, 2, "uncertain"));
    }
  }

  private static void assertWriterRefused(final Database<? extends ResourceSession<?, ?>> database,
      final String resource, final ForceFaults faults) {
    final int barriers = faults.barriers();
    try (ResourceSession<?, ?> session = database.beginResourceSession(resource)) {
      assertTrue(assertThrows(CommitOutcomeUnknownException.class, session::beginNodeTrx).isRefusal());
    }
    assertEquals(barriers, faults.barriers());
  }

  @Test
  void failedRestorationRefusesAccessUntilReopen() {
    createDatabase(Model.JSON, databasePath);
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      stage(database, TARGET, OLD);
      try (ResourceReplacement replacement = database.beginResourceReplacement(TARGET)) {
        stage(database, replacement.stagedResourceName(), NEW);
        final IOException publicationFailure = new IOException("injected publication failure");
        final IOException restorationFailure = new IOException("injected restoration failure");
        try (MockedStatic<DurableFiles> files = mockStatic(DurableFiles.class, CALLS_REAL_METHODS)) {
          files.when(() -> DurableFiles.rename(any(Path.class), eq(resourceDirectory(TARGET))))
               .thenThrow(publicationFailure, restorationFailure);
          final SirixIOException failure;
          try {
            failure = assertThrows(SirixIOException.class, replacement::publish);
          } finally {
            files.verify(() -> DurableFiles.rename(any(Path.class), eq(resourceDirectory(TARGET))),
                times(2).description("publication and restoration injections must both run"));
          }
          assertSame(publicationFailure, failure.getCause(), "retain the original publication failure");
          assertEquals(1, failure.getSuppressed().length, "retain the subsequent restoration failure too");
          assertSame(restorationFailure, failure.getSuppressed()[0].getCause());
        }
      }
      assertThrows(IllegalStateException.class, database::listResources);
      assertThrows(IllegalStateException.class, () -> database.beginResourceSession(TARGET));
      assertThrows(IllegalStateException.class, () -> database.existsResource(TARGET));
      assertThrows(IllegalStateException.class, () -> database.getResourceID(TARGET));
      assertThrows(IllegalStateException.class,
          () -> database.createResource(ResourceConfiguration.newBuilder(TARGET).build()));
    }
    assertSurvivesReopen(NEW, 1);
  }

  /** TXN-405: a live source-move failure restores the old source and its companion together. */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aFailedPairedPublicationRestoresTheOldPair(final boolean afterSourceMove) {
    createDatabase(Model.JSON, databasePath);
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      stage(database, TARGET, OLD);
      stage(database, "old-companion", "old-derived");
    }
    // The companion's persisted content is an independent oracle, as in the split-move fixtures.
    renameResource("old-companion", TARGET + "$derived");
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      try (ResourceReplacement replacement = database.beginResourceReplacement(TARGET)) {
        final String staged = replacement.stagedResourceName();
        stage(database, staged, NEW);
        stage(database, "new-companion", "new-derived");
        renameResource("new-companion", staged + "$derived");
        try (MockedStatic<DurableFiles> files = mockStatic(DurableFiles.class, CALLS_REAL_METHODS)) {
          files.when(() -> DurableFiles.rename(resourceDirectory(staged), resourceDirectory(TARGET)))
               .thenAnswer(call -> {
                 if (afterSourceMove) {
                   call.callRealMethod();
                 }
                 throw new IOException("injected paired source move failure");
               });
          assertAll(() -> assertThrows(SirixIOException.class, replacement::publish),
              () -> files.verify(() -> DurableFiles.rename(resourceDirectory(staged), resourceDirectory(TARGET)),
                  atLeastOnce().description("the paired source-move injection never ran")));
        }
      }
      try (ResourceSession<?, ?> session = database.beginResourceSession(TARGET)) {
        assertEquals(OLD, firstValue(session));
      }
      assertEquals(Set.of(TARGET), resourceNames(database));
      assertFalse(Files.exists(resourceDirectory(TARGET).resolve(ReplacementNames.PUBLISH_MARKER_FILE)),
          "TXN-405: a completed restoration must remove its publication record before returning");
    }
    assertSurvivesReopen(OLD, 1);
    renameResource(TARGET + "$derived", "observed");
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath);
        ResourceSession<?, ?> companion = database.beginResourceSession("observed")) {
      assertEquals("old-derived", firstValue(companion));
    }
    assertNoLeftovers();
  }

  /** TXN-405: failed companion rollback refuses live access and retains a recoverable new pair. */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aFailedCompanionRollbackRequiresReopen(final boolean afterSourceMove) {
    createDatabase(Model.JSON, databasePath);
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      stage(database, TARGET, OLD);
      stage(database, "old-companion", "old-derived");
    }
    renameResource("old-companion", TARGET + "$derived");
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      try (ResourceReplacement replacement = database.beginResourceReplacement(TARGET)) {
        final String staged = replacement.stagedResourceName();
        stage(database, staged, NEW);
        stage(database, "new-companion", "new-derived");
        renameResource("new-companion", staged + "$derived");
        final IOException sourceFailure = new IOException("injected source move failure");
        final IOException rollbackFailure = new IOException("injected companion rollback failure");
        try (MockedStatic<DurableFiles> files = mockStatic(DurableFiles.class, CALLS_REAL_METHODS)) {
          files.when(() -> DurableFiles.rename(resourceDirectory(staged), resourceDirectory(TARGET)))
               .thenAnswer(call -> {
                 if (afterSourceMove) {
                   call.callRealMethod();
                 }
                 throw sourceFailure;
               });
          files.when(
              () -> DurableFiles.rename(resourceDirectory(TARGET + "$derived"), resourceDirectory(staged + "$derived")))
               .thenThrow(rollbackFailure);
          final SirixIOException failure;
          try {
            failure = assertThrows(SirixIOException.class, replacement::publish);
          } finally {
            assertAll(
                () -> files.verify(() -> DurableFiles.rename(resourceDirectory(staged), resourceDirectory(TARGET)),
                    atLeastOnce().description("the source-move injection never ran")),
                () -> files.verify(
                    () -> DurableFiles.rename(resourceDirectory(TARGET + "$derived"),
                        resourceDirectory(staged + "$derived")),
                    atLeastOnce().description("the companion rollback injection never ran")));
          }
          assertSame(sourceFailure, failure.getCause());
          assertEquals(1, failure.getSuppressed().length, "the failed rollback must remain diagnosable");
          assertSame(rollbackFailure, failure.getSuppressed()[0].getCause());
        }
      }
      assertThrows(IllegalStateException.class, database::listResources);
      assertThrows(IllegalStateException.class, () -> database.beginResourceSession(TARGET));
    }
    assertSurvivesReopen(NEW, 1);
    renameResource(TARGET + "$derived", "observed");
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath);
        ResourceSession<?, ?> companion = database.beginResourceSession("observed")) {
      assertEquals("new-derived", firstValue(companion));
    }
    assertNoLeftovers();
  }

  @Test
  @Timeout(value = 2, unit = TimeUnit.MINUTES, threadMode = ThreadMode.SEPARATE_THREAD)
  void listingsCannotObserveTheGapBetweenPublicationRenames() throws Exception {
    createDatabase(Model.JSON, databasePath);
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      stage(database, TARGET, OLD);
      try (ResourceReplacement replacement = database.beginResourceReplacement(TARGET)) {
        stage(database, replacement.stagedResourceName(), NEW);
        final CompletableFuture<Set<String>> listed = new CompletableFuture<>();
        final CountDownLatch listingStarted = new CountDownLatch(1);
        final Thread listing = new Thread(() -> {
          try {
            listingStarted.countDown();
            listed.complete(resourceNames(database));
          } catch (final Throwable failure) {
            listed.completeExceptionally(failure);
          }
        });
        try (DurableFiles.Observation ignored = DurableFiles.observeBarriers(directory -> {
          if (directory.equals(dataDirectory()) && Files.notExists(resourceDirectory(TARGET))) {
            listing.start();
            // Thread states vary by platform; bounded, interruptible waits let @Timeout stop the test.
            assertThrows(TimeoutException.class, () -> {
              assertTrue(listingStarted.await(5, TimeUnit.SECONDS),
                  "the listing must start during the publication gap");
              listed.get(100, TimeUnit.MILLISECONDS);
            });
            assertFalse(listed.isDone(), "a listing must wait until publication resolves the target");
          }
        })) {
          replacement.publish();
        }
        assertEquals(Set.of(TARGET), listed.get(10, TimeUnit.SECONDS));
      }
    }
  }

  private void createEncryptedResource(final Database<? extends ResourceSession<?, ?>> database, final String name,
      final String value) {
    assertTrue(database.createResource(
        ResourceConfiguration.newBuilder(name)
                             .storageType(StorageType.FILE_CHANNEL)
                             .buildPathSummary(false)
                             .byteHandlerPipeline(new ByteHandlerPipeline(
                                 new Encryptor(database.getDatabaseConfig()
                                                       .getDatabaseFile()
                                                       .resolve(DatabaseConfiguration.DatabasePaths.DATA.getFile())
                                                       .resolve(name))))
                             .build()));
    try (ResourceSession<?, ?> session = database.beginResourceSession(name)) {
      commitFirstValue(session, Model.JSON, value);
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"", "ord"})
  void aTornDecisionWriteLeavesTheDatabaseOpenable(final String partial) {
    buildInterruptedPublish(InterruptedPublish.STAGED_WITHOUT_RECORD);
    final Path staged =
        resourceDirectories().stream()
                             .filter(path -> ReplacementNames.isStagedName(path.getFileName().toString()))
                             .findFirst()
                             .orElseThrow();
    final AssertionError crash = new AssertionError("interrupted decision write");
    try (MockedStatic<Files> files = mockStatic(Files.class, CALLS_REAL_METHODS)) {
      files.when(() -> Files.writeString(any(Path.class), any(CharSequence.class), eq(StandardCharsets.UTF_8),
          any(OpenOption[].class))).thenAnswer(call -> {
            Files.write(call.getArgument(0, Path.class), partial.getBytes(StandardCharsets.UTF_8));
            throw crash;
          });
      assertAll(() -> assertThrows(AssertionError.class, () -> ReplacementNames.writePublishMarker(staged, TARGET)),
          () -> files.verify(() -> Files.writeString(any(Path.class), any(CharSequence.class),
              eq(StandardCharsets.UTF_8), any(OpenOption[].class)),
              atLeastOnce().description("the torn decision-write injection never ran")));
    }
    assertSurvivesReopen(OLD, 1);
    assertNoLeftovers();
  }

  /** TXN-405 / TXN-616: a failed decision barrier preserves the old history. */
  @Test
  void aFailedDecisionBarrierLeavesTheOldResourceIntact() {
    createDatabase(Model.JSON, databasePath);
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      stage(database, TARGET, OLD);
      try (ResourceReplacement replacement = database.beginResourceReplacement(TARGET)) {
        stage(database, replacement.stagedResourceName(), NEW);
        try (MockedStatic<DurableFiles> files = mockStatic(DurableFiles.class, CALLS_REAL_METHODS)) {
          files.when(() -> DurableFiles.forceFile(any(Path.class)))
               .thenThrow(new SirixIOException("injected decision barrier failure"));
          assertAll(() -> assertThrows(SirixIOException.class, replacement::publish),
              () -> files.verify(() -> DurableFiles.forceFile(any(Path.class)),
                  atLeastOnce().description("the decision-barrier injection never ran")));
        }
        try (ResourceSession<?, ?> session = database.beginResourceSession(TARGET)) {
          assertEquals(OLD, firstValue(session), "the decision was not durable, so publication must not begin");
          assertEquals(1, session.getMostRecentRevisionNumber());
        }
      }
    }
    assertSurvivesReopen(OLD, 1);
    assertNoLeftovers();
  }

  /** TXN-405: cleanup failure after publication does not roll the already published history back. */
  @Test
  void aFailedPublishedMarkerBarrierKeepsTheNewHistory() throws IOException {
    createDatabase(Model.JSON, databasePath);
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      stage(database, TARGET, OLD);
      final Path published = resourceDirectory(TARGET).toRealPath();
      try (ResourceReplacement replacement = database.beginResourceReplacement(TARGET)) {
        stage(database, replacement.stagedResourceName(), NEW);
        try (MockedStatic<DurableFiles> files = mockStatic(DurableFiles.class, CALLS_REAL_METHODS)) {
          files.when(() -> DurableFiles.syncDirectory(published))
               .thenThrow(new SirixIOException("injected published marker barrier failure"));
          assertAll(() -> assertThrows(SirixIOException.class, replacement::publish),
              () -> files.verify(() -> DurableFiles.syncDirectory(published),
                  atLeastOnce().description("the published-marker barrier injection never ran")));
        }
      }
      try (ResourceSession<?, ?> session = database.beginResourceSession(TARGET)) {
        assertEquals(NEW, firstValue(session), "the history was published before cleanup failed");
        assertEquals(1, session.getMostRecentRevisionNumber());
      }
    }
    assertSurvivesReopen(NEW, 1);
    assertNoLeftovers();
  }

  @Test
  void anUnreadableRecoveryDirectoryRefusesAdmissionUntilItCanBeScanned() {
    buildInterruptedPublish(InterruptedPublish.RECORDED_AFTER_THE_MOVE);
    try (MockedStatic<Files> files = mockStatic(Files.class, CALLS_REAL_METHODS)) {
      files.when(() -> Files.list(dataDirectory())).thenThrow(new AccessDeniedException(dataDirectory().toString()));
      assertAll(() -> assertThrows(SirixIOException.class, () -> {
        try (Database<? extends ResourceSession<?, ?>> ignored = open(Model.JSON, databasePath)) {
          throw new AssertionError("unresolved database must not be admitted");
        }
      }), () -> files.verify(() -> Files.list(dataDirectory()),
          atLeastOnce().description("the directory-scan injection never ran")));
    }
    assertSurvivesReopen(NEW, 1);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  @Timeout(value = 2, unit = TimeUnit.MINUTES, threadMode = ThreadMode.SEPARATE_THREAD)
  void replacementLifecycleLetsAdmittedCallbacksReadMetadata(final boolean publish) throws Exception {
    createDatabase(Model.JSON, databasePath);
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      stage(database, TARGET, OLD);
      stage(database, "other", OLD);
      final CountDownLatch ready = new CountDownLatch(1);
      final CountDownLatch invoke = new CountDownLatch(1);
      final CountDownLatch entered = new CountDownLatch(1);
      final CountDownLatch inspect = new CountDownLatch(1);
      final CompletableFuture<Void> changed = new CompletableFuture<>();
      final CompletableFuture<Void> read = new CompletableFuture<>();
      final AtomicInteger delivered = new AtomicInteger();
      final Set<Integer> deliveredRevisions = new HashSet<>();
      final Thread lifecycle = new Thread(() -> {
        try (ResourceReplacement replacement = database.beginResourceReplacement(TARGET)) {
          stage(database, replacement.stagedResourceName(), NEW);
          final ResourceSession<?, ?> retained = database.beginResourceSession(replacement.stagedResourceName());
          ready.countDown();
          invoke.await();
          if (publish) {
            replacement.publish();
          } else {
            replacement.close();
          }
          assertTrue(retained.isClosed());
          changed.complete(null);
        } catch (final Throwable failure) {
          changed.completeExceptionally(failure);
        }
      });
      lifecycle.start();
      try (ResourceSession<?, ?> other = database.beginResourceSession("other")) {
        assertTrue(ready.await(10, TimeUnit.SECONDS));
        final AbstractResourceSession<?, ?> notifications = (AbstractResourceSession<?, ?>) other;
        final int firstRevision = other.getMostRecentRevisionNumber() + 1;
        notifications.addRevisionListener(revision -> {
          try {
            deliveredRevisions.add(revision);
            if (delivered.getAndIncrement() == 0) {
              entered.countDown();
              assertTrue(inspect.await(10, TimeUnit.SECONDS));
            }
            assertTrue(database.existsResource(TARGET));
            assertEquals(Set.of(TARGET, "other"), resourceNames(database));
            assertThrows(IllegalStateException.class, () -> database.beginResourceReplacement("other"));
            read.complete(null);
          } catch (final Throwable failure) {
            read.completeExceptionally(failure);
          }
        });
        InMemoryLifetimeFixture.commitNextValue(other, Model.JSON, 2, "next");
        assertTrue(entered.await(10, TimeUnit.SECONDS));
        InMemoryLifetimeFixture.commitNextValue(other, Model.JSON, 2, "queued");
        invoke.countDown();
        while (!changed.isDone() && lifecycle.getState() != Thread.State.TIMED_WAITING) {
          Thread.yield();
        }
        assertFalse(changed.isDone());
        inspect.countDown();
        read.get(10, TimeUnit.SECONDS);
        changed.get(10, TimeUnit.SECONDS);
        for (int revision = firstRevision; revision <= other.getMostRecentRevisionNumber(); revision++) {
          assertTrue(deliveredRevisions.contains(revision), "every published revision must reach the listener");
        }
      } finally {
        invoke.countDown();
        inspect.countDown();
        lifecycle.join(10000);
      }
      try (ResourceSession<?, ?> session = database.beginResourceSession(TARGET)) {
        assertEquals(publish
            ? NEW
            : OLD, firstValue(session));
      }
    }
  }

  @ParameterizedTest
  @MethodSource("splitCompanionCases")
  void splitCompanionMovesAreResolvedBeforePublication(final int cut, final boolean oldCompanion,
      final boolean newCompanion) {
    createDatabase(Model.JSON, databasePath);
    final String staged = ReplacementNames.stagedName(TARGET);
    final String superseded = ReplacementNames.supersededName(TARGET);
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      stage(database, TARGET, OLD);
      stage(database, "pending", NEW);
      if (oldCompanion) {
        stage(database, "old-companion", "old-derived");
      }
      if (newCompanion) {
        stage(database, "new-companion", "new-derived");
      }
    }
    if (oldCompanion) {
      renameResource("old-companion", TARGET + DerivedIndexMaintainer.SUFFIX);
    }
    if (newCompanion) {
      renameResource("new-companion", "pending" + DerivedIndexMaintainer.SUFFIX);
    }
    renameResource("pending", staged);
    ReplacementNames.writePublishMarker(resourceDirectory(staged), TARGET);
    ReplacementNames.writePublishMarker(resourceDirectory(TARGET), TARGET);
    if (cut == 0) {
      if (oldCompanion) {
        renameResource(TARGET + DerivedIndexMaintainer.SUFFIX, superseded + DerivedIndexMaintainer.SUFFIX);
      }
    } else {
      renameResource(TARGET, superseded);
      if (cut == 1 && newCompanion) {
        renameResource(staged + DerivedIndexMaintainer.SUFFIX, TARGET + DerivedIndexMaintainer.SUFFIX);
      } else if (cut == 2 && oldCompanion) {
        renameResource(superseded + DerivedIndexMaintainer.SUFFIX, TARGET + DerivedIndexMaintainer.SUFFIX);
      }
    }
    assertSurvivesReopen(NEW, 1);
    assertNoLeftovers();
    assertEquals(newCompanion, Files.exists(resourceDirectory(TARGET + DerivedIndexMaintainer.SUFFIX)));
    if (newCompanion) {
      renameResource(TARGET + DerivedIndexMaintainer.SUFFIX, "observed");
      try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath);
          ResourceSession<?, ?> session = database.beginResourceSession("observed")) {
        assertEquals("new-derived", firstValue(session));
      }
    }
  }

  private static Stream<Arguments> splitCompanionCases() {
    return Stream.of(0, 1, 2)
                 .flatMap(cut -> Stream.of(Arguments.of(cut, false, false), Arguments.of(cut, false, true),
                     Arguments.of(cut, true, false), Arguments.of(cut, true, true)));
  }

  /** TXN-405: restoring the only surviving source must first recover its displaced companion. */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void restorationReattachesTheRecordedCompanion(final boolean displaced) {
    createDatabase(Model.JSON, databasePath);
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      stage(database, TARGET, OLD);
      stage(database, "old-companion", "old-derived");
    }
    // As in the split-publication cases, plain persisted content isolates relocation from maintenance.
    renameResource("old-companion", TARGET + DerivedIndexMaintainer.SUFFIX);
    final UUID companionId =
        ResourceConfiguration.deserialize(resourceDirectory(TARGET + DerivedIndexMaintainer.SUFFIX)).resourceUuid;
    final String superseded = ReplacementNames.supersededName(TARGET);
    renameResource(TARGET, superseded);
    if (displaced) {
      renameResource(superseded + DerivedIndexMaintainer.SUFFIX, TARGET + DerivedIndexMaintainer.SUFFIX);
    }
    assertSurvivesReopen(OLD, 1);
    try (Database<JsonResourceSession> database = openInternalDatabase();
        ResourceSession<?, ?> companion = database.beginResourceSession(TARGET + DerivedIndexMaintainer.SUFFIX)) {
      assertEquals(companionId, companion.getResourceConfig().resourceUuid);
      assertEquals(1, companion.getMostRecentRevisionNumber(),
          "the recorded durable companion history must survive restoration");
      assertEquals("old-derived", firstValue(companion));
    }
    assertNoLeftovers();
  }

  /**
   * TXN-405 refuses a missing recorded companion instead of publishing or rebuilding a partial
   * family.
   */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void recoveryRefusesAMissingRecordedCompanion(final boolean restoring) {
    buildInterruptedPublish(restoring
        ? InterruptedPublish.SUPERSEDED_ALONE
        : InterruptedPublish.RECORDED_AFTER_THE_MOVE, false, TARGET, true, true);
    final Path source = resourceDirectories().stream()
                                             .filter(path -> restoring
                                                 ? ReplacementNames.isSupersededName(path.getFileName().toString())
                                                 : ReplacementNames.isStagedName(path.getFileName().toString()))
                                             .filter(path -> !DerivedIndexMaintainer.isDerivedResourceName(
                                                 path.getFileName().toString()))
                                             .findFirst()
                                             .orElseThrow();
    SirixFiles.recursiveRemove(source.resolveSibling(source.getFileName() + DerivedIndexMaintainer.SUFFIX));
    assertThrows(SirixIOException.class, () -> {
      try (Database<? extends ResourceSession<?, ?>> ignored = open(Model.JSON, databasePath)) {
        throw new AssertionError("recovery must refuse a source whose recorded companion is missing");
      }
    });
    assertTrue(Files.exists(source), "refused recovery must preserve the surviving source history");
    assertFalse(Files.exists(resourceDirectory(TARGET)), "refused recovery must not admit a partial family");
  }

  /**
   * TXN-405's zero-retention contract applies to paths displaced during replay as well as publish.
   */
  @ParameterizedTest
  @EnumSource(value = StorageType.class, names = {"FILE_CHANNEL", "MEMORY_MAPPED"})
  void replayReleasesTheDisplacedCompanionsCachedMetadata(final StorageType storageType) {
    createDatabase(Model.JSON, databasePath);
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      for (final String name : List.of(TARGET, "pending", "old-companion")) {
        createResource(database, name, storageType);
        try (ResourceSession<?, ?> session = database.beginResourceSession(name)) {
          commitFirstValue(session, Model.JSON, name);
        }
      }
    }
    renameResource("old-companion", TARGET + DerivedIndexMaintainer.SUFFIX);
    final String staged = ReplacementNames.stagedName(TARGET);
    final String superseded = ReplacementNames.supersededName(TARGET);
    renameResource("pending", staged);
    ReplacementNames.writePublishMarker(resourceDirectory(TARGET), TARGET);
    ReplacementNames.writePublishMarker(resourceDirectory(staged), TARGET);
    renameResource(TARGET + DerivedIndexMaintainer.SUFFIX, superseded + DerivedIndexMaintainer.SUFFIX);
    final Path displacedMetadata = resourceDirectory(superseded + DerivedIndexMaintainer.SUFFIX).resolve(
        ResourceConfiguration.ResourcePaths.DATA.getPath()).resolve(IOStorage.FILENAME);
    try (Database<JsonResourceSession> database = openInternalDatabase()) {
      final ResourceConfiguration config =
          ResourceConfiguration.deserialize(resourceDirectory(superseded + DerivedIndexMaintainer.SUFFIX));
      final IOStorage storage = StorageType.getStorage(config);
      try {
        assertEquals(1, storage.getOpeningUberPage().getRevisionNumber());
      } finally {
        storage.close();
      }
      assertTrue(StorageType.REVISION_INDEX_REPOSITORY.containsKey(displacedMetadata),
          "positive control: replay starts with one metadata owner under the displaced path");
      ((LocalDatabase<?, ?>) database).recoverInterruptedReplacements();
      assertFalse(StorageType.REVISION_INDEX_REPOSITORY.containsKey(displacedMetadata),
          "zero metadata owners may remain under a retired replacement path");
      try (ResourceSession<?, ?> target = database.beginResourceSession(TARGET)) {
        assertEquals("pending", firstValue(target));
      }
    }
    assertNoLeftovers();
  }

  @ParameterizedTest
  @MethodSource("companionPublishStates")
  void interruptedPublicationPreservesTheConfiguredCompanion(final InterruptedPublish state, final boolean oldCompanion,
      final boolean newCompanion) {
    final BuiltPublish expected = buildInterruptedPublish(state, false, TARGET, oldCompanion, newCompanion);
    for (int reopen = 0; reopen < 2; reopen++) {
      try (Database<? extends ResourceSession<?, ?>> recovered = open(Model.JSON, databasePath)) {
        assertEquals(Set.of(TARGET), resourceNames(recovered));
        final Path companion = resourceDirectory(TARGET + DerivedIndexMaintainer.SUFFIX);
        assertEquals(expected.companion() != null, Files.exists(companion));
        if (expected.companion() != null) {
          assertEquals(expected.companion(), ResourceConfiguration.deserialize(companion).resourceUuid,
              "recovery must retain the original durable companion, without rebuilding it");
          try (Database<JsonResourceSession> database = openInternalDatabase();
              ResourceSession<?, ?> session = database.beginResourceSession(TARGET + DerivedIndexMaintainer.SUFFIX)) {
            assertEquals(expected.companionRevisions(), session.getMostRecentRevisionNumber());
          }
        }
      }
      assertNoLeftovers();
    }
    assertSurvivesReopen(expected.value(), 1);
  }

  @Test
  void aLivePublicationCapturesCurrentOwnershipAfterEarlierCleanupFailure() {
    createDatabase(Model.JSON, databasePath);
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      assertTrue(database.createResource(ResourceConfiguration.newBuilder(TARGET)
                                                              .validTimePaths("lo", "hi")
                                                              .storageType(StorageType.FILE_CHANNEL)
                                                              .build()));
      try (ResourceSession<?, ?> source = database.beginResourceSession(TARGET)) {
        commitFirstValue(source, Model.JSON, OLD);
      }
      assertFalse(Files.exists(resourceDirectory(TARGET + DerivedIndexMaintainer.SUFFIX)));
      ReplacementNames.writePublishMarker(resourceDirectory(TARGET), TARGET);
      try (ResourceSession<?, ?> source = database.beginResourceSession(TARGET)) {
        ((AbstractResourceSession<?, ?>) source).enableDerivedIndexes();
      }
      assertTrue(Files.exists(resourceDirectory(TARGET + DerivedIndexMaintainer.SUFFIX)));
      try (ResourceReplacement replacement = database.beginResourceReplacement(TARGET)) {
        stage(database, replacement.stagedResourceName(), NEW);
        replacement.publish();
      }
      try (ResourceSession<?, ?> source = database.beginResourceSession(TARGET)) {
        assertEquals(NEW, firstValue(source));
        assertEquals(1, source.getMostRecentRevisionNumber());
      }
    }
    assertSurvivesReopen(NEW, 1);
    assertNoLeftovers();
  }

  @Test
  void aLaterReplacementCanFinishPartlyRemovedSupersededHistory() {
    createDatabase(Model.JSON, databasePath);
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      stageWithDerivedOwner(database, TARGET, OLD);
      try (ResourceReplacement replacement = database.beginResourceReplacement(TARGET)) {
        stage(database, replacement.stagedResourceName(), NEW);
        try (MockedStatic<DurableFiles> files = mockStatic(DurableFiles.class, CALLS_REAL_METHODS)) {
          files.when(() -> DurableFiles.rename(any(Path.class), any(Path.class))).thenAnswer(invocation -> {
            final Path from = invocation.getArgument(0);
            final String name = from.getFileName().toString();
            if (ReplacementNames.isSupersededName(name) && !DerivedIndexMaintainer.isDerivedResourceName(name)) {
              throw new IOException("injected superseded-source cleanup failure");
            }
            return invocation.callRealMethod();
          });
          assertAll(() -> assertThrows(SirixIOException.class, replacement::publish),
              () -> files.verify(() -> DurableFiles.rename(
                  argThat(path -> ReplacementNames.isSupersededName(path.getFileName().toString())
                      && !DerivedIndexMaintainer.isDerivedResourceName(path.getFileName().toString())),
                  any(Path.class)), atLeastOnce().description("the superseded cleanup injection never ran")));
        }
      }
      try (ResourceSession<?, ?> source = database.beginResourceSession(TARGET)) {
        assertEquals(NEW, firstValue(source));
      }
      try (ResourceReplacement replacement = database.beginResourceReplacement(TARGET)) {
        stage(database, replacement.stagedResourceName(), "last");
        replacement.publish();
      }
      try (ResourceSession<?, ?> source = database.beginResourceSession(TARGET)) {
        assertEquals("last", firstValue(source));
        assertEquals(1, source.getMostRecentRevisionNumber());
      }
    }
    assertSurvivesReopen("last", 1);
    assertNoLeftovers();
  }

  @Test
  void aMissingRecordedCompanionRefusesRecoveryWithoutPublishing() throws IOException {
    buildInterruptedPublish(InterruptedPublish.RECORDED_BEFORE_THE_MOVE, false, TARGET, false, true);
    final Path staged =
        resourceDirectories().stream()
                             .filter(path -> ReplacementNames.isStagedName(path.getFileName().toString())
                                 && !DerivedIndexMaintainer.isDerivedResourceName(path.getFileName().toString()))
                             .findFirst()
                             .orElseThrow();
    final Path companion = staged.resolveSibling(staged.getFileName() + DerivedIndexMaintainer.SUFFIX);
    final Path saved = databasePath.resolve("saved-companion");
    final Path oldData = resourceDirectory(TARGET).resolve(ResourceConfiguration.ResourcePaths.DATA.getPath())
                                                  .resolve(IOStorage.FILENAME);
    final byte[] before = Files.readAllBytes(oldData);
    Files.move(companion, saved, StandardCopyOption.ATOMIC_MOVE);
    assertThrows(SirixIOException.class, () -> {
      try (Database<? extends ResourceSession<?, ?>> ignored = open(Model.JSON, databasePath)) {
        throw new AssertionError("recovery must refuse a missing recorded companion");
      }
    });
    assertArrayEquals(before, Files.readAllBytes(oldData));
    Files.move(saved, companion, StandardCopyOption.ATOMIC_MOVE);
    assertSurvivesReopen(NEW, 1);
    assertNoLeftovers();
  }

  private static Stream<Arguments> companionPublishStates() {
    return Stream.of(InterruptedPublish.values())
                 .flatMap(state -> Stream.of(Arguments.of(state, false, false), Arguments.of(state, false, true),
                     Arguments.of(state, true, false), Arguments.of(state, true, true)));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void replacementPreservesExternalKeysWithTheSameResourceBasename(final boolean derived) {
    createDatabase(Model.JSON, databasePath);
    final Path keyOwner = databasePath.resolve("key-owner");
    createDatabase(Model.JSON, keyOwner);
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, keyOwner)) {
      createEncryptedResource(database, TARGET, OLD);
    }
    final Path external = keyOwner.resolve(DatabaseConfiguration.DatabasePaths.DATA.getFile()).resolve(TARGET);
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      stage(database, TARGET, OLD);
      try (ResourceReplacement replacement = database.beginResourceReplacement(TARGET)) {
        final ResourceConfiguration.Builder builder =
            ResourceConfiguration.newBuilder(replacement.stagedResourceName())
                                 .storageType(StorageType.FILE_CHANNEL)
                                 .buildPathSummary(false)
                                 .byteHandlerPipeline(new ByteHandlerPipeline(new Encryptor(external)));
        if (derived) {
          builder.validTimePaths("lo", "hi");
        }
        assertTrue(database.createResource(builder.build()));
        try (ResourceSession<?, ?> session = database.beginResourceSession(replacement.stagedResourceName())) {
          commitFirstValue(session, Model.JSON, NEW);
          if (derived) {
            ((AbstractResourceSession<?, ?>) session).enableDerivedIndexes();
          }
        }
        replacement.publish();
      }
    }
    assertSurvivesReopen(NEW, 1);
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath);
        ResourceSession<?, ?> session = database.beginResourceSession(TARGET)) {
      assertTrue(session.getResourceConfig().byteHandlePipeline.getComponents().contains(new Encryptor(external)));
    }
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, keyOwner);
        ResourceSession<?, ?> session = database.beginResourceSession(TARGET)) {
      assertEquals(OLD, firstValue(session));
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aFailedSupersededRecordLeavesTheOldHistoryReadable(final boolean installed) {
    createDatabase(Model.JSON, databasePath);
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      stage(database, TARGET, OLD);
      try (ResourceReplacement replacement = database.beginResourceReplacement(TARGET)) {
        stage(database, replacement.stagedResourceName(), NEW);
        final Path marker = resourceDirectory(TARGET).resolve(ReplacementNames.PUBLISH_MARKER_FILE);
        final Path temporary = resourceDirectory(TARGET).resolve(ReplacementNames.PUBLISH_MARKER_FILE + ".tmp");
        try (MockedStatic<DurableFiles> files = mockStatic(DurableFiles.class, CALLS_REAL_METHODS)) {
          files.when(() -> DurableFiles.replace(temporary, marker)).thenAnswer(invocation -> {
            if (installed) {
              invocation.callRealMethod();
            }
            throw new IOException("injected superseded record failure");
          });
          assertAll(() -> assertThrows(SirixIOException.class, replacement::publish),
              () -> files.verify(() -> DurableFiles.replace(temporary, marker),
                  atLeastOnce().description("the superseded-record injection never ran")));
          assertFalse(
              Files.exists(
                  resourceDirectory(replacement.stagedResourceName()).resolve(ReplacementNames.PUBLISH_MARKER_FILE)),
              "a staged decision must follow durable capture of the current old owner");
        }
      }
      try (ResourceSession<?, ?> session = database.beginResourceSession(TARGET)) {
        assertEquals(OLD, firstValue(session));
        assertEquals(1, session.getMostRecentRevisionNumber());
      }
    }
    assertSurvivesReopen(OLD, 1);
    assertNoLeftovers();
  }

  @ParameterizedTest
  @ValueSource(ints = {240, 247, 255})
  void everyAcceptedMaximumLengthNameCanBeReplaced(final int length) {
    final String target = "r".repeat(length);
    createDatabase(Model.JSON, databasePath);
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      if (length == 247) {
        stageWithDerivedOwner(database, target, OLD);
      } else {
        stage(database, target, OLD);
      }
      try (ResourceSession<?, ?> session = database.beginResourceSession(target)) {
        assertEquals(OLD, firstValue(session));
      }
      try (ResourceReplacement replacement = database.beginResourceReplacement(target)) {
        if (length == 247) {
          stageWithDerivedOwner(database, replacement.stagedResourceName(), NEW);
        } else {
          stage(database, replacement.stagedResourceName(), NEW);
        }
        replacement.publish();
      }
      try (ResourceSession<?, ?> session = database.beginResourceSession(target)) {
        assertEquals(NEW, firstValue(session));
        assertEquals(1, session.getMostRecentRevisionNumber());
      }
    }
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath);
        ResourceSession<?, ?> session = database.beginResourceSession(target)) {
      assertEquals(Set.of(target), resourceNames(database));
      assertEquals(NEW, firstValue(session));
    }
    assertNoLeftovers();
  }

  @ParameterizedTest
  @MethodSource("maximumLengthPublishStates")
  void interruptedReplacementSupportsTheMaximumAcceptedName(final InterruptedPublish state, final boolean derived) {
    final String target = "r".repeat(derived
        ? 247
        : 255);
    final String expected = buildInterruptedPublish(state, false, target, derived);
    for (int reopen = 0; reopen < 2; reopen++) {
      try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath);
          ResourceSession<?, ?> session = database.beginResourceSession(target)) {
        assertEquals(Set.of(target), resourceNames(database));
        assertEquals(expected, firstValue(session));
        assertEquals(1, session.getMostRecentRevisionNumber());
      }
    }
    assertNoLeftovers();
  }

  private static Stream<Arguments> maximumLengthPublishStates() {
    return Stream.of(InterruptedPublish.values())
                 .flatMap(state -> Stream.of(Arguments.of(state, false), Arguments.of(state, true)));
  }

  /** The states TXN-405's recovery table enumerates, each with the content it must resolve to. */
  enum InterruptedPublish {
    /** A staged resource, no publish record: the publish was never decided. */
    STAGED_WITHOUT_RECORD(OLD),
    /** A staged resource with a record, target present: the decision stands. */
    RECORDED_BEFORE_THE_MOVE(NEW),
    /** A staged resource with a record, target moved aside: the decision stands. */
    RECORDED_AFTER_THE_MOVE(NEW),
    /** The published resource plus the resource it superseded. */
    PUBLISHED_WITH_SUPERSEDED_LEFT(NEW),
    /** The superseded resource alone: nothing was published. */
    SUPERSEDED_ALONE(OLD), TARGET_WITH_RECORD(OLD),
    /** The published resource still carrying the record. */
    PUBLISHED_WITH_RECORD_LEFT(NEW),
    /** A staged resource whose own write was torn off mid-revision, with no record. */
    TORN_STAGED_WRITE(OLD);

    private final String expected;

    InterruptedPublish(final String expected) {
      this.expected = expected;
    }
  }

  /**
   * Implementation detail, not a spec clause: the names and the record this engine uses. Kept as a
   * separate, labelled test so the spec-level tests above do not depend on them.
   */
  @Test
  @Tag("implementation")
  void thePublishUsesHiddenNamesAndARecordThatDoesNotSurviveIt() {
    createDatabase(Model.JSON, databasePath);
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      createResource(database, TARGET, StorageType.FILE_CHANNEL);
      try (ResourceSession<?, ?> session = database.beginResourceSession(TARGET)) {
        commitFirstValue(session, Model.JSON, OLD);
      }
      try (ResourceReplacement replacement = database.beginResourceReplacement(TARGET)) {
        final String staged = replacement.stagedResourceName();
        assertTrue(ReplacementNames.isStagedName(staged), staged);
        assertFalse(ReplacementNames.isSupersededName(staged));
        assertFalse(ReplacementNames.isSupersededName(TARGET));
        final String superseded = ReplacementNames.supersededName(TARGET);
        assertTrue(ReplacementNames.isSupersededName(superseded));
        assertEquals(ReplacementNames.familyIdentity(TARGET), ReplacementNames.familyIdentity(superseded));
        assertNotEquals(staged, ReplacementNames.stagedName(TARGET), "each attempt owns a fresh staging name");
        assertNotEquals(superseded, ReplacementNames.supersededName(TARGET));
        assertEquals(ReplacementNames.familyIdentity(TARGET), ReplacementNames.familyIdentity(staged));
        stage(database, staged, NEW);
        ReplacementNames.writePublishMarker(resourceDirectory(staged), TARGET);
        assertEquals(TARGET, ReplacementNames.readPublishMarker(resourceDirectory(staged)));
        replacement.publish();
      }
      assertFalse(Files.exists(resourceDirectory(TARGET).resolve(ReplacementNames.PUBLISH_MARKER_FILE)),
          "the published resource must not keep the record");

      // This persisted protocol must never record a decision for unsupported staging.
      try (ResourceReplacement replacement = database.beginResourceReplacement(TARGET)) {
        final Path staged = resourceDirectory(replacement.stagedResourceName());
        createResource(database, replacement.stagedResourceName(), StorageType.IN_MEMORY);
        assertThrows(SirixUsageException.class, replacement::publish);
        assertFalse(Files.exists(staged.resolve(ReplacementNames.PUBLISH_MARKER_FILE)));
      }

      // Once live restoration succeeds, a crash must not replay the failed publication.
      try (ResourceReplacement replacement = database.beginResourceReplacement(TARGET)) {
        final Path staged = resourceDirectory(replacement.stagedResourceName());
        stage(database, replacement.stagedResourceName(), OLD);
        try (MockedStatic<DurableFiles> files = mockStatic(DurableFiles.class, CALLS_REAL_METHODS)) {
          files.when(() -> DurableFiles.rename(eq(staged), eq(resourceDirectory(TARGET))))
               .thenThrow(new IOException("injected publication failure"));
          assertAll(() -> assertThrows(SirixIOException.class, replacement::publish),
              () -> files.verify(() -> DurableFiles.rename(eq(staged), eq(resourceDirectory(TARGET))),
                  atLeastOnce().description("the publication injection never ran")));
        }
        assertFalse(Files.exists(staged.resolve(ReplacementNames.PUBLISH_MARKER_FILE)),
            "restoration must retract the decision before returning the failure");
      }
    }
  }

  /**
   * Clause 2: the published replacement is a new incarnation (FMT-209). The staged resource draws its
   * own incarnation id while the replaced resource is still complete and still carries its own, and
   * the published resource keeps exactly that drawn id across a cold reopen: the replacement neither
   * inherits the replaced identity nor draws again after the publish.
   *
   * <p>
   * The expected values come from the specification, not from the code: FMT-209 makes whole-resource
   * replacement a draw site and TXN-405 requires the new id to be durably published before any part
   * of the replaced resource is removed. A resource whose settings were copied from the replaced
   * resource, or whose id were drawn after the publish, fails this test.
   * </p>
   */
  @Test
  void aPublishedReplacementDrawsANewIncarnationId() {
    createDatabase(Model.JSON, databasePath);
    final long replacedIncarnation;
    final long stagedIncarnation;
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      createResource(database, TARGET, StorageType.FILE_CHANNEL);
      try (ResourceSession<?, ?> session = database.beginResourceSession(TARGET)) {
        commitFirstValue(session, Model.JSON, OLD);
      }
      // Read the persisted identity through a session of its own, not the one that created it.
      try (ResourceSession<?, ?> session = database.beginResourceSession(TARGET)) {
        replacedIncarnation = session.getResourceConfig().getIncarnationId();
      }

      try (ResourceReplacement replacement = database.beginResourceReplacement(TARGET)) {
        stage(database, replacement.stagedResourceName(), NEW);
        try (ResourceSession<?, ?> staged = database.beginResourceSession(replacement.stagedResourceName())) {
          stagedIncarnation = staged.getResourceConfig().getIncarnationId();
        }
        assertNotEquals(replacedIncarnation, stagedIncarnation,
            "the staged resource MUST draw an incarnation id of its own");
        // Published before anything of the replaced resource goes: it is still complete here.
        try (ResourceSession<?, ?> session = database.beginResourceSession(TARGET)) {
          assertEquals(replacedIncarnation, session.getResourceConfig().getIncarnationId(),
              "the replaced resource MUST keep its own identity until the publish");
          assertEquals(OLD, firstValue(session));
        }
        replacement.publish();
      }

      try (ResourceSession<?, ?> session = database.beginResourceSession(TARGET)) {
        assertEquals(stagedIncarnation, session.getResourceConfig().getIncarnationId(),
            "the published resource MUST carry the incarnation id drawn for the staged content");
      }
    }
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      try (ResourceSession<?, ?> session = database.beginResourceSession(TARGET)) {
        assertEquals(stagedIncarnation, session.getResourceConfig().getIncarnationId(),
            "the new incarnation id MUST be durable");
        assertNotEquals(replacedIncarnation, session.getResourceConfig().getIncarnationId(),
            "a token from the replaced history MUST NOT match the published resource");
      }
    }
  }

  /**
   * Build one of TXN-405's interrupted on-disk states and return the content the resolution must
   * leave under the target name. The states are built between two database instances: a crash is what
   * leaves them, and recovery reads nothing but the disk.
   */
  private String buildInterruptedPublish(final InterruptedPublish state) {
    return buildInterruptedPublish(state, false);
  }

  private String buildInterruptedPublish(final InterruptedPublish state, final boolean encrypted) {
    return buildInterruptedPublish(state, encrypted, TARGET);
  }

  private String buildInterruptedPublish(final InterruptedPublish state, final boolean encrypted, final String target) {
    return buildInterruptedPublish(state, encrypted, target, false);
  }

  private String buildInterruptedPublish(final InterruptedPublish state, final boolean encrypted, final String target,
      final boolean derived) {
    return buildInterruptedPublish(state, encrypted, target, derived, derived).value();
  }

  private record BuiltPublish(String value, UUID companion, int companionRevisions) {
  }

  private BuiltPublish buildInterruptedPublish(final InterruptedPublish state, final boolean encrypted,
      final String target, final boolean oldDerived, final boolean newDerived) {
    createDatabase(Model.JSON, databasePath);
    final String staged = ReplacementNames.stagedName(target);
    UUID expectedCompanion = null;
    int expectedCompanionRevisions = 0;
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      if (encrypted) {
        createEncryptedResource(database, target, OLD);
        createEncryptedResource(database, "pending", NEW);
      } else {
        final DerivedIndexMaintainer.Resource oldOwner;
        if (oldDerived) {
          oldOwner = stageWithDerivedOwner(database, target, OLD);
        } else {
          oldOwner = null;
          stage(database, target, OLD);
        }
        final DerivedIndexMaintainer.Resource newOwner;
        if (newDerived) {
          newOwner = stageWithDerivedOwner(database, "pending", NEW);
        } else {
          newOwner = null;
          stage(database, "pending", NEW);
        }
        final DerivedIndexMaintainer.Resource expectedOwner = state.expected.equals(OLD)
            ? oldOwner
            : newOwner;
        if (expectedOwner != null) {
          final String expectedName = state.expected.equals(OLD)
              ? target
              : "pending";
          expectedCompanion = ResourceConfiguration.deserialize(
              resourceDirectory(expectedName + DerivedIndexMaintainer.SUFFIX)).resourceUuid;
          try (StorageEngineReader reader = expectedOwner.openSummaryReader()) {
            expectedCompanionRevisions = reader.getRevisionNumber();
          }
        }
      }
    }
    // The staging resource is the content a replacement wrote; renaming it into the internal name
    // is what the publish does, so what remains is the state a crash leaves.
    renameResource("pending", staged);
    if (encrypted) {
      final Path settings =
          resourceDirectory(staged).resolve(ResourceConfiguration.ResourcePaths.CONFIG_BINARY.getPath());
      try {
        final JsonObject config = JsonParser.parseString(Files.readString(settings)).getAsJsonObject();
        config.getAsJsonArray("byteHandlerClasses")
              .get(0)
              .getAsJsonObject()
              .addProperty(Encryptor.class.getName(), resourceDirectory(staged).toString());
        Files.writeString(settings, config.toString());
      } catch (final IOException failure) {
        throw new AssertionError(failure);
      }
    }
    switch (state) {
      case STAGED_WITHOUT_RECORD -> {
        // nothing further: the record was never written
      }
      case RECORDED_BEFORE_THE_MOVE -> ReplacementNames.writePublishMarker(resourceDirectory(staged), target);
      case RECORDED_AFTER_THE_MOVE -> {
        ReplacementNames.writePublishMarker(resourceDirectory(staged), target);
        renameResource(target, ReplacementNames.supersededName(target));
      }
      case PUBLISHED_WITH_SUPERSEDED_LEFT -> {
        renameResource(target, ReplacementNames.supersededName(target));
        renameResource(staged, target);
        forgetProcessCachesFor(target);
        forgetProcessCachesFor(target + DerivedIndexMaintainer.SUFFIX);
      }
      case SUPERSEDED_ALONE -> {
        renameResource(target, ReplacementNames.supersededName(target));
        SirixFiles.recursiveRemove(resourceDirectory(staged));
        if (newDerived) {
          SirixFiles.recursiveRemove(resourceDirectory(staged + DerivedIndexMaintainer.SUFFIX));
        }
      }
      case PUBLISHED_WITH_RECORD_LEFT -> {
        ReplacementNames.writePublishMarker(resourceDirectory(staged), target);
        renameResource(target, ReplacementNames.supersededName(target));
        renameResource(staged, target);
        forgetProcessCachesFor(target);
        forgetProcessCachesFor(target + DerivedIndexMaintainer.SUFFIX);
      }
      case TARGET_WITH_RECORD -> {
        ReplacementNames.writePublishMarker(resourceDirectory(target), target);
        SirixFiles.recursiveRemove(resourceDirectory(staged));
        if (newDerived) {
          SirixFiles.recursiveRemove(resourceDirectory(staged + DerivedIndexMaintainer.SUFFIX));
        }
      }
      case TORN_STAGED_WRITE -> truncateDataFile(staged);
    }
    diagnosticRevisions = Math.max(1, expectedCompanionRevisions);
    // Recovery can delete the superseded files. Retain their small raw metadata first, without
    // opening engine readers (which could heal records or change caches). Passing cases stay silent.
    interruptedPublishBeforeRecovery =
        "Fixture " + state + ", target=" + target + ", encrypted=" + encrypted + ", oldCompanion=" + oldDerived
            + ", newCompanion=" + newDerived + "\nBefore recovery:\n" + recoveryDiskFacts();
    return new BuiltPublish(state.expected, expectedCompanion, expectedCompanionRevisions);
  }

  /** Raw persisted-format diagnostics, not an alternative reader or an assertion oracle. */
  private String recoveryDiskFacts() {
    final StringBuilder facts = new StringBuilder();
    try (var resources = Files.list(dataDirectory())) {
      for (final Path resource : resources.sorted().toList()) {
        facts.append("resource=")
             .append(resource)
             .append(", directory=")
             .append(Files.isDirectory(resource))
             .append('\n');
        final Path data =
            resource.resolve(ResourceConfiguration.ResourcePaths.DATA.getPath()).resolve(IOStorage.FILENAME);
        if (!Files.exists(data)) {
          facts.append("  data file absent\n");
          continue;
        }
        try {
          final long length = Files.size(data);
          facts.append("  data length=").append(length).append('\n');
          final Path revisions = data.resolveSibling(IOStorage.REVISIONS_FILENAME);
          for (int revision = 0; revision <= diagnosticRevisions; revision++) {
            final byte[] record = readDiagnosticBytes(revisions, IOStorage.revisionsFileOffset(revision),
                IOStorage.REVISIONS_FILE_RECORD_SIZE);
            facts.append("  revision=").append(revision);
            if (record.length != IOStorage.REVISIONS_FILE_RECORD_SIZE) {
              facts.append(", short revision record: bytes=").append(record.length).append('\n');
              continue;
            }
            final ByteBuffer fields = ByteBuffer.wrap(record).order(ByteOrder.LITTLE_ENDIAN);
            final long key = fields.getLong(0);
            final long expectedHash = fields.getLong(24);
            facts.append(", expected root key=").append(key).append(", stored hash=").append(expectedHash);
            if (key < IOStorage.DATA_REGION_START || key > length - Integer.BYTES) {
              facts.append(", outside data file\n");
              continue;
            }
            final byte[] header = readDiagnosticBytes(data, key, Integer.BYTES);
            if (header.length != Integer.BYTES) {
              facts.append(", short length header: bytes=").append(header.length).append('\n');
              continue;
            }
            final int declaredLength = ByteBuffer.wrap(header).order(ByteOrder.LITTLE_ENDIAN).getInt();
            facts.append(", declared length=").append(declaredLength);
            if (declaredLength > 0 && declaredLength <= length - key - Integer.BYTES) {
              final byte[] payload = readDiagnosticBytes(data, key + Integer.BYTES, declaredLength);
              facts.append(", payload bytes=")
                   .append(payload.length)
                   .append(", actual hash=")
                   .append(IOStorage.normalizeRevisionRootPageHash(PageHasher.computeLong(payload)));
            }
            facts.append('\n');
          }
        } catch (final IOException failure) {
          facts.append("  diagnostic read failed: ").append(failure).append('\n');
        }
      }
    } catch (final IOException failure) {
      facts.append("directory scan failed: ").append(failure).append('\n');
    }
    return facts.toString();
  }

  private static byte[] readDiagnosticBytes(final Path file, final long offset, final int length) throws IOException {
    try (InputStream input = Files.newInputStream(file)) {
      input.skipNBytes(offset);
      return input.readNBytes(length);
    }
  }

  private CompletableFuture<String> replaceConcurrently(final Database<? extends ResourceSession<?, ?>> database,
      final String content, final CountDownLatch ready, final Executor executor) {
    return CompletableFuture.supplyAsync(() -> {
      ready.countDown();
      try (ResourceReplacement replacement = database.beginResourceReplacement(TARGET)) {
        stage(database, replacement.stagedResourceName(), content);
        replacement.publish();
        return "published " + content;
      } catch (final RuntimeException refused) {
        return "refused " + content + ": " + refused.getMessage();
      }
    }, executor);
  }

  /** Reopen the database and assert the resource reads back with the expected content. */
  private void assertSurvivesReopen(final String expectedValue, final int revisions) {
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      assertEquals(Set.of(TARGET), resourceNames(database), "a reopen must find only the target");
      try (ResourceSession<?, ?> session = database.beginResourceSession(TARGET)) {
        assertEquals(revisions, session.getMostRecentRevisionNumber());
        assertEquals(expectedValue, firstValue(session));
      }
    }
  }

  /**
   * No leftover: every resource directory belongs to a listed resource or to its derived companion,
   * and none of them carries a publish record.
   */
  private void assertNoLeftovers() {
    assertNoLeftovers(Model.JSON);
  }

  /** The same for a database of {@code model}. */
  private void assertNoLeftovers(final Model model) {
    final Set<String> listed;
    try (Database<? extends ResourceSession<?, ?>> database = open(model, databasePath)) {
      listed = resourceNames(database);
    }
    for (final Path resource : resourceDirectories()) {
      final String name = resource.getFileName().toString();
      final boolean belongsToAListedResource =
          listed.contains(name) || listed.stream().anyMatch(resourceName -> name.startsWith(resourceName + "$"));
      assertTrue(belongsToAListedResource, "leftover resource " + name + " beside " + listed);
      assertFalse(ReplacementNames.isReplacementName(name), "leftover resource " + name);
      assertFalse(Files.exists(resource.resolve(ReplacementNames.PUBLISH_MARKER_FILE)),
          "leftover publish record in " + name);
    }
  }

  /** Write {@code value} as the only content of a new resource named {@code resourceName}. */
  private void stage(final Database<? extends ResourceSession<?, ?>> database, final String resourceName,
      final String value) {
    stage(database, resourceName, value, Model.JSON);
  }

  /** The same for a database of {@code model}; returns the key of the value it committed. */
  private long stage(final Database<? extends ResourceSession<?, ?>> database, final String resourceName,
      final String value, final Model model) {
    assertTrue(database.createResource(ResourceConfiguration.newBuilder(resourceName)
                                                            .storageType(StorageType.FILE_CHANNEL)
                                                            .buildPathSummary(false)
                                                            .build()),
        "the staging resource must be creatable");
    try (ResourceSession<?, ?> session = database.beginResourceSession(resourceName)) {
      return commitFirstValue(session, model, value);
    }
  }

  /** The fixture's first value node: document root 0, its array 1, the value itself 2. */
  private String firstValue(final ResourceSession<?, ?> session) {
    final String value = valueAt(session, Model.JSON, session.getMostRecentRevisionNumber(), 2);
    assertNotNull(value, "the resource must hold a value node");
    return value;
  }

  private Path dataDirectory() {
    return databasePath.resolve(DatabaseConfiguration.DatabasePaths.DATA.getFile());
  }

  private Path resourceDirectory(final String resourceName) {
    return dataDirectory().resolve(resourceName);
  }

  private List<Path> resourceDirectories() {
    try (var entries = Files.list(dataDirectory())) {
      return entries.toList();
    } catch (final IOException e) {
      throw new AssertionError(e);
    }
  }

  /**
   * Drop what this process still caches for one resource <em>path</em>. The interrupted publishes
   * above are built by renaming directories behind the engine's back, which a crash would do by
   * dying: a dead process keeps no page cache, no revision index and no superblock verdict for the
   * path whose bytes changed, while this live one would serve the replaced resource's pages for the
   * published resource's file. The engine's own publish drops exactly these in
   * {@code LocalDatabase.forgetResourcePath}, so clearing them here reproduces the state recovery
   * actually runs against instead of testing a cache artefact.
   */
  private void forgetProcessCachesFor(final String resourceName) {
    final Path resource = resourceDirectory(resourceName);
    final Path dataFile =
        resource.resolve(ResourceConfiguration.ResourcePaths.DATA.getPath()).resolve(IOStorage.FILENAME);
    final var cache = StorageType.CACHE_REPOSITORY.remove(dataFile);
    if (cache != null) {
      cache.synchronous().invalidateAll();
    }
    StorageType.REVISION_INDEX_REPOSITORY.remove(dataFile);
    SuperblockValidator.invalidateUnder(resource);
  }

  /** Cut a staged resource's data file short: the write a crash interrupted mid-revision. */
  private void truncateDataFile(final String resourceName) {
    final Path dataFile = resourceDirectory(resourceName).resolve(ResourceConfiguration.ResourcePaths.DATA.getPath())
                                                         .resolve(IOStorage.FILENAME);
    try (final var channel = java.nio.channels.FileChannel.open(dataFile, java.nio.file.StandardOpenOption.WRITE)) {
      channel.truncate(Math.max(1L, channel.size() / 2));
    } catch (final IOException e) {
      throw new AssertionError(e);
    }
  }

  private void renameResource(final String from, final String to) {
    try {
      if (ReplacementNames.isSupersededName(to) && !DerivedIndexMaintainer.isDerivedResourceName(to)
          && ReplacementNames.readPublishMarker(resourceDirectory(from)) == null) {
        ReplacementNames.writePublishMarker(resourceDirectory(from), from);
      }
      if (!DerivedIndexMaintainer.isDerivedResourceName(from)) {
        final Path companion = resourceDirectory(from + DerivedIndexMaintainer.SUFFIX);
        if (Files.exists(companion)) {
          Files.move(companion, resourceDirectory(to + DerivedIndexMaintainer.SUFFIX), StandardCopyOption.ATOMIC_MOVE);
        }
      }
      Files.move(resourceDirectory(from), resourceDirectory(to), StandardCopyOption.ATOMIC_MOVE);
    } catch (final IOException e) {
      throw new AssertionError(e);
    }
  }
}
