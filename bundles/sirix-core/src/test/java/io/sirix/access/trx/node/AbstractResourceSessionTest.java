/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.node;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import io.sirix.access.DatabaseNotifications;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.ResourceStore;
import io.sirix.access.User;
import io.sirix.access.trx.node.InternalResourceSession.Abort;
import io.sirix.access.trx.page.StorageEngineWriterFactory;
import io.sirix.cache.BufferManager;
import io.sirix.exception.CommitOutcomeUnknownException;
import io.sirix.exception.SirixIOException;
import io.sirix.io.DurabilityFence;
import io.sirix.io.IOStorage;
import io.sirix.io.RevisionIndexHolder;
import io.sirix.io.StorageType;
import io.sirix.page.UberPage;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

/**
 * What one session says and refuses about the state of its resource, without a store behind it: the
 * unfinished commit an open went back from ({@code spec: TXN-706} clause 5), and a resource fenced
 * by an unknown commit outcome or by a failed truncation ({@code spec: TXN-705} clause 3).
 */
@Isolated
final class AbstractResourceSessionTest {

  private static final int PUBLISHED = 4;

  @TempDir
  private Path directory;

  private final ListAppender<ILoggingEvent> log = new ListAppender<>();

  private final Semaphore writePermit = mock(Semaphore.class);

  private ResourceConfiguration configuration;

  private DurabilityFence fence;

  @BeforeEach
  void setUp() {
    configuration = ResourceConfiguration.newBuilder("orders").storageType(StorageType.FILE_CHANNEL).build();
    configuration.resourcePath = directory.resolve("db").resolve("resources").resolve("orders");
    fence = DurabilityFence.of(configuration.resourcePath.resolve(ResourceConfiguration.ResourcePaths.DATA.getPath()));
    log.start();
    logger().addAppender(log);
  }

  @AfterEach
  void tearDown() {
    logger().detachAppender(log);
    DurabilityFence.discardUnder(directory);
  }

  private static Logger logger() {
    return (Logger) LoggerFactory.getLogger("io.sirix.access.trx.node");
  }

  @Test
  @Verifies("TXN-706")
  void onlyAnOpenAfterAnUnfinishedCommitSaysWhereItWentBackTo() throws IOException {
    final Path marker = session().getCommitFile();
    assertEquals(List.of(), warnings(), "the last commit finished");

    Files.createDirectories(marker.getParent());
    Files.createFile(marker);
    session();

    assertEquals(1, warnings().size(), () -> warnings().toString());
    assertTrue(warnings().getFirst().contains(configuration.resourcePath.toString()), warnings()::toString);
    assertTrue(warnings().getFirst().contains("revision " + PUBLISHED + ","), warnings()::toString);
  }

  @Test
  @Verifies("TXN-705")
  void anUnknownOutcomeRefusesEveryWriterBeforeItWaits() {
    final AbstractResourceSession<?, ?> session = session();
    assertFalse(session.isCommitOutcomeUnknown());
    assertNull(session.unknownCommitOutcome());

    session.commitOutcomeUnknown(PUBLISHED + 1, 1L, new IOException("injected force failure"));

    assertTrue(session.isCommitOutcomeUnknown());
    final CommitOutcomeUnknownException own = session.unknownCommitOutcome();
    assertNotNull(own);
    assertEquals(PUBLISHED + 1, own.getRevision());
    for (final Executable request : writerRequests(session)) {
      final CommitOutcomeUnknownException refusal = assertThrows(CommitOutcomeUnknownException.class, request);
      assertTrue(refusal.isRefusal(), "the commit in doubt is not that of the writer asking for admission");
      assertEquals(PUBLISHED + 1, refusal.getRevision());
    }
    assertNobodyWaited();
  }

  @Test
  @Verifies("TXN-705")
  void aHistoryInDoubtRefusesEveryWriterBeforeItWaits() throws IOException {
    final AbstractResourceSession<?, ?> session = session();
    assertFalse(session.isHistoryInDoubt());
    session.requireSettledHistory();

    final IOException failure = new IOException("injected force failure");
    failABarrier(failure);
    session.leaveHistoryInDoubt(new SirixIOException(failure));

    assertTrue(session.isHistoryInDoubt());
    assertFalse(session.isCommitOutcomeUnknown(), "no commit is in doubt");
    assertSame(failure, assertThrows(SirixIOException.class, session::requireSettledHistory).getCause());
    for (final Executable request : writerRequests(session)) {
      assertSame(failure, assertThrows(SirixIOException.class, request).getCause());
    }
    assertNobodyWaited();
  }

  /** Each commit asks for its marker several times; the path is built once. */
  @Test
  void aSessionBuildsThePathOfItsMarkerOnce() {
    final AbstractResourceSession<?, ?> session = session();
    final Path marker = session.getCommitFile();
    assertEquals(configuration.resourcePath.resolve("log").resolve(".commit"), marker);
    assertSame(marker, session.getCommitFile());
  }

  /** A close from inside a hook would wait for the commit that runs the hook. */
  @Test
  @Verifies("TXN-506")
  void aHookOfACommitClosesNoSession() {
    final AbstractResourceSession<?, ?> shared = session();
    final AbstractResourceSession<?, ?> opened = mock(AbstractResourceSession.class,
        withSettings().useConstructor(shared, mock(ResourceStore.class), new User("reader", UUID.randomUUID()))
                      .defaultAnswer(CALLS_REAL_METHODS));
    for (final AbstractResourceSession<?, ?> session : List.of(shared, opened)) {
      session.assertCanClose();
      session.runPreCommitCallback(() -> assertThrows(IllegalStateException.class, session::assertCanClose));
      session.assertCanClose();
    }
  }

  private void failABarrier(final IOException failure) throws IOException {
    final FileChannel device = mock(FileChannel.class);
    doThrow(failure).when(device).force(anyBoolean());
    assertSame(failure, assertThrows(IOException.class, () -> fence.guard(device, false).force(true)));
  }

  private static List<Executable> writerRequests(final AbstractResourceSession<?, ?> session) {
    return List.of(session::beginNodeTrx, () -> session.beginStorageEngineWriter(PUBLISHED),
        () -> session.createPageTransaction(1, PUBLISHED, PUBLISHED, Abort.NO, true));
  }

  private void assertNobodyWaited() {
    try {
      verify(writePermit, never()).tryAcquire(anyLong(), any(TimeUnit.class));
    } catch (final InterruptedException interrupted) {
      throw new AssertionError(interrupted);
    }
  }

  private List<String> warnings() {
    return log.list.stream()
                   .filter(event -> event.getLevel() == Level.WARN)
                   .map(ILoggingEvent::getFormattedMessage)
                   .toList();
  }

  private AbstractResourceSession<?, ?> session() {
    final ResourceStore<?> store = mock(ResourceStore.class);
    when(store.getNotifications()).thenReturn(new DatabaseNotifications());
    final IOStorage storage = mock(IOStorage.class);
    when(storage.getRevisionIndexHolder()).thenReturn(new RevisionIndexHolder());
    return mock(AbstractResourceSession.class,
        withSettings().useConstructor(store, configuration, mock(BufferManager.class), storage,
            new UberPage(PUBLISHED + 1), writePermit, null, mock(StorageEngineWriterFactory.class))
                      .defaultAnswer(CALLS_REAL_METHODS));
  }
}
