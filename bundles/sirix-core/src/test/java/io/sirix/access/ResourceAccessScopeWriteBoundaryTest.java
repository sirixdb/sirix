package io.sirix.access;

import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.api.Database;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.WritePrecondition;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.access.trx.node.AbstractNodeTrxImpl;
import io.sirix.diff.service.FMSEImport;
import io.sirix.diff.service.JsonFMSEImport;
import io.sirix.exception.SirixPreconditionFailedException;
import io.sirix.io.StorageType;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import javax.xml.stream.XMLEventReader;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * REST-212: the request-scoped write boundary of the engine. A bound
 * {@link ResourceAccessScope.Policy} answers for a write before the writer is admitted, is told the
 * admitted writer before the caller receives it, and answers for the target of a resource
 * replacement before anything is staged. A refusal at any of the three leaves no trace: no
 * revision, no held write permit, no staged resource.
 */
final class ResourceAccessScopeWriteBoundaryTest {

  private static final String RESOURCE = "resource";

  @TempDir
  Path temporary;

  /** An import stages below a resolved path; macOS links its temporary directory. */
  @BeforeEach
  void resolveLinks() throws IOException {
    temporary = temporary.toRealPath();
  }

  /** Records what the engine asks and refuses where a test tells it to. */
  private static class RecordingPolicy implements ResourceAccessScope.Policy {
    final List<String> calls = new ArrayList<>();

    @Override
    public void checkDatabase(final Path database, final boolean write) {
      calls.add("database " + database.getFileName() + " write=" + write);
    }

    @Override
    public void checkResource(final Path database, final String resource, final boolean write) {
      calls.add("resource " + database.getFileName() + "/" + resource + " write=" + write);
    }

    @Override
    public void checkWrite() {
      calls.add("write");
    }
  }

  private static final class Refusal extends RuntimeException {
    private static final long serialVersionUID = 1L;

    Refusal(final String message) {
      super(message);
    }
  }

  private Path createDatabase() {
    final Path database = temporary.resolve("db");
    Databases.createJsonDatabase(new DatabaseConfiguration(database));
    try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(database)) {
      assertTrue(db.createResource(ResourceConfiguration.newBuilder(RESOURCE).build()));
      try (final JsonResourceSession session = db.beginResourceSession(RESOURCE);
          final JsonNodeTrx wtx = session.beginNodeTrx()) {
        wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[1,2]"));
      }
    }
    return database;
  }

  /**
   * Leaves {@code writer} in the terminal state a failed durable cleanup leaves, where it cannot roll
   * back.
   */
  private static void breakRollbackOf(final NodeTrx writer) {
    try {
      final Field terminal = AbstractNodeTrxImpl.class.getDeclaredField("postDurableFailureTerminal");
      terminal.setAccessible(true);
      terminal.setBoolean(writer, true);
    } catch (final ReflectiveOperationException failure) {
      throw new AssertionError(failure);
    }
  }

  private static <T> T bound(final ResourceAccessScope.Policy policy, final Callable<T> body) {
    try {
      return ResourceAccessScope.where(policy).call(body::call);
    } catch (final RuntimeException e) {
      throw e;
    } catch (final Exception e) {
      throw new AssertionError(e);
    }
  }

  @Test
  @Verifies("REST-226")
  void stagingExemptsOnlyItsCreatedDatabaseDuringItsScope() throws Exception {
    final Path target = createDatabase();
    final RecordingPolicy policy = new RecordingPolicy() {
      @Override
      public void checkDatabase(final Path database, final boolean write) {
        if (write)
          throw new Refusal("database write");
      }

      @Override
      public void checkResource(final Path database, final String resource, final boolean write) {
        if (write)
          throw new Refusal("resource write");
      }

      @Override
      public void checkServerFile() {
        throw new Refusal("server file");
      }
    };
    final Path staged;
    try (final var staging = new PrivateStagingDatabase(temporary)) {
      staged = staging.database();
      ResourceAccessScope.where(policy).run(() -> {
        staging.scope().run(() -> {
          Databases.removeDatabase(staged);
          assertTrue(Databases.createJsonDatabase(new DatabaseConfiguration(staged)));
          try (final var db = Databases.openJsonDatabase(staged)) {
            assertTrue(db.createResource(ResourceConfiguration.newBuilder(RESOURCE).build()));
            try (final var session = db.beginResourceSession(RESOURCE); final var writer = session.beginNodeTrx()) {
              writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[3]"));
              writer.commit();
            }
          }
          assertThrows(Refusal.class, ResourceAccessScope::checkServerFile);
          assertThrows(Refusal.class,
              () -> Databases.createJsonDatabase(new DatabaseConfiguration(staged.resolve("other"))));
          try (final var db = Databases.openJsonDatabase(target);
              final var session = db.beginResourceSession(RESOURCE)) {
            assertThrows(Refusal.class, () -> session.beginNodeTrx());
          }
        });
        assertThrows(Refusal.class, () -> Databases.removeDatabase(staged));
      });
    }
    assertFalse(Files.exists(staged.getParent()));
  }

  private static void write(final Path database) {
    try (final var db = Databases.openJsonDatabase(database);
        final var session = db.beginResourceSession(RESOURCE);
        final var writer = session.beginNodeTrx()) {
      assertFalse(writer.isClosed());
    }
  }

  /** The policy decides about the writer of the target, such as its token, and about no other. */
  @Test
  @Verifies("REST-226")
  void thePolicyIsToldAboutTheWriterOfTheTargetAndNotOfTheStagedDatabase() throws IOException {
    final Path target = createDatabase();
    final List<Path> admitted = new ArrayList<>();
    final RecordingPolicy policy = new RecordingPolicy() {
      @Override
      public void writerAdmitted(final NodeTrx writer) {
        admitted.add(writer.getResourceSession().getResourceConfig().getResource().getParent().getParent());
      }
    };
    try (final var staging = new PrivateStagingDatabase(temporary)) {
      final Path staged = staging.database();
      ResourceAccessScope.where(policy).run(() -> {
        staging.scope().run(() -> {
          Databases.createJsonDatabase(new DatabaseConfiguration(staged));
          try (final var db = Databases.openJsonDatabase(staged)) {
            assertTrue(db.createResource(ResourceConfiguration.newBuilder(RESOURCE).build()));
          }
          write(staged);
          assertEquals(List.of(), admitted);
          write(target);
          assertEquals(List.of(target), admitted);
        });
        write(staged);
      });
      assertEquals(List.of(target, staged), admitted);
    }
  }

  private static List<String> entriesOf(final Path directory) {
    try (final Stream<Path> entries = Files.list(directory)) {
      return entries.map(entry -> entry.getFileName().toString()).sorted().toList();
    } catch (final IOException failure) {
      throw new AssertionError(failure);
    }
  }

  /**
   * What is in the directory when the policy is asked, because the staged document is removed again.
   */
  @Test
  @Verifies("REST-226")
  void anImportIsRefusedBeforeItStagesAnything() {
    final Path database = createDatabase();
    final List<List<String>> whenAsked = new ArrayList<>();
    final RecordingPolicy policy = new RecordingPolicy() {
      @Override
      public void checkWrite(final ResourceSession<?, ?> session) {
        whenAsked.add(entriesOf(database));
        throw new Refusal("no right on the target");
      }
    };
    try (final var db = Databases.openJsonDatabase(database); final var session = db.beginResourceSession(RESOURCE)) {
      final List<String> before = entriesOf(database);
      assertThrows(Refusal.class, () -> bound(policy, () -> new JsonFMSEImport().importNewVersion(session, "[3]")));
      assertEquals(List.of(before), whenAsked);
      assertEquals(before, entriesOf(database));
      assertEquals(1, session.getMostRecentRevisionNumber());
    }
  }

  @Test
  @Verifies("REST-226")
  void anImportOfXmlIsRefusedBeforeItStagesAnything() throws Exception {
    final Path database = temporary.resolve("xml");
    Databases.createXmlDatabase(new DatabaseConfiguration(database));
    final List<List<String>> whenAsked = new ArrayList<>();
    final RecordingPolicy policy = new RecordingPolicy() {
      @Override
      public void checkWrite(final ResourceSession<?, ?> session) {
        whenAsked.add(entriesOf(database));
        throw new Refusal("no right on the target");
      }
    };
    final XMLEventReader document = XmlShredder.createStringReader("<b/>");
    try (final var db = Databases.openXmlDatabase(database)) {
      assertTrue(db.createResource(ResourceConfiguration.newBuilder(RESOURCE).build()));
      try (final XmlResourceSession session = db.beginResourceSession(RESOURCE)) {
        try (final var writer = session.beginNodeTrx()) {
          writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader("<a/>"));
        }
        final List<String> before = entriesOf(database);
        assertThrows(Refusal.class,
            () -> bound(policy, () -> new FMSEImport().importNewVersion(session, document, null)));
        assertEquals(List.of(before), whenAsked);
        assertEquals(before, entriesOf(database));
        assertEquals(1, session.getMostRecentRevisionNumber());
      }
    } finally {
      document.close();
    }
  }

  @Test
  @DisplayName("REST-212: the admitted writer reaches the policy once, unchanged, before the caller receives it")
  void admittedWriterReachesThePolicyFirst() {
    final Path database = createDatabase();
    final List<NodeTrx> admitted = new ArrayList<>();
    final List<Integer> revisions = new ArrayList<>();
    final RecordingPolicy policy = new RecordingPolicy() {
      @Override
      public void writerAdmitted(final NodeTrx writer) {
        admitted.add(writer);
        revisions.add(writer.getRevisionNumber());
        calls.add("admitted");
      }
    };
    try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(database);
        final JsonResourceSession session = db.beginResourceSession(RESOURCE)) {
      final int head = session.getMostRecentRevisionNumber();
      final JsonNodeTrx wtx = bound(policy, session::beginNodeTrx);
      try (wtx) {
        assertEquals(1, admitted.size(), "one admission, one notification");
        assertSame(wtx, admitted.get(0), "the policy sees the writer the caller receives");
        assertEquals(List.of(head + 1), revisions, "the writer appends at the head it was admitted on");
        final int write = policy.calls.indexOf("resource db/" + RESOURCE + " write=true");
        assertTrue(write >= 0, "the write is authorized before admission: " + policy.calls);
        assertTrue(write < policy.calls.indexOf("admitted"), "authorization precedes admission: " + policy.calls);
        assertTrue(wtx.isDocumentRoot(), "the admitted writer is positioned at the document root");
        wtx.moveToFirstChild();
        wtx.insertNumberValueAsFirstChild(0);
        wtx.commit();
      }
      assertEquals(head + 1, session.getMostRecentRevisionNumber());
    }
  }

  @Test
  @DisplayName("REST-212: a refusal on the admitted writer closes it, frees the permit and appends no revision")
  void refusedAdmissionLeavesNoTrace() {
    final Path database = createDatabase();
    final Refusal refusal = new Refusal("refused on the admitted writer");
    final RecordingPolicy policy = new RecordingPolicy() {
      @Override
      public void writerAdmitted(final NodeTrx writer) {
        throw refusal;
      }
    };
    try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(database);
        final JsonResourceSession session = db.beginResourceSession(RESOURCE)) {
      final int head = session.getMostRecentRevisionNumber();
      assertSame(refusal, assertThrows(Refusal.class, () -> bound(policy, session::beginNodeTrx)),
          "the policy's own failure reaches the caller");
      assertEquals(0, refusal.getSuppressed().length, "closing the refused writer does not fail");
      assertFalse(session.getNodeTrx().isPresent(), "the refused writer is not left on the session");
      assertEquals(head, session.getMostRecentRevisionNumber(), "no revision is appended");
      // The write permit is free again: the next writer is admitted at once and at the same head.
      try (final JsonNodeTrx wtx = session.beginNodeTrx()) {
        assertEquals(head + 1, wtx.getRevisionNumber());
      }
    }
  }

  @Test
  @DisplayName("REST-212: a refused writer whose rollback fails is still closed and frees the permit")
  void aRefusedWriterIsClosedWhenItsRollbackFails() {
    // IN_MEMORY storage: a failed rollback writes no recovery marker, so it refuses no later writer.
    final Path database = temporary.resolve("volatile-db");
    Databases.createJsonDatabase(new DatabaseConfiguration(database));
    final Refusal refusal = new Refusal("refused on a writer that cannot roll back");
    final RecordingPolicy policy = new RecordingPolicy() {
      @Override
      public void writerAdmitted(final NodeTrx writer) {
        breakRollbackOf(writer);
        throw refusal;
      }
    };
    try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(database)) {
      assertTrue(
          db.createResource(ResourceConfiguration.newBuilder(RESOURCE).storageType(StorageType.IN_MEMORY).build()));
      try (final JsonResourceSession session = db.beginResourceSession(RESOURCE)) {
        try (final JsonNodeTrx seed = session.beginNodeTrx()) {
          seed.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[1,2]"));
        }
        final int head = session.getMostRecentRevisionNumber();
        assertSame(refusal, assertThrows(Refusal.class, () -> bound(policy, session::beginNodeTrx)),
            "the refusal is what the caller sees");
        assertEquals(1, refusal.getSuppressed().length, "the failed rollback is attached, not thrown in its place");
        assertFalse(session.getNodeTrx().isPresent(), "the refused writer is closed even when its rollback fails");
        assertEquals(head, session.getMostRecentRevisionNumber(), "no revision is appended");
        try (final JsonNodeTrx wtx = session.beginNodeTrx()) {
          assertEquals(head + 1, wtx.getRevisionNumber(), "the write permit is free");
        }
      }
    }
  }

  @Test
  @DisplayName("REST-212: what a policy did on the writer before refusing is discarded with it")
  void aRefusalDiscardsWhatThePolicyDidOnTheWriter() {
    final Path database = createDatabase();
    final Refusal refusal = new Refusal("refused after touching the writer");
    final RecordingPolicy policy = new RecordingPolicy() {
      @Override
      public void writerAdmitted(final NodeTrx writer) {
        final JsonNodeTrx json = (JsonNodeTrx) writer;
        json.moveToFirstChild();
        json.insertNumberValueAsFirstChild(7);
        throw refusal;
      }
    };
    try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(database);
        final JsonResourceSession session = db.beginResourceSession(RESOURCE)) {
      final int head = session.getMostRecentRevisionNumber();
      assertSame(refusal, assertThrows(Refusal.class, () -> bound(policy, session::beginNodeTrx)));
      assertEquals(0, refusal.getSuppressed().length, "the pending change does not keep the writer from closing");
      assertFalse(session.getNodeTrx().isPresent());
      assertEquals(head, session.getMostRecentRevisionNumber(), "the policy's change was not committed");
      try (final JsonNodeTrx wtx = session.beginNodeTrx()) {
        assertEquals(head + 1, wtx.getRevisionNumber());
        wtx.moveToFirstChild();
        assertEquals(2, wtx.getChildCount(), "the next writer does not see the discarded change");
      }
    }
  }

  @Test
  @DisplayName("REST-212: a refusal stays the reported failure when the writer cannot be cleaned up")
  void aCleanupFailureIsSuppressedOnTheRefusal() {
    final Path database = createDatabase();
    final Refusal refusal = new Refusal("refused after closing the writer");
    final RecordingPolicy policy = new RecordingPolicy() {
      @Override
      public void writerAdmitted(final NodeTrx writer) {
        // A policy that released the writer itself: the session has nothing left to roll back.
        writer.close();
        throw refusal;
      }
    };
    try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(database);
        final JsonResourceSession session = db.beginResourceSession(RESOURCE)) {
      final int head = session.getMostRecentRevisionNumber();
      assertSame(refusal, assertThrows(Refusal.class, () -> bound(policy, session::beginNodeTrx)));
      assertEquals(1, refusal.getSuppressed().length, "the failed cleanup is attached, not thrown in its place");
      try (final JsonNodeTrx wtx = session.beginNodeTrx()) {
        assertEquals(head + 1, wtx.getRevisionNumber(), "the write permit is free");
      }
    }
  }

  @Test
  @DisplayName("REST-212: the conditional check decides on the admitted writer, where no commit can intervene")
  void theConditionalCheckRunsOnTheAdmittedWriter() {
    final Path database = createDatabase();
    try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(database);
        final JsonResourceSession session = db.beginResourceSession(RESOURCE)) {
      final long incarnation = session.getResourceConfig().getIncarnationId();
      final int read = session.getMostRecentRevisionNumber();
      final RecordingPolicy tokenOfRead = new RecordingPolicy() {
        @Override
        public void writerAdmitted(final NodeTrx writer) {
          writer.checkPrecondition(WritePrecondition.resourceUnchanged(incarnation, read));
        }
      };
      // The token holds: the writer is admitted and commits.
      try (final JsonNodeTrx wtx = bound(tokenOfRead, session::beginNodeTrx)) {
        wtx.moveToFirstChild();
        wtx.insertNumberValueAsFirstChild(0);
        wtx.commit();
      }
      // The same token is stale now: the admission is refused and the head stays.
      final int head = session.getMostRecentRevisionNumber();
      assertEquals(read + 1, head);
      assertThrows(SirixPreconditionFailedException.class, () -> bound(tokenOfRead, session::beginNodeTrx));
      assertFalse(session.getNodeTrx().isPresent());
      assertEquals(head, session.getMostRecentRevisionNumber());
    }
  }

  @Test
  @DisplayName("REST-212: a policy that decides from the open session is asked with it, before admission")
  void theSessionFormIsAskedBeforeAdmission() {
    final Path database = createDatabase();
    final List<ResourceSession<?, ?>> asked = new ArrayList<>();
    final Refusal refusal = new Refusal("refused before admission");
    final RecordingPolicy policy = new RecordingPolicy() {
      @Override
      public void checkWrite(final ResourceSession<?, ?> session) {
        asked.add(session);
        throw refusal;
      }

      @Override
      public void writerAdmitted(final NodeTrx writer) {
        calls.add("admitted");
      }
    };
    try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(database);
        final JsonResourceSession session = db.beginResourceSession(RESOURCE)) {
      final int head = session.getMostRecentRevisionNumber();
      assertSame(refusal, assertThrows(Refusal.class, () -> bound(policy, session::beginNodeTrx)));
      assertEquals(1, asked.size());
      assertSame(session, asked.get(0), "the policy is asked with the session the write goes through");
      assertFalse(policy.calls.contains("admitted"), "a write refused before admission admits no writer");
      assertFalse(policy.calls.contains("resource db/" + RESOURCE + " write=true"),
          "an overriding policy is not asked a second time by path");
      try (final JsonNodeTrx wtx = session.beginNodeTrx()) {
        assertEquals(head + 1, wtx.getRevisionNumber(), "no write permit was taken by the refused write");
      }
    }
  }

  @Test
  @DisplayName("TXN-311: a removal the policy decides on admits the resource's writer at the head it destroys")
  void aRemovalAsksThePolicyOnItsOwnWriter() {
    final Path database = createDatabase();
    final List<Integer> revisions = new ArrayList<>();
    final RecordingPolicy policy = new RecordingPolicy() {
      @Override
      public boolean checksRemoval(final Path databasePath, final String resource) {
        calls.add("removal " + databasePath.getFileName() + "/" + resource);
        return RESOURCE.equals(resource);
      }

      @Override
      public void writerAdmitted(final NodeTrx writer) {
        revisions.add(writer.getRevisionNumber());
        calls.add("admitted");
      }
    };
    try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(database)) {
      final int head;
      try (final JsonResourceSession session = db.beginResourceSession(RESOURCE)) {
        head = session.getMostRecentRevisionNumber();
      }
      bound(policy, () -> db.removeResource(RESOURCE));
      assertEquals(List.of(head + 1), revisions, "the writer is based on the head the removal destroys");
      assertTrue(policy.calls.indexOf("removal db/" + RESOURCE) < policy.calls.indexOf("admitted"),
          "the removal asks before it admits: " + policy.calls);
      assertFalse(db.existsResource(RESOURCE), "an accepted removal removes the resource");
    }
  }

  /** Refuses every removal it is asked about, on the writer the removal admits. */
  private static RecordingPolicy refusingRemoval(final Refusal refusal) {
    return new RecordingPolicy() {
      @Override
      public boolean checksRemoval(final Path databasePath, final String resource) {
        return true;
      }

      @Override
      public void writerAdmitted(final NodeTrx writer) {
        throw refusal;
      }
    };
  }

  @Test
  @DisplayName("TXN-311: a refused removal destroys nothing and leaves the resource writable")
  void aRefusedRemovalDestroysNothing() {
    final Path database = createDatabase();
    final Refusal refusal = new Refusal("the resource must not be removed");
    try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(database)) {
      assertSame(refusal,
          assertThrows(Refusal.class, () -> bound(refusingRemoval(refusal), () -> db.removeResource(RESOURCE))));
      assertTrue(db.existsResource(RESOURCE), "the refused removal removed nothing");
      try (final JsonResourceSession session = db.beginResourceSession(RESOURCE);
          final JsonNodeTrx wtx = session.beginNodeTrx()) {
        assertEquals(2, wtx.getRevisionNumber(), "no revision was appended and the write permit is free");
        wtx.moveToFirstChild();
        assertEquals(2, wtx.getChildCount(), "the content the token was about is untouched");
      }
    }
  }

  @Test
  @DisplayName("TXN-311: a refused removal leaves no session behind, so the next removal runs at once")
  void aRefusedRemovalLeavesNoSessionBehind() {
    final Path database = createDatabase();
    final Refusal refusal = new Refusal("the resource must not be removed");
    try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(database)) {
      assertSame(refusal,
          assertThrows(Refusal.class, () -> bound(refusingRemoval(refusal), () -> db.removeResource(RESOURCE))));
      // Nothing opens or closes a session in between: the refusal itself has to have left none.
      db.removeResource(RESOURCE);
      assertFalse(db.existsResource(RESOURCE));
    }
  }

  @Test
  @DisplayName("TXN-311: a removal refused twice still leaves the resource removable")
  void aRemovalRefusedTwiceLeavesTheResourceRemovable() {
    final Path database = createDatabase();
    final Refusal refusal = new Refusal("the resource must not be removed");
    try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(database)) {
      for (int attempt = 0; attempt < 2; attempt++) {
        assertSame(refusal,
            assertThrows(Refusal.class, () -> bound(refusingRemoval(refusal), () -> db.removeResource(RESOURCE))));
      }
      db.removeResource(RESOURCE);
      assertFalse(db.existsResource(RESOURCE));
    }
  }

  @Test
  @DisplayName("TXN-311: a removal no policy decides on admits no writer")
  void aRemovalNoPolicyDecidesOnAdmitsNoWriter() {
    final Path database = createDatabase();
    final RecordingPolicy policy = new RecordingPolicy() {
      @Override
      public void writerAdmitted(final NodeTrx writer) {
        calls.add("admitted");
      }
    };
    try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(database)) {
      bound(policy, () -> db.removeResource(RESOURCE));
      assertFalse(policy.calls.contains("admitted"), "the default answer admits no writer: " + policy.calls);
      assertFalse(db.existsResource(RESOURCE));
    }
  }

  @Test
  @DisplayName("REST-212: a replacement asks for its target before anything is staged")
  void aReplacementAsksForItsTargetFirst() {
    final Path database = createDatabase();
    final Refusal refusal = new Refusal("the target must not be replaced");
    final RecordingPolicy policy = new RecordingPolicy() {
      @Override
      public void checkResource(final Path databasePath, final String resource, final boolean write) {
        super.checkResource(databasePath, resource, write);
        if (write) {
          throw refusal;
        }
      }
    };
    try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(database)) {
      final List<String> before = db.listResources().stream().map(path -> path.getFileName().toString()).toList();
      assertSame(refusal,
          assertThrows(Refusal.class, () -> bound(policy, () -> db.beginResourceReplacement(RESOURCE))));
      assertEquals(List.of("resource db/" + RESOURCE + " write=true"),
          policy.calls.stream().filter(call -> call.endsWith("write=true")).toList(),
          "the target itself is the first and only write asked for");
      assertEquals(before, db.listResources().stream().map(path -> path.getFileName().toString()).toList());
      // Nothing was staged or reserved: an unbound replacement of the same target starts at once.
      db.beginResourceReplacement(RESOURCE).close();
    }
  }

  /**
   * REST-226: the engine says what it is about to do, and names what it created before writing it.
   */
  @Test
  @DisplayName("a creation, a replacement and a removal are asked about as such")
  void eachKindOfChangeIsAskedAboutAsSuch() {
    final RecordingPolicy policy = new RecordingPolicy() {
      @Override
      public void checkDatabase(final Path database, final boolean write) {
        if (write) {
          calls.add("create database");
        }
      }

      @Override
      public void checkResource(final Path database, final String resource, final boolean write) {
        if (write) {
          calls.add("create resource");
        }
      }

      @Override
      public void checkDatabaseRemoval(final Path database) {
        calls.add("remove database");
      }

      @Override
      public void checkResourceRemoval(final Path database, final String resource) {
        calls.add("remove " + resource);
      }

      @Override
      public void checkResourceReplacement(final Path database, final String resource) {
        calls.add("replace " + resource);
      }

      @Override
      public void databaseCreated(final DatabaseConfiguration database) {
        assertEquals(DatabaseConfiguration.deserialize(database.getDatabaseFile()).getDatabaseId(),
            database.getDatabaseId());
        calls.add("created database");
      }

      @Override
      public void resourceCreated(final ResourceConfiguration resource) {
        assertEquals(ResourceConfiguration.deserialize(resource.getResource()).getIncarnationId(),
            resource.getIncarnationId());
        calls.add("created " + resource.getName());
      }

      @Override
      public void checkWrite(final ResourceSession<?, ?> session) {
        final String write = "write " + session.getResourceConfig().getName();
        if (!calls.getLast().equals(write)) {
          calls.add(write);
        }
      }
    };
    final Path database = temporary.resolve("db");
    ResourceAccessScope.where(policy).run(() -> {
      assertTrue(Databases.createJsonDatabase(new DatabaseConfiguration(database)));
      assertFalse(Databases.createJsonDatabase(new DatabaseConfiguration(database)));
      try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(database)) {
        assertTrue(db.createResource(ResourceConfiguration.newBuilder(RESOURCE).build()));
        assertFalse(db.createResource(ResourceConfiguration.newBuilder(RESOURCE).build()));
        db.beginResourceReplacement(RESOURCE).close();
        policy.calls.add("-");
        db.removeResource(RESOURCE);
      }
      Databases.removeDatabase(database);
    });
    assertEquals(List.of("create database", "created database", "create database", "create resource",
        "created " + RESOURCE, "write " + RESOURCE, "create resource", "replace " + RESOURCE, "-", "remove " + RESOURCE,
        "remove " + RESOURCE, "remove database"), policy.calls);
  }

  /** REST-229: a commit that is completed in the background has begun before the caller goes on. */
  @Test
  @Verifies("REST-229")
  void aCommitInTheBackgroundIsToldToo() throws IOException {
    final Path database = createDatabase();
    final AtomicInteger begun = new AtomicInteger();
    final RecordingPolicy policy = new RecordingPolicy() {
      @Override
      public void commitBegins() {
        begun.incrementAndGet();
      }
    };
    ResourceAccessScope.where(policy).run(() -> {
      try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(database);
          final JsonResourceSession session = db.beginResourceSession(RESOURCE);
          final JsonNodeTrx writer = session.beginNodeTrx(2, AfterCommitState.KEEP_OPEN_ASYNC_COMMIT)) {
        final int before = writer.getRevisionNumber();
        for (int i = 0; i < 5; i++) {
          writer.moveToDocumentRoot();
          writer.moveToFirstChild();
          writer.insertNumberValueAsLastChild(i);
        }
        assertTrue(writer.getRevisionNumber() > before, "nothing was committed on the way");
        assertEquals(writer.getRevisionNumber() - before, begun.get());
        writer.commit();
      }
    });
  }

  /**
   * REST-229: the engine says what stays however the caller ends, when it does, and nothing of what it
   * stages or finds absent. A commit that fails has begun and is not durable.
   */
  @Test
  @Verifies("REST-229")
  void whatIsDurableIsToldOnce() throws IOException {
    final Path database = createDatabase();
    final RecordingPolicy policy = new RecordingPolicy() {
      @Override
      public void checkDatabase(final Path path, final boolean write) {}

      @Override
      public void checkResource(final Path path, final String resource, final boolean write) {}

      @Override
      public void commitBegins() {
        // A replacement may take several commits to stage its content.
        if (calls.isEmpty() || !calls.getLast().equals("begins")) {
          calls.add("begins");
        }
      }

      @Override
      public void saved(final NodeTrx writer) {
        calls.add("saved " + writer.getResourceSession().getResourceConfig().getName());
      }

      @Override
      public void replaced(final Path path, final String resource) {
        assertEquals(database, path);
        calls.add("replaced " + resource);
      }

      @Override
      public void removed(final Path path, final @Nullable String resource) {
        assertEquals(database, path);
        assertFalse(Files.exists(resource == null
            ? path
            : path.resolve("resources").resolve(resource)));
        calls.add("removed " + resource);
      }
    };
    ResourceAccessScope.where(policy).run(() -> {
      try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(database)) {
        try (final JsonResourceSession session = db.beginResourceSession(RESOURCE);
            final JsonNodeTrx writer = session.beginNodeTrx()) {
          policy.calls.clear();
          policy.calls.add("-");
          writer.moveToFirstChild();
          writer.insertNumberValueAsLastChild(3);
          assertEquals(List.of("-"), policy.calls);
          writer.commit();
        }
        try (final JsonResourceSession session = db.beginResourceSession(RESOURCE);
            final JsonNodeTrx writer = session.beginNodeTrx()) {
          final Refusal failure = new Refusal("the commit fails");
          writer.addPreCommitHook(_ -> {
            throw failure;
          });
          policy.calls.add("-");
          writer.moveToFirstChild();
          writer.insertNumberValueAsLastChild(4);
          assertSame(failure, assertThrows(Refusal.class, writer::commit));
          writer.rollback();
        }
        policy.calls.add("-");
        try (final var replacement = db.beginResourceReplacement(RESOURCE)) {
          assertTrue(db.createResource(ResourceConfiguration.newBuilder(replacement.stagedResourceName()).build()));
          try (final JsonResourceSession session = db.beginResourceSession(replacement.stagedResourceName());
              final JsonNodeTrx writer = session.beginNodeTrx()) {
            writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[5]"));
          }
          assertFalse(policy.calls.contains("replaced " + RESOURCE));
          replacement.publish();
        }
        policy.calls.add("-");
        db.removeResource("absent");
        db.removeResource(RESOURCE);
      }
      Databases.removeDatabase(database);
      Databases.removeDatabase(database);
    });
    assertEquals(List.of("-", "begins", "saved " + RESOURCE, "-", "begins", "-", "begins", "replaced " + RESOURCE, "-",
        "removed " + RESOURCE, "removed null"), policy.calls.stream().filter(call -> !call.equals("write")).toList());

    policy.calls.clear();
    try (final var staging = new PrivateStagingDatabase(temporary)) {
      ResourceAccessScope.where(policy).run(() -> staging.scope().run(() -> {
        Databases.createJsonDatabase(new DatabaseConfiguration(staging.database()));
        try (final var db = Databases.openJsonDatabase(staging.database())) {
          assertTrue(db.createResource(ResourceConfiguration.newBuilder(RESOURCE).build()));
        }
        write(staging.database());
        try (final var db = Databases.openJsonDatabase(staging.database())) {
          db.removeResource(RESOURCE);
        }
      }));
    }
    assertTrue(policy.calls.stream().noneMatch(call -> call.startsWith("saved") || call.startsWith("removed")),
        policy.calls.toString());
  }

  /** A policy that does not tell the kinds apart is asked for every one of them as for a write. */
  @Test
  @DisplayName("a policy that knows only writes refuses every kind of change")
  void aPolicyThatKnowsOnlyWritesRefusesEveryKindOfChange() {
    final Path database = createDatabase();
    final Path empty = temporary.resolve("empty");
    assertTrue(Databases.createJsonDatabase(new DatabaseConfiguration(empty)));
    final ResourceAccessScope.Policy policy = new RecordingPolicy() {
      @Override
      public void checkDatabase(final Path path, final boolean write) {
        if (write) {
          throw new Refusal("database");
        }
      }

      @Override
      public void checkResource(final Path path, final String resource, final boolean write) {
        if (write) {
          throw new Refusal("resource");
        }
      }
    };
    ResourceAccessScope.where(policy).run(() -> {
      assertThrows(Refusal.class, () -> Databases.removeDatabase(database));
      assertThrows(Refusal.class, () -> Databases.removeDatabase(empty));
      assertThrows(Refusal.class,
          () -> Databases.createJsonDatabase(new DatabaseConfiguration(temporary.resolve("other"))));
      try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(database)) {
        assertThrows(Refusal.class, () -> db.removeResource(RESOURCE));
        assertThrows(Refusal.class, () -> db.beginResourceReplacement(RESOURCE));
        assertThrows(Refusal.class, () -> db.createResource(ResourceConfiguration.newBuilder("other").build()));
        try (final JsonResourceSession session = db.beginResourceSession(RESOURCE)) {
          assertThrows(Refusal.class, session::beginNodeTrx);
        }
      }
    });
    try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(database)) {
      assertEquals(1, db.listResources().size());
    }
    assertTrue(Databases.existsDatabase(empty));
    assertFalse(Databases.existsDatabase(temporary.resolve("other")));
  }

  @Test
  @DisplayName("the index controller of an XML writer is a write")
  void theIndexControllerOfAnXmlWriterIsAWrite() {
    final Path database = temporary.resolve("xml");
    Databases.createXmlDatabase(new DatabaseConfiguration(database));
    try (final Database<XmlResourceSession> db = Databases.openXmlDatabase(database)) {
      assertTrue(db.createResource(ResourceConfiguration.newBuilder(RESOURCE).build()));
      try (final XmlResourceSession session = db.beginResourceSession(RESOURCE)) {
        final RecordingPolicy policy = new RecordingPolicy();
        ResourceAccessScope.where(policy).run(() -> session.getRtxIndexController(1));
        assertEquals(List.of(), policy.calls);
        ResourceAccessScope.where(policy).run(() -> session.getWtxIndexController(1));
        assertEquals(List.of("resource xml/" + RESOURCE + " write=true"), policy.calls);
      }
    }
  }

  @Test
  @DisplayName("a file of the server is the bound policy's to refuse, and nobody's without one")
  void aServerFileIsThePolicysToRefuse() {
    ResourceAccessScope.checkServerFile();
    ResourceAccessScope.where(new RecordingPolicy()).run(ResourceAccessScope::checkServerFile);
    final ResourceAccessScope.Policy noFiles = new RecordingPolicy() {
      @Override
      public void checkServerFile() {
        throw new Refusal("server file");
      }
    };
    assertThrows(Refusal.class, () -> ResourceAccessScope.where(noFiles).run(ResourceAccessScope::checkServerFile));
  }
}
