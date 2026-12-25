package io.sirix.property;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.User;
import io.sirix.api.Database;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.exception.SirixRevisionInUseException;
import io.sirix.exception.SirixRevisionInUseException.OpenReader;
import io.sirix.exception.SirixRevisionInUseException.ReaderKind;
import io.sirix.index.path.summary.PathSummaryReader;
import io.sirix.io.StorageType;
import io.sirix.spec.Verifies;
import io.sirix.utils.OS;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.constraints.IntRange;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * TXN-404 over generated sets of open readers and truncation targets. The oracle is the entry
 * itself: exactly the readers above the target are named, a refusal changes nothing, and the call
 * succeeds once they are closed, with every other reader still on its revision.
 */
@Verifies("TXN-404")
final class TruncateReaderFencePropertyTest {

  private static final int HEAD = 5;

  enum Model {
    JSON, XML
  }

  enum Kind {
    NODE, STORAGE, PATH_SUMMARY
  }

  /** One reader to open: at which revision, of which kind, through which of two sessions. */
  record Opening(int revision, Kind kind, boolean secondSession) {
  }

  /** An open reader with the identity a refusal has to report. */
  private record Held(OpenReader identity, AutoCloseable resource, StorageEngineReader reader, Instant committed) {
  }

  @Provide
  Arbitrary<List<Opening>> openings() {
    return Combinators.combine(Arbitraries.integers().between(0, HEAD), Arbitraries.of(Kind.class),
        Arbitraries.of(true, false)).as(Opening::new).list().ofMaxSize(24);
  }

  @Property(tries = 60)
  void exactlyTheReadersAboveTheTargetBlockIt(@ForAll("openings") final List<Opening> openings,
      @ForAll @IntRange(min = 0, max = HEAD) final int target, @ForAll final Model model, @ForAll final boolean mapped,
      @ForAll final boolean pendingChanges) throws Exception {
    final Path root = Files.createTempDirectory("sirix-truncate-fence-");
    final Path path = root.resolve("db");
    try {
      // Windows does not shorten a mapped file (TXN-404), so nothing is truncated there.
      check(path, openings, target, model, mapped && !OS.isWindows()
          ? StorageType.MEMORY_MAPPED
          : StorageType.FILE_CHANNEL, pendingChanges);
    } finally {
      Databases.removeDatabase(path);
      Files.delete(root);
    }
  }

  private static void check(final Path path, final List<Opening> openings, final int target, final Model model,
      final StorageType storage, final boolean pendingChanges) throws Exception {
    try (Database<? extends ResourceSession<?, ?>> database = open(path, model)) {
      database.createResource(
          ResourceConfiguration.newBuilder("resource").storageType(storage).buildPathSummary(true).build());
      try (ResourceSession<?, ?> first = database.beginResourceSession("resource");
          Database<? extends ResourceSession<?, ?>> otherHandle = open(path, model);
          ResourceSession<?, ?> second = otherHandle.beginResourceSession("resource")) {
        for (int revision = 1; revision <= HEAD; revision++) {
          try (NodeTrx writer = first.beginNodeTrx()) {
            change(writer);
            writer.commit();
          }
        }
        final List<Held> held = new ArrayList<>();
        for (final Opening opening : openings) {
          held.add(open(opening, opening.secondSession()
              ? second
              : first));
        }
        final List<Held> above = held.stream()
                                     .filter(reader -> reader.identity().revision() > target)
                                     .sorted(Comparator.comparingInt((Held reader) -> reader.identity().revision())
                                                       .thenComparingInt(reader -> reader.identity().id()))
                                     .toList();
        try (NodeTrx writer = first.beginNodeTrx()) {
          if (pendingChanges) {
            change(writer);
          }
          for (int closed = 0; closed < above.size(); closed++) {
            final byte[] settings = settings(first);
            final SirixRevisionInUseException refusal =
                assertThrows(SirixRevisionInUseException.class, () -> writer.truncateTo(target));
            assertEquals(target, refusal.getTargetRevision());
            assertEquals(above.subList(closed, above.size()).stream().map(Held::identity).toList(),
                refusal.getReaders());
            assertEquals(new String(settings), new String(settings(first)));
            assertEquals(HEAD, first.getMostRecentRevisionNumber());
            assertAllReadTheirRevision(held.stream().filter(reader -> !reader.reader().isClosed()).toList());
            above.get(closed).resource().close();
          }
          writer.truncateTo(target);
          assertEquals(target, second.getMostRecentRevisionNumber());
          writer.rollback();
        }
        final List<Held> kept = held.stream().filter(reader -> reader.identity().revision() <= target).toList();
        assertAllReadTheirRevision(kept);
        for (final Held reader : kept) {
          reader.resource().close();
        }
      }
    }
  }

  private static void assertAllReadTheirRevision(final List<Held> readers) {
    for (final Held reader : readers) {
      assertEquals(reader.identity().revision(), reader.reader().getRevisionNumber());
      assertEquals(reader.committed(), committed(reader.reader()));
    }
  }

  private static Instant committed(final StorageEngineReader reader) {
    return Instant.EPOCH.plusNanos(reader.getActualRevisionRootPage().getRevisionTimestampMicros() * 1000L);
  }

  private static Held open(final Opening opening, final ResourceSession<?, ?> session) {
    return switch (opening.kind()) {
      case NODE -> {
        final NodeReadOnlyTrx transaction = session.beginNodeReadOnlyTrx(opening.revision());
        yield held(ReaderKind.NODE_READ_TRANSACTION, transaction.getId(), opening, transaction,
            transaction.getStorageEngineReader());
      }
      case STORAGE -> {
        final StorageEngineReader reader = session.beginStorageEngineReader(opening.revision());
        yield held(ReaderKind.STORAGE_ENGINE_READER, reader.getTrxId(), opening, reader, reader);
      }
      case PATH_SUMMARY -> {
        final PathSummaryReader summary = session.openPathSummary(opening.revision());
        yield held(ReaderKind.STORAGE_ENGINE_READER, summary.getStorageEngineReader().getTrxId(), opening, summary,
            summary.getStorageEngineReader());
      }
    };
  }

  private static Held held(final ReaderKind kind, final int id, final Opening opening, final AutoCloseable resource,
      final StorageEngineReader reader) {
    return new Held(new OpenReader(kind, id, opening.revision()), resource, reader, committed(reader));
  }

  private static byte[] settings(final ResourceSession<?, ?> session) throws IOException {
    return Files.readAllBytes(session.getResourcePath().resolve("ressetting.obj"));
  }

  private static void change(final NodeTrx writer) {
    writer.moveTo(0);
    if (writer instanceof JsonNodeTrx json) {
      if (!json.moveToFirstChild()) {
        json.insertArrayAsFirstChild();
      }
      json.insertArrayAsFirstChild();
    } else {
      final XmlNodeTrx xml = (XmlNodeTrx) writer;
      if (!xml.moveToFirstChild()) {
        xml.insertElementAsFirstChild(new QNm("root"));
      }
      xml.insertElementAsFirstChild(new QNm("child"));
    }
  }

  private static Database<? extends ResourceSession<?, ?>> open(final Path path, final Model model) {
    final User user = new User("user", UUID.randomUUID());
    if (model == Model.JSON) {
      if (!Databases.existsDatabase(path)) {
        Databases.createJsonDatabase(new DatabaseConfiguration(path));
      }
      return Databases.openJsonDatabase(path, user);
    }
    if (!Databases.existsDatabase(path)) {
      Databases.createXmlDatabase(new DatabaseConfiguration(path));
    }
    return Databases.openXmlDatabase(path, user);
  }
}
