package io.sirix.format.corpus;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.User;
import io.sirix.api.Database;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.index.aggregate.DerivedIndexTestSupport;
import org.jspecify.annotations.Nullable;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.SortedSet;
import java.util.TreeSet;
import java.util.UUID;
import java.util.function.Consumer;

/**
 * Writes the history of one corpus store through the public write interface and keeps a plain model
 * of it (FMT-406, FMT-407).
 *
 * <p>
 * The model never reads the store: every operation changes both. Its state after each commit is the
 * expected content of that revision and goes to {@value #EXPECTED} beside the store. Nothing here
 * knows a byte of the format.
 *
 * @param <R> the read transactions of the resource
 * @param <W> its write transaction
 * @param <S> its session
 */
abstract class CorpusHistory<R extends NodeReadOnlyTrx & NodeCursor, W extends NodeTrx & NodeCursor, S extends ResourceSession<R, W>>
    implements AutoCloseable {

  /** The database, below the directory of a member. */
  static final String STORE = "store";
  static final String RESOURCE = "resource";
  /** The expected contents, below the directory of a member. */
  static final String EXPECTED = "expected.txt";
  /**
   * The operations the script used, below the directory of a member; not all of them leave a mark in
   * the store.
   */
  static final String OPERATIONS = "operations.txt";

  /** The clock of the corpus: revision {@code n} is committed {@code n} seconds after this. */
  static final Instant EPOCH = Instant.parse("2026-01-01T00:00:00Z");
  static final User USER = new User("corpus", new UUID(0x5349524958444221L, 0x434f525055533130L));

  private final Path member;
  private final Database<S> database;
  private final S session;
  private final boolean fixedClock;
  private final List<List<String>> contents = new ArrayList<>();
  private final SortedSet<String> operations = new TreeSet<>();
  private final List<Path> scratch = new ArrayList<>();
  private @Nullable W trx;

  CorpusHistory(final Path member, final ResourceConfiguration.Builder settings) {
    this.member = Objects.requireNonNull(member);
    final Path directory = member.resolve(STORE);
    final DatabaseConfiguration configuration = new DatabaseConfiguration(directory).setDatabaseId(databaseId(member));
    database = create(configuration, directory);
    final ResourceConfiguration built = settings.build();
    fixedClock = built.customCommitTimestamps();
    database.createResource(built);
    session = database.beginResourceSession(RESOURCE);
  }

  abstract Database<S> create(DatabaseConfiguration configuration, Path directory);

  /**
   * The content the model holds now: the start of the document, then its records; empty: no document.
   */
  abstract List<String> content();

  /** Sets the model to a content {@link #content()} returned earlier. */
  abstract void restore(List<String> content);

  /** Creates indexes over the open write transaction. */
  abstract CorpusHistory<R, W, S> index(IndexDef... definitions);

  /** The settings a reproducible member starts from: a fixed identity, a fixed clock and no salt. */
  static ResourceConfiguration.Builder settings(final String member) {
    return fixed(ResourceConfiguration.newBuilder(RESOURCE), member);
  }

  static ResourceConfiguration.Builder fixed(final ResourceConfiguration.Builder settings, final String member) {
    return settings.resourceUuid(identity(member)).customCommitTimestamps(true).saltRecordPages(false);
  }

  static UUID identity(final String member) {
    return UUID.nameUUIDFromBytes(("sirix corpus 1.0/" + member).getBytes(StandardCharsets.UTF_8));
  }

  /** A fixed positive database id; a second database with the same id in one process gets another. */
  private static long databaseId(final Path member) {
    return identity(member.getFileName().toString()).getMostSignificantBits() >>> 1;
  }

  /** Records that the script uses an operation of the write interface. */
  final void uses(final String operation) {
    operations.add(operation);
  }

  final W trx() {
    if (trx == null) {
      trx = session.beginNodeTrx();
    }
    return trx;
  }

  final S session() {
    return session;
  }

  /** A directory for files that are not part of a store; it is deleted when the history is closed. */
  final Path scratch() {
    try {
      final Path directory = Files.createTempDirectory("sirix-corpus-scratch");
      scratch.add(directory);
      return directory;
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  static void require(final boolean moved) {
    if (!moved) {
      throw new IllegalStateException("The script addresses a node that is not there");
    }
  }

  final int commit() {
    final int revision = trx().getRevisionNumber();
    if (fixedClock) {
      trx().commit("revision " + revision, EPOCH.plusSeconds(revision));
    } else {
      trx().commit("revision " + revision);
    }
    // The hidden resource of a temporal aggregate is written by a worker; one revision at a time.
    DerivedIndexTestSupport.await(session);
    contents.add(content());
    return revision;
  }

  /** Runs maintenance that changes no content and may commit revisions of its own. */
  final void maintain(final Consumer<W> maintenance) {
    uses("rank-pass");
    maintenance.accept(trx());
    while (contents.size() < trx().getRevisionNumber() - 1) {
      contents.add(content());
    }
  }

  final void revertTo(final int revision) {
    uses("revert");
    trx().revertTo(revision);
    restore(contents.get(revision - 1));
    commit();
  }

  final void truncateTo(final int revision) {
    uses("truncate");
    final W writer = trx();
    writer.truncateTo(revision);
    contents.subList(revision, contents.size()).clear();
    restore(contents.get(revision - 1));
    writer.close();
    trx = null;
  }

  @Override
  public final void close() throws IOException {
    try (database; session) {
      if (trx != null) {
        trx.close();
      }
    }
    for (final Path directory : scratch) {
      CorpusFiles.delete(directory);
    }
    ExpectedContents.write(member.resolve(EXPECTED), contents);
    final StringBuilder used = new StringBuilder();
    operations.forEach(operation -> used.append(operation).append('\n'));
    Files.writeString(member.resolve(OPERATIONS), used);
  }

  /** Index numbers and definitions are created one after the other: a set has no fixed order. */
  static List<Set<IndexDef>> oneByOne(final IndexDef... definitions) {
    return List.of(definitions).stream().map(Set::of).toList();
  }
}
