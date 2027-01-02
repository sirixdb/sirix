package io.sirix.crash;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.index.projection.XmlProjectionOracle;
import io.sirix.index.projection.XmlRandomEdits;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Random;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * A process that edits an XML resource with projection indexes is killed at a random point. Every
 * revision that is left has the indexes of its document, and so have the commits made after the
 * recovery.
 */
@Verifies("TXN-916")
final class XmlProjectionCrashRecoveryTest {

  private static final Logger LOGGER = LoggerFactory.getLogger(XmlProjectionCrashRecoveryTest.class);

  @TempDir
  Path directory;

  @Test
  void everyRevisionLeftByAKilledWriterHasItsIndexes() throws Exception {
    assumeTrue(Boolean.getBoolean("sirix.crash.run"), "opt-in with -Dsirix.crash.run=true: it kills processes");
    final int iterations = Integer.getInteger("sirix.crash.iterations", 25);
    final Random random = new Random(915);
    int insideACommit = 0;
    for (int seed = 1; seed <= iterations; seed++) {
      final Path work = Files.createDirectory(directory.resolve("kill-" + seed));
      final int acknowledged = runAndKill(work, seed, 20 + random.nextInt(600));
      if (leftACommitMarker(work.resolve("db"))) {
        insideACommit++;
      }
      verify(work, seed, acknowledged);
    }
    LOGGER.info("{} writers killed, {} of them inside a commit", iterations, insideACommit);
  }

  /** @return the last revision whose commit had returned */
  private static int runAndKill(final Path work, final int seed, final int killAfterMillis)
      throws IOException, InterruptedException {
    final Path ack = work.resolve("ack");
    final Path log = work.resolve("writer.log");
    final Process writer = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
        "-Xmx512m", "--enable-native-access=ALL-UNNAMED", "--add-modules", "jdk.incubator.vector", "--add-opens",
        "java.base/sun.nio.ch=ALL-UNNAMED", "--add-opens", "java.base/java.nio=ALL-UNNAMED", "-cp",
        System.getProperty("java.class.path"), XmlProjectionCrashWriterMain.class.getName(),
        work.resolve("db").toString(), ack.toString(), Integer.toString(seed)).redirectErrorStream(true)
                                                                              .redirectOutput(log.toFile())
                                                                              .start();
    try {
      final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
      while (writer.isAlive() && (!Files.exists(ack) || Files.size(ack) == 0)) {
        assertTrue(System.nanoTime() < deadline, "no commit within a minute");
        Thread.sleep(5);
      }
      Thread.sleep(killAfterMillis);
      assertTrue(writer.isAlive(), () -> "the writer ended by itself, seed " + seed + ":\n" + read(log));
    } finally {
      writer.destroyForcibly();
      assertTrue(writer.waitFor(30, TimeUnit.SECONDS), "the killed writer is still there");
    }
    // The last line may be cut by the kill.
    final String lines = Files.readString(ack, StandardCharsets.US_ASCII);
    final String[] whole = lines.substring(0, lines.lastIndexOf('\n') + 1).split("\n");
    return Integer.parseInt(whole[whole.length - 1]);
  }

  private static boolean leftACommitMarker(final Path database) {
    return Files.exists(database.resolve(DatabaseConfiguration.DatabasePaths.DATA.getFile())
                                .resolve(XmlProjectionCrashWriterMain.RESOURCE)
                                .resolve(ResourceConfiguration.ResourcePaths.TRANSACTION_INTENT_LOG.getPath())
                                .resolve(".commit"));
  }

  private static String read(final Path log) {
    try {
      return Files.readString(log);
    } catch (final IOException unreadable) {
      return unreadable.toString();
    }
  }

  private static void verify(final Path work, final int seed, final int acknowledged) {
    final String where = "seed " + seed;
    try (final var database = Databases.openXmlDatabase(work.resolve("db"));
        final XmlResourceSession session = database.beginResourceSession(XmlProjectionCrashWriterMain.RESOURCE)) {
      final int last = session.getMostRecentRevisionNumber();
      assertTrue(last >= acknowledged, where + ": revision " + acknowledged + " is lost, the last is " + last);
      check(session, 1, last, where);
      final XmlRandomEdits edits = new XmlRandomEdits(new Random(seed));
      try (final XmlNodeTrx trx = session.beginNodeTrx()) {
        for (int commit = 0; commit < 3; commit++) {
          edits.apply(trx, new StringBuilder());
          trx.commit();
        }
      }
      assertEquals(last + 3, session.getMostRecentRevisionNumber(), where);
      check(session, Math.max(1, last - 1), last + 3, where + " after the recovery");
    }
  }

  private static void check(final XmlResourceSession session, final int from, final int to, final String where) {
    for (int revision = from; revision <= to; revision++) {
      for (final IndexDef definition : XmlProjectionCrashWriterMain.definitions()) {
        XmlProjectionOracle.assertIndex(session, revision, definition, where + ", revision " + revision);
      }
    }
  }
}
