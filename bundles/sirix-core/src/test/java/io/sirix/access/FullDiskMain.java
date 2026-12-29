/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access;

import io.sirix.api.Database;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.exception.CommitOutcomeUnknownException;
import io.sirix.io.StorageType;
import io.sirix.io.fault.FaultedShape;
import io.sirix.io.fault.FaultedStore;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * The two processes of {@link FullDiskTest}, on a file system of a few megabytes.
 *
 * <p>
 * {@code fill <directory> <storage> <program>} commits until the disk is full and prints
 * {@code returned <n> <outcome>}: the newest revision whose commit returned and how the next one
 * ended. {@code check <directory>} opens the store in a new process with space on the disk, commits
 * once more and prints {@code reopened <n>}, or {@code wrong <revision>}.
 */
public final class FullDiskMain {

  private static final FaultedShape SHAPE = FaultedShape.JSON;

  private FullDiskMain() {
    throw new AssertionError("no instances");
  }

  public static void main(final String[] arguments) throws IOException {
    final Path directory = Path.of(arguments[1]);
    if (arguments[0].equals("fill")) {
      fill(directory, StorageType.valueOf(arguments[2]), arguments[3]);
    } else {
      check(directory.resolve("db"));
    }
  }

  private static void fill(final Path directory, final StorageType storage, final String program) throws IOException {
    final Path database = directory.resolve("db");
    final Path filler = directory.resolve("filler");
    SHAPE.create(database, storage);
    int returned = 1;
    String outcome = "none";
    try (final Database<? extends ResourceSession<?, ?>> db = SHAPE.open(database);
        final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
      final boolean appends = program.equals("appends");
      occupy(filler, appends
          ? 600_000
          : 0);
      try {
        while (true) {
          final NodeTrx wtx = session.beginNodeTrx();
          try {
            if (appends) {
              SHAPE.append(wtx, returned + 1);
            } else {
              // The commit writes a catalogue file, for which the full disk has no block.
              FaultedShape.defineIndex((JsonResourceSession) session, (JsonNodeTrx) wtx);
            }
            wtx.commit();
            returned++;
            wtx.close();
            if (!appends) {
              break;
            }
          } catch (final RuntimeException failure) {
            outcome = CommitOutcomeUnknownException.findIn(failure) == null
                ? "failed"
                : "unknown";
            throw failure;
          }
        }
      } catch (final RuntimeException full) {
        System.err.println(full);
      }
      Files.delete(filler);
    }
    System.out.println("returned " + returned + " " + outcome);
  }

  private static void occupy(final Path filler, final long rest) throws IOException {
    try (final OutputStream out = Files.newOutputStream(filler)) {
      final byte[] block = new byte[4096];
      while (Files.getFileStore(filler).getUsableSpace() > rest) {
        out.write(block);
      }
    }
  }

  private static void check(final Path database) {
    try (final Database<? extends ResourceSession<?, ?>> db = SHAPE.open(database);
        final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
      final int newest = session.getMostRecentRevisionNumber();
      for (int revision = 1; revision <= newest; revision++) {
        final String answers = SHAPE.answers(session, revision, revision);
        // Record r is the last one of revision r; the program that defines an index appends none.
        if (!answers.contains("\"n\":1,") || (revision > 2
            && !(answers.contains("\"n\":" + revision + ",") && !answers.contains("\"n\":" + (revision + 1) + ",")))) {
          System.out.println("wrong " + revision);
          return;
        }
      }
      final NodeTrx wtx = session.beginNodeTrx();
      SHAPE.append(wtx, newest + 1);
      wtx.commit();
      wtx.close();
      System.out.println("reopened " + newest);
    }
  }
}
