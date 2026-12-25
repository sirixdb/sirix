/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.benchmark;

import io.brackit.query.Query;
import io.sirix.access.Databases;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.axis.DescendantAxis;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.settings.VersioningType;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.io.PrintWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * Writes what a store answers, so that two builds can be compared byte by byte before their times
 * are: every node's history in the first, a middle and the last revision, the document in these
 * revisions, the values of some nodes over all revisions, and queries along the time axes.
 *
 * <p>
 * Usage: {@code NodeHistoryAnswersMain <stores> <size> <versioning> <shape> <file>}; a store that
 * is missing is built.
 * </p>
 */
public final class NodeHistoryAnswersMain {

  private static final int SAMPLES = 25;

  private NodeHistoryAnswersMain() {}

  /** Entry point. */
  public static void main(final String[] args) throws IOException {
    BenchLogging.silenceRootLogger();
    final Path root = Path.of(args[0]);
    final int size = Integer.parseInt(args[1]);
    final NodeHistoryStores.Shape shape = NodeHistoryStores.Shape.valueOf(args[3]);
    final Path store = NodeHistoryStores.locate(root, shape, size, VersioningType.valueOf(args[2]));
    try (PrintWriter out = new PrintWriter(Files.newBufferedWriter(Path.of(args[4]), StandardCharsets.UTF_8))) {
      try (Database<JsonResourceSession> database = Databases.openJsonDatabase(store);
          JsonResourceSession session = database.beginResourceSession(NodeHistoryStores.RESOURCE)) {
        final int newest = session.getMostRecentRevisionNumber();
        for (final int revision : new int[] {1, (newest + 1) / 2, newest}) {
          revision(out, session, revision);
        }
        samples(out, session, shape, shape.members(size), newest);
      }
      queries(out, root, store.getFileName().toString());
      if (out.checkError()) {
        throw new IOException("cannot write " + args[4]);
      }
    }
  }

  private static void revision(final PrintWriter out, final JsonResourceSession session, final int revision) {
    try (JsonNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx(revision)) {
      final long last = rtx.getMaxNodeKey();
      out.println("revision " + revision + " nodes " + last);
      for (long key = 0; key <= last + 1_100; key++) {
        history(out, key, NodeHistoryBenchmark.history(rtx, key));
      }
      rtx.moveToDocumentRoot();
      for (final var axis = new DescendantAxis(rtx); axis.hasNext();) {
        out.print(axis.nextLong());
        out.print(' ');
        out.println(rtx.isNumberValue()
            ? rtx.getNumberValue().toString()
            : rtx.getKind() + " " + rtx.getValue());
      }
    }
  }

  private static void history(final PrintWriter out, final long key, final int[] revisions) {
    out.print(key);
    for (final int revision : revisions) {
      out.print(' ');
      out.print(revision);
    }
    out.println();
  }

  private static void samples(final PrintWriter out, final JsonResourceSession session,
      final NodeHistoryStores.Shape shape, final int size, final int newest) {
    final long first;
    try (JsonNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx()) {
      first = NodeHistoryStores.firstMember(rtx);
    }
    for (int sample = 0; sample < SAMPLES; sample++) {
      final long key = shape.numberKey(first, size, sample);
      history(out, key, session.getRecordChangeRevisions(key));
      session.scanRecordHistory(key,
          (revision, record) -> out.println(revision + " " + record.getNodeKey() + " " + record.getKind()));
      for (int revision = 1; revision <= newest; revision++) {
        try (JsonNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx(revision)) {
          history(out, key, NodeHistoryBenchmark.history(rtx, key));
          out.println(rtx.moveTo(key)
              ? rtx.getNumberValue().toString()
              : "none");
        }
      }
    }
  }

  private static void queries(final PrintWriter out, final Path root, final String database) {
    final String document = "jn:doc('" + database + "','" + NodeHistoryStores.RESOURCE + "')";
    final String[] queries = {"count(" + document + "[])", "count(jn:all-times(" + document + "))",
        "jn:all-times(" + document + "[7])", "jn:past(" + document + "[0])", "jn:first(" + document + "[2])",
        "jn:previous(" + document + "[2])", "for $version in jn:past(" + document + ") return count($version[])",
        "sum(for $member in " + document + "[] return count($member))"};
    try (BasicJsonDBStore store = BasicJsonDBStore.newBuilder().location(root).build();
        SirixQueryContext context = SirixQueryContext.createWithJsonStore(store);
        SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store)) {
      for (final String query : queries) {
        final ByteArrayOutputStream answer = new ByteArrayOutputStream();
        try (PrintStream sink = new PrintStream(answer, true, StandardCharsets.UTF_8)) {
          new Query(chain, query).serialize(context, sink);
        }
        out.println(query + " -> " + answer.toString(StandardCharsets.UTF_8));
      }
    }
  }
}
