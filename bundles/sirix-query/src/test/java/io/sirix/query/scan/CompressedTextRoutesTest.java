/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.scan;

import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.StringCompressionType;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * A resource that compresses its texts answers with the texts, also where a route cannot take a
 * whole column of a page: a field whose name occurs at another place as well, and a resource
 * without a path summary.
 */
@Verifies("QRY-206")
final class CompressedTextRoutesTest {

  private static final String TEXT = "a compressible text of several words, number ";

  /** More than one record page. */
  private static final int RECORDS = 700;

  @TempDir
  Path dir;

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  @DisplayName("groupings, comparisons and distinct counts read the text of a field that is compressed")
  void compressedTextsAnswerAsTheInterpreterDoes(final VersioningType versioning) throws Exception {
    final QryFixture fixture = new QryFixture(dir, "qry-compressed");
    fixture.store("any.jn", "[]");
    for (final boolean summary : new boolean[] {true, false}) {
      for (final boolean nested : new boolean[] {true, false}) {
        final String resource = "texts-" + summary + "-" + nested + ".jn";
        store(fixture, resource, versioning, summary, nested);
        for (int revision = 1; revision <= 3; revision++) {
          final String src = fixture.srcAt(resource, revision);
          for (final String query : queries(src)) {
            assertEquals(QryRows.interpreter(fixture, query), QryRows.wired(fixture, query), query);
          }
        }
      }
    }
  }

  private static List<String> queries(final String src) {
    return List.of("for $r in " + src + " let $t := $r.t group by $t return {\"t\": $t, \"count\": count($r)}",
        "for $r in " + src + " let $t := $r.in.t group by $t return {\"t\": $t, \"count\": count($r)}",
        "count(distinct-values(for $r in " + src + " return $r.t))",
        "count(for $r in " + src + " where $r.t eq \"" + TEXT + "3\" return $r)",
        "count(for $r in " + src + " where $r.t eq \"changed\" return $r)",
        "sum(for $r in " + src + " where $r.t eq \"" + TEXT + "3\" return $r.id)");
  }

  /** Two later revisions change one text each, so that a page is put together from its fragments. */
  private void store(final QryFixture fixture, final String resource, final VersioningType versioning,
      final boolean summary, final boolean nested) {
    final StringBuilder records = new StringBuilder("[");
    for (int i = 0; i < RECORDS; i++) {
      records.append(i == 0
          ? ""
          : ",").append("{\"id\":").append(i).append(",\"t\":\"").append(TEXT).append(i % 9).append('"');
      if (nested) {
        records.append(",\"in\":{\"t\":\"").append(TEXT).append("inside ").append(i % 5).append("\"}");
      }
      records.append('}');
    }
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(dir.resolve(fixture.db()))) {
      database.createResource(ResourceConfiguration.newBuilder(resource)
                                                   .buildPathSummary(summary)
                                                   .versioningApproach(versioning)
                                                   .stringCompressionType(StringCompressionType.FSST)
                                                   .build());
      try (JsonResourceSession session = database.beginResourceSession(resource);
          JsonNodeTrx trx = session.beginNodeTrx()) {
        trx.insertSubtreeAsFirstChild(JsonShredder.createStringReader(records.append(']').toString()),
            JsonNodeTrx.Commit.NO);
        trx.commit();
        for (int record = 0; record < 2; record++) {
          trx.moveToDocumentRoot();
          trx.moveToFirstChild();
          trx.moveToFirstChild();
          for (int i = 0; i < record; i++) {
            trx.moveToRightSibling();
          }
          trx.moveToFirstChild();
          trx.moveToRightSibling();
          trx.setStringValue("changed");
          trx.commit();
        }
      }
    }
  }
}
