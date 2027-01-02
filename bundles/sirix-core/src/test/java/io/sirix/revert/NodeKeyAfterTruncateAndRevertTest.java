/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.revert;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import io.brackit.query.atomic.QNm;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * VER-104 where a truncation and a revert meet, and where commits run in the background: the keys
 * of the removed revisions are free again, those of the revisions that stay are not, whichever of
 * them a revert brings back.
 */
@Verifies("VER-104")
final class NodeKeyAfterTruncateAndRevertTest {

  private static final String RESOURCE = "resource";

  @TempDir
  Path temporary;

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  @DisplayName("JSON: a revert after a truncation allocates above the retained head")
  void jsonRevertAfterATruncation(final VersioningType versioning) {
    final Path path = temporary.resolve("json");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    final long third;
    try (final var database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE).versioningApproach(versioning).build());
      try (final var session = database.beginResourceSession(RESOURCE)) {
        try (final var writer = session.beginNodeTrx()) {
          writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{}"), JsonNodeTrx.Commit.NO);
          member(writer, "a");
          writer.commit(); // 1
          member(writer, "b");
          writer.commit(); // 2
          third = member(writer, "c");
          writer.commit(); // 3
        }
        try (final var writer = session.beginNodeTrx()) {
          writer.truncateTo(2);
        }
      }
    }
    Databases.clearGlobalCaches();
    try (final var database = Databases.openJsonDatabase(path);
        final var session = database.beginResourceSession(RESOURCE)) {
      assertEquals(2, session.getMostRecentRevisionNumber());
      try (final var writer = session.beginNodeTrx()) {
        writer.revertTo(1);
        assertEquals(third, member(writer, "d"), "only the removed revision used this key");
        writer.commit(); // 3 again
        writer.revertTo(2);
        assertTrue(member(writer, "e") > third, "a key of the revision before the second revert");
        writer.commit(); // 4
      }
      assertOneMemberPerKey(session, 4);
    }
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  @DisplayName("XML: a revert after a truncation allocates above the retained head")
  void xmlRevertAfterATruncation(final VersioningType versioning) {
    final Path path = temporary.resolve("xml");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (final var database = Databases.openXmlDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE).versioningApproach(versioning).build());
      try (final var session = database.beginResourceSession(RESOURCE)) {
        final long third;
        try (final var writer = session.beginNodeTrx()) {
          writer.insertElementAsFirstChild(new QNm("r"));
          element(writer, "a");
          writer.commit(); // 1
          element(writer, "b");
          writer.commit(); // 2
          third = element(writer, "c");
          writer.commit(); // 3
        }
        try (final var writer = session.beginNodeTrx()) {
          writer.truncateTo(2);
        }
        try (final var writer = session.beginNodeTrx()) {
          writer.revertTo(1);
          assertEquals(third, element(writer, "d"), "only the removed revision used this key");
          writer.commit(); // 3 again
          writer.revertTo(2);
          assertTrue(element(writer, "e") > third, "a key of the revision before the second revert");
          writer.commit(); // 4
        }
        assertOneElementPerKey(session, 4);
      }
    }
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  @DisplayName("JSON: a revert behind commits that run in the background allocates above their head")
  void jsonRevertBehindBackgroundCommits(final VersioningType versioning) {
    final Path path = temporary.resolve("async");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final var database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE).versioningApproach(versioning).build());
      try (final var session = database.beginResourceSession(RESOURCE)) {
        try (final var writer = session.beginNodeTrx(3, AfterCommitState.KEEP_OPEN_ASYNC_COMMIT)) {
          writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{}"), JsonNodeTrx.Commit.NO);
          for (int round = 0; round < 6; round++) {
            for (int number = 0; number < 5; number++) {
              member(writer, "m" + round + "_" + number);
            }
            writer.revertTo(1);
            member(writer, "r" + round);
          }
          writer.commit();
        }
        assertTrue(session.getMostRecentRevisionNumber() > 6, "commits ran between the reverts");
        assertOneMemberPerKey(session, session.getMostRecentRevisionNumber());
      }
    }
  }

  private static long member(final JsonNodeTrx writer, final String name) {
    assertTrue(writer.moveTo(1));
    writer.insertObjectRecordAsLastChild(name, new StringValue(name));
    return writer.getNodeKey();
  }

  private static long element(final XmlNodeTrx writer, final String name) {
    assertTrue(writer.moveTo(1));
    writer.insertElementAsFirstChild(new QNm(name));
    return writer.getNodeKey();
  }

  private static void assertOneMemberPerKey(final JsonResourceSession session, final int revisions) {
    final Map<Long, String> owners = new HashMap<>();
    for (int revision = 1; revision <= revisions; revision++) {
      try (final JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
        assertTrue(reader.moveTo(1));
        for (boolean more = reader.moveToFirstChild(); more; more = reader.moveToRightSibling()) {
          final String name = reader.getName().getLocalName();
          final String owner = owners.putIfAbsent(reader.getNodeKey(), name);
          assertTrue(owner == null || owner.equals(name),
              "key " + reader.getNodeKey() + " names " + owner + " and " + name + " in revision " + revision);
        }
      }
    }
  }

  private static void assertOneElementPerKey(final XmlResourceSession session, final int revisions) {
    final Map<Long, String> owners = new HashMap<>();
    for (int revision = 1; revision <= revisions; revision++) {
      try (final XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
        assertTrue(reader.moveTo(1));
        for (boolean more = reader.moveToFirstChild(); more; more = reader.moveToRightSibling()) {
          final String name = reader.getName().getLocalName();
          final String owner = owners.putIfAbsent(reader.getNodeKey(), name);
          assertTrue(owner == null || owner.equals(name),
              "key " + reader.getNodeKey() + " names " + owner + " and " + name + " in revision " + revision);
        }
      }
    }
  }
}
