/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.axis.filter;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Axis;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.axis.DescendantAxis;
import io.sirix.axis.IncludeSelf;
import io.sirix.index.path.summary.PathSummaryReader;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** TXN-921 clause 4: a path is found by its name, not by a hash that another name may share. */
@Verifies("TXN-921")
class PathNameFilterTest {

  /** "Aa" and "BB" have one hash value, as a local name and as a prefix. */
  private static final String DOCUMENT = "<r xmlns:Aa='urn:1' xmlns:BB='urn:2'><Aa><BB/></Aa><BB/><Aa:Aa/><BB:Aa/></r>";

  @TempDir
  Path directory;

  private static List<String> found(final PathSummaryReader summary, final PathNameFilter filter) {
    summary.moveToDocumentRoot();
    final List<String> paths = new ArrayList<>();
    final Axis axis = new FilterAxis<>(new DescendantAxis(summary, IncludeSelf.YES), filter);
    while (axis.hasNext()) {
      axis.nextLong();
      paths.add(summary.getPath().toString());
    }
    return paths;
  }

  @Test
  void onlyThePathsOfTheNameAreFound() {
    Databases.createXmlDatabase(new DatabaseConfiguration(directory.resolve("db")));
    try (var database = Databases.openXmlDatabase(directory.resolve("db"))) {
      database.createResource(ResourceConfiguration.newBuilder("r").buildPathSummary(true).build());
      try (var session = database.beginResourceSession("r")) {
        try (XmlNodeTrx writer = session.beginNodeTrx()) {
          writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(DOCUMENT), XmlNodeTrx.Commit.No);
          writer.commit();
        }
        try (PathSummaryReader summary = session.openPathSummary()) {
          assertEquals(List.of("/r/Aa"), found(summary, new PathNameFilter(summary, new QNm("Aa"))));
          assertEquals(List.of("/r/Aa"), found(summary, new PathNameFilter(summary, new QNm("", null, "Aa"))));
          assertEquals(List.of("/r/Aa"), found(summary, new PathNameFilter(summary, "Aa")));
          assertEquals(2, found(summary, new PathNameFilter(summary, "BB")).size());
          assertEquals(List.of("/r/Aa:Aa"), found(summary, new PathNameFilter(summary, "Aa:Aa")));
          assertEquals(List.of("/r/BB:Aa"), found(summary, new PathNameFilter(summary, "BB:Aa")));
          assertEquals(List.of("/r/BB:Aa"), found(summary, new PathNameFilter(summary, new QNm("urn:2", "BB", "Aa"))));
          assertEquals(List.of(), found(summary, new PathNameFilter(summary, "C#")));

          summary.moveToDocumentRoot();
          final var plain = summary.matchDescendants(new QNm("BB"), summary.getNodeKey(), IncludeSelf.YES);
          assertEquals(2, plain.cardinality());
          plain.stream().forEach(key -> {
            summary.moveTo(key);
            assertEquals("BB", summary.getName().getLocalName());
          });
        }
      }
    }
  }
}
