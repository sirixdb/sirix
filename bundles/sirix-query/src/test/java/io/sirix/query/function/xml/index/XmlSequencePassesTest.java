/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.function.xml.index;

import io.brackit.query.Query;
import io.brackit.query.node.parser.DocumentParser;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.node.BasicXmlDBStore;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** A sequence of XML nodes gives its nodes on every pass (QRY-930). */
@Verifies("QRY-930")
final class XmlSequencePassesTest {

  @TempDir
  Path directory;

  @BeforeEach
  void store() {
    try (BasicXmlDBStore store = BasicXmlDBStore.newBuilder().location(directory).build()) {
      store.create("passes", "res", new DocumentParser("<r><t>a</t><t>b</t><u i='1'><t>c</t></u></r>"));
    }
    for (final String index : List.of("xn:create-path-index($d,'/r/t')", "xn:create-name-index($d,())",
        "xn:create-cas-index($d,'xs:string','/r/t')")) {
      run("let $i := " + index + " return sdb:commit($d)");
    }
  }

  @ParameterizedTest
  @CsvSource(delimiter = '|', textBlock = """
      sdb:level-order($d)                                                                         | 9
      xn:scan-path-index($d,xn:find-path-index($d,'/r/t'),'/r/t')                                 | 2
      xn:scan-name-index($d,xn:find-name-index($d,xs:QName('t')),xs:QName('t'))                   | 3
      xn:scan-cas-index($d,xn:find-cas-index($d,'xs:string','/r/t'),'b',true(),'==','/r/t')          | 1
      xn:scan-cas-index-range($d,xn:find-cas-index($d,'xs:string','/r/t'),'a','b',true(),true(),'/r/t') | 2
      """)
  @DisplayName("a sequence gives its nodes on every pass")
  void aSequenceIsNotUsedUp(final String sequence, final String count) {
    assertEquals(count + " " + count, run("let $s := " + sequence + " return (count($s),count($s))"));
  }

  private String run(final String expression) {
    try (BasicXmlDBStore store = BasicXmlDBStore.newBuilder().location(directory).build();
        SirixQueryContext context = SirixQueryContext.createWithNodeStore(store);
        SirixCompileChain chain = SirixCompileChain.createWithNodeStore(store)) {
      final StringWriter output = new StringWriter();
      try (PrintWriter writer = new PrintWriter(output)) {
        new Query(chain, "let $d := xn:doc('passes','res') " + expression).serialize(context, writer);
      }
      return output.toString();
    }
  }
}
