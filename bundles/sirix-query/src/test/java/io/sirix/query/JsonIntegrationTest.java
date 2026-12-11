package io.sirix.query;

import io.sirix.access.trx.node.HashType;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;

public final class JsonIntegrationTest extends AbstractJsonTest {

  private static final Path JSON_RESOURCE_PATH = Path.of("src", "test", "resources", "json");

  @Test
  public void testCreateAndRetrieveValueFromCASIndex() throws IOException {
    final String storeQuery =
        """
              jn:store('json-path1','mydoc.jn','[{"test": "test string"}, "b", {"test": ["a", {"blabla": "test blabla string"}, null, "b", "c"]}]')
            """;
    final String indexQuery = """
        let $doc := jn:doc('json-path1','mydoc.jn')
        let $stats := jn:create-cas-index($doc, 'xs:string', '//[]')
        return {"revision": sdb:commit($doc)}
        """;
    final String openQuery = """
        let $doc := jn:doc('json-path1','mydoc.jn')
        let $casIndexNumber := jn:find-cas-index($doc, 'xs:string', '/[]/test/[]')
        for $node in jn:scan-cas-index($doc, $casIndexNumber, 'b', '==', '/[]/test/[]')
        order by sdb:revision($node), sdb:nodekey($node)
        return {"nodeKey": sdb:nodekey($node), "node": $node, "path": sdb:path(sdb:select-parent($node))}
        """;
    // Output embeds sdb:nodekey(...) — under fusion primitive-valued object fields collapse
    // into a single record, which shifts every subsequent nodeKey lower. The JSON shape,
    // values, path string and record identity are identical in both modes; only the integer
    // surfaces differ. testIgnoreNodeKeys compares after replacing concrete nodeKey numerics.
    testIgnoreNodeKeys(storeQuery, indexQuery, openQuery, """
        {"nodeKey":14,"node":"b","path":"/[2]/test/[]"}
        """.strip());
  }

  @Test
  public void testDerefOverParenthesizedPipeline() throws IOException {
    // Regression for the DerefExpr sequence-dispatch bug: a parenthesized FLWOR evaluates
    // to a FlatteningSequence, which Brackit's DerefExpr silently derefed to the EMPTY
    // sequence without ever evaluating the pipeline — count() returned 0 instead of 3.
    // SirixDerefExpr maps ANY non-item base sequence per item.
    final String query = """
          count((for $i in 1 to 3 return {"a": $i}).a)
        """.strip();
    test(query, "3");
  }

  @Test
  public void testDerefOverParenthesizedPipelineSkipsRecordsWithoutTheField() throws IOException {
    // Same shape, but one record lacks the field: the per-item mapping must skip it (empty
    // deref), not surface a null item — 2, not 3.
    final String query = """
          count((for $i in 1 to 3 return if ($i eq 2) then {"b": $i} else {"a": $i}).a)
        """.strip();
    test(query, "2");
  }

  @Test
  public void testDerefOverParenthesizedPipelineIteratesFreshlyPerPass() throws IOException {
    // The lazy deref sequence must open a FRESH base iterator per iterate() call; the
    // original captured one shared iterator, so a second pass resumed the exhausted one.
    final String query = """
          let $s := (for $i in 1 to 3 return {"a": $i}).a
          return count($s) + count($s)
        """.strip();
    test(query, "6");
  }

  @Test
  public void testDescendantDerefExprWithOnePathMatchAndChildMatch() throws IOException {
    final String storeQuery = """
          jn:store('json-path1','mydoc.jn','[{"test": "test string"},{"test": [{"blabla": "test blabla string"}]}]')
        """;
    final String query = """
          let $array := jn:doc('json-path1','mydoc.jn')
          return $array=>>test
        """.stripIndent();
    final String assertion = "\"test string\" [{\"blabla\":\"test blabla string\"}]";
    test(storeQuery, query, assertion);
  }

  @Test
  public void testDescendantDerefExprWithOnePathMatchAndChildMatch2() throws IOException {
    final String storeQuery = """
          jn:store('json-path1','mydoc.jn','[{"test": "test string"},{"test": [{"blabla": "test blabla string"}]}]')
        """;
    final String query = """
          let $array := jn:doc('json-path1','mydoc.jn')
          return $array[]=>>test
        """.stripIndent();
    final String assertion = "\"test string\" [{\"blabla\":\"test blabla string\"}]";
    test(storeQuery, query, assertion);
  }

  @Test
  public void testDescendantDerefExprWithOnePathMatchAndChildMatch3() throws IOException {
    final String storeQuery = """
          jn:store('json-path1','mydoc.jn','{"test": "test string"}')
        """;
    final String query = """
          let $array := jn:doc('json-path1','mydoc.jn')
          return $array=>>test
        """.stripIndent();
    final String assertion = "\"test string\"";
    test(storeQuery, query, assertion);
  }

  @Test
  public void testDescendantDerefExprWithOnePathMatchAndDescendantMatch() throws IOException {
    final String storeQuery = """
          jn:store('json-path1','mydoc.jn','[{"foo": "test string"},{"foo": [{"test": "test blabla string"}]}]')
        """;
    final String query = """
          let $array := jn:doc('json-path1','mydoc.jn')
          return $array=>>test
        """.stripIndent();
    final String assertion = "\"test blabla string\"";
    test(storeQuery, query, assertion);
  }

  @Test
  public void testDescendantDerefExprWithOnePathMatchAndDescendantMatch2() throws IOException {
    final String storeQuery = """
          jn:store('json-path1','mydoc.jn','[{"foo": "test string"},{"foo": [{"test": "test blabla string"}]}]')
        """;
    final String query = """
          let $array := jn:doc('json-path1','mydoc.jn')
          return $array[]=>>test
        """.stripIndent();
    final String assertion = "\"test blabla string\"";
    test(storeQuery, query, assertion);
  }

  @Test
  public void testDescendantDerefExprWithOnePathMatchAndDescendantMatch3() throws IOException {
    final String storeQuery = """
          jn:store('json-path1','mydoc.jn','{"bla": ["test string",{"test": "test blabla string"}]}')
        """;
    final String query = """
          let $array := jn:doc('json-path1','mydoc.jn')
          return $array=>>test
        """.stripIndent();
    final String assertion = "\"test blabla string\"";
    test(storeQuery, query, assertion);
  }

  @Test
  public void testDescendantDerefExprWithOnePathMatchAndDescendantMatch4() throws IOException {
    final String storeQuery =
        """
              jn:store('json-path1','mydoc.jn','[{"foo": "test string"},{"foo": [{"test": "foo"}, [{"test": "test blabla string"}]]}]')
            """;
    final String query = """
          let $array := jn:doc('json-path1','mydoc.jn')
          return $array[].foo=>>test
        """.stripIndent();
    final String assertion = "\"foo\" \"test blabla string\"";
    test(storeQuery, query, assertion);
  }

  @Test
  public void testDescendantDerefExprWithDifferentPathsOnSameLevel() throws IOException {
    final String storeQuery =
        """
              jn:store('json-path1','mydoc.jn','{"tada": {"baz": [{"test": "test string"}],"foo": [{"test": "test blabla string"}]}}')
            """;
    final String query = """
          let $array := jn:doc('json-path1','mydoc.jn')
          return $array=>>test
        """.stripIndent();
    final String assertion = "\"test string\" \"test blabla string\"";
    test(storeQuery, query, assertion);
  }

  @Test
  public void testDescendantDerefExprWithDifferentPathsOnSameLevel2() throws IOException {
    final String storeQuery =
        """
              jn:store('json-path1','mydoc.jn','[{"baz": [{"test": "test string"}]},{"foo": [{"test": "test blabla string"}]}]')
            """;
    final String query = """
          let $array := jn:doc('json-path1','mydoc.jn')
          return $array=>>test
        """.stripIndent();
    final String assertion = "\"test string\" \"test blabla string\"";
    test(storeQuery, query, assertion);
  }

  @Test
  public void testDescendantDerefExprWithDifferentPathsOnSameLevel3() throws IOException {
    final String storeQuery =
        """
              jn:store('json-path1','mydoc.jn','[{"baz": [{"test": "test string"}]},{"foo": [{"test": "test blabla string"}]}]')
            """;
    final String query = """
          let $array := jn:doc('json-path1','mydoc.jn')
          return $array[]=>>test
        """.stripIndent();
    final String assertion = "\"test string\" \"test blabla string\"";
    test(storeQuery, query, assertion);
  }

  @Test
  public void testDescendantDerefExprWithDifferentPaths() throws IOException {
    final String storeQuery =
        """
              jn:store('json-path1','mydoc.jn','[{"test": "test string"},{"test": [{"test": "test string"},{"test": "test string"}]}]')
            """;
    final String query = """
          let $array := jn:doc('json-path1','mydoc.jn')
          return $array=>>test
        """.stripIndent();
    final String assertion = """
        "test string" [{"test":"test string"},{"test":"test string"}] "test string" "test string"
        """.strip();
    test(storeQuery, query, assertion);
  }

  @Test
  public void testDescendantDerefExprWithDifferentPaths2() throws IOException {
    final String storeQuery =
        """
              jn:store('json-path1','mydoc.jn','[{"test": "test string"},{"test": [{"test": "test string"},{"test": {"test": {"test": "test string"}}}]}]')
            """;
    final String query = """
          let $array := jn:doc('json-path1','mydoc.jn')
          return $array=>>test
        """.stripIndent();
    final String assertion =
        """
            "test string" [{"test":"test string"},{"test":{"test":{"test":"test string"}}}] "test string" {"test":{"test":"test string"}} {"test":"test string"} "test string"
            """.strip();
    test(storeQuery, query, assertion);
  }

  @Test
  public void testDescendantDerefExprWithDifferentPaths3() throws IOException {
    final String storeQuery =
        """
              jn:store('json-path1','mydoc.jn','[{"test": "test string"},{"test": [{"test": "test string"},{"test": "test string"}]}]')
            """;
    final String query = """
          let $array := jn:doc('json-path1','mydoc.jn')
          return $array[]=>>test
        """.stripIndent();
    final String assertion = """
        "test string" [{"test":"test string"},{"test":"test string"}] "test string" "test string"
        """.strip();
    test(storeQuery, query, assertion);
  }

  @Test
  public void testDescendantDerefExprWithDifferentPaths4() throws IOException {
    final String storeQuery =
        """
              jn:store('json-path1','mydoc.jn','[[],[{"test": true}],{"test": "test string"},{"test": [{"test": "test string"},{"test": {"test": {"test": "test string"}}}]},{}]')
            """;
    final String query = """
          let $array := jn:doc('json-path1','mydoc.jn')
          return $array[]=>>test
        """.stripIndent();
    final String assertion =
        """
            true "test string" [{"test":"test string"},{"test":{"test":{"test":"test string"}}}] "test string" {"test":{"test":"test string"}} {"test":"test string"} "test string"
            """.strip();
    test(storeQuery, query, assertion);
  }

  @Test
  public void testDescendantDerefExprWithDifferentPaths5() throws IOException {
    final String storeQuery =
        """
              jn:store('json-path1','mydoc.jn','{"tztz": [[],[{"test": true}],{"test": "test string"},{"test": [{"test": "test string"},{"test": {"test": {"test": "test string"}}}]},{}]}')
            """;
    final String query = """
          let $array := jn:doc('json-path1','mydoc.jn')
          return $array=>>test
        """.stripIndent();
    final String assertion =
        """
            true "test string" [{"test":"test string"},{"test":{"test":{"test":"test string"}}}] "test string" {"test":{"test":"test string"}} {"test":"test string"} "test string"
            """.strip();
    test(storeQuery, query, assertion);
  }

  @Test
  public void testDescendantDerefExprWithDifferentPaths6() throws IOException {
    final String storeQuery =
        """
              jn:store('json-path1','mydoc.jn','[[],[{"test": true}],{"test": "test string"},{"test": [{"test": "test string"},{"test": {"test": {"test": "test string"}}}]},{}]')
            """;
    final String query = """
          let $array := jn:doc('json-path1','mydoc.jn')
          return $array=>>test[].test
        """.stripIndent();
    final String assertion = """
        "test string" {"test":{"test":"test string"}}
        """.strip();
    test(storeQuery, query, assertion);
  }

  @Test
  public void testDescendantDerefExprWithDifferentPaths7() throws IOException {
    final String storeQuery =
        """
              jn:store('json-path1','mydoc.jn','[[],[{"test": true}],{"test": "test string"},{"test": [{"test": "test string"},{"test": {"test": {"test": "test string"}}}]},{}]')
            """;
    final String query = """
          let $array := jn:doc('json-path1','mydoc.jn')
          return $array=>>test=>>test
        """.stripIndent();
    final String assertion =
        """
            "test string" {"test":{"test":"test string"}} {"test":"test string"} "test string" {"test":"test string"} "test string" "test string"
            """.strip();
    test(storeQuery, query, assertion);
  }

  @Test
  public void testDescendantDerefExprWithDifferentPaths8() throws IOException {
    final String storeQuery =
        """
              jn:store('json-path1','mydoc.jn','[{"test": "test string"},{"test": [[[{"blabla": "test blabla string"}]],{"blabla": "test blabla string"},[{"blabla": "test blabla string"}]]}]')
            """;
    final String query = """
          let $array := jn:doc('json-path1','mydoc.jn')
          return $array=>>test=>>blabla
        """.stripIndent();
    final String assertion = "\"test blabla string\" \"test blabla string\" \"test blabla string\"";
    test(storeQuery, query, assertion);
  }

  @Test
  public void testDerefExprWithDescendantDerefExpr() throws IOException {
    final String storeQuery =
        """
              jn:store('json-path1','mydoc.jn','{"tztz": [[],[{"test": true}],{"test": "test string"},{"test": [{"test": "test string"},{"test": {"test": {"test": "test string"}}}]},{}]}')
            """;
    final String query = """
          let $object := jn:doc('json-path1','mydoc.jn')
          return $object.tztz[].test=>>test
        """.stripIndent();
    final String assertion = """
        "test string" {"test":{"test":"test string"}} {"test":"test string"} "test string"
        """.strip();
    test(storeQuery, query, assertion);
  }

  @Test
  public void testRenameFieldValue() throws IOException {
    final String storeQuery = """
          jn:store('json-path1','mydoc.jn','[{"test": "test string"}]')
        """;
    final String query = """
          let $array := jn:doc('json-path1','mydoc.jn')
          return replace json value of $array[0].test with "bar"
        """.stripIndent();
    final String assertion = "";
    test(storeQuery, query, assertion);

    final String openQuery = """
          jn:doc('json-path1','mydoc.jn')
        """;
    test(openQuery, "[{\"test\":\"bar\"}]");
  }

  @Test
  public void testRenameField() throws IOException {
    final String storeQuery = """
          jn:store('json-path1','mydoc.jn','[{"test": "test string"}]')
        """;
    final String query = """
          let $array := jn:doc('json-path1','mydoc.jn')
          return rename json $array[0].test as "bar"
        """.stripIndent();
    final String assertion = "";
    test(storeQuery, query, assertion);

    final String openQuery = """
          jn:doc('json-path1','mydoc.jn')
        """;
    test(openQuery, "[{\"bar\":\"test string\"}]");
  }

  @Test
  public void testSimpleQuery() throws IOException {
    final String storeQuery = """
          jn:store('json-path1','mydoc.jn','[{"test": "test string"}]')
        """;
    final String query = """
         for $i in jn:doc('json-path1','mydoc.jn')
         let $value := xs:string($i.test)
         where contains($value, 'test')
         return $i
        """.stripIndent();
    final String assertion = """
        {"test":"test string"}
         """.strip();
    test(storeQuery, query, assertion);
  }

  @Test
  public void testDeleteOpWithVariable() throws IOException {
    final String storeQuery = """
          jn:store('json-path1','mydoc.jn','[{"generic": 1, "location": {"state": "CA", "city": "Los Angeles"}}]')
        """;
    final String query = """
        let $doc := jn:doc('json-path1','mydoc.jn')
        let $objects := for $i in $doc where deep-equal($i."generic", 1)
                        return $i
        let $fields := ["location"]
        for $i in $fields
        return delete json $objects.$i
        """.stripIndent();
    final String openQuery = "jn:doc('json-path1','mydoc.jn')";
    final String assertion = """
        [{"generic":1}]
         """.strip();
    test(storeQuery, query, openQuery, assertion);
  }

  @Test
  public void testSimpleReplaceOp() throws IOException {
    final String storeQuery = """
          jn:store('json-path1','mydoc.jn','[{"first": 1, "second": 2}]')
        """;
    final String query = """
        let $doc := jn:doc('json-path1','mydoc.jn')
        let $rec := sdb:select-item($doc, 2)
        let $update := jn:parse('{"first": 2, "second": 3}')
        return for $key in bit:fields($update)
               return replace json value of $rec.$key with $update.$key
        """.stripIndent();
    final String openQuery = "jn:doc('json-path1','mydoc.jn')";
    final String assertion = """
        [{"first":2,"second":3}]
        """.strip();
    test(storeQuery, query, openQuery, assertion);
  }

  @Test
  public void testMultipleNestedObjectReplaceOp() throws IOException {
    // This test verifies that multiple nested object replacements in a single query work correctly.
    // Previously, only the last replacement in a sequence would be applied.
    final String storeQuery = """
          jn:store('json-path1','mydoc.jn','[{"a": {"x": 1}, "b": {"y": 2}}]')
        """;
    final String query = """
        let $rec := sdb:select-item(jn:doc('json-path1','mydoc.jn'), 2)
        return (
          replace json value of $rec.a with {"x": 10},
          replace json value of $rec.b with {"y": 20}
        )
        """.stripIndent();
    final String openQuery = "jn:doc('json-path1','mydoc.jn')";
    final String assertion = """
        [{"a":{"x":10},"b":{"y":20}}]
        """.strip();
    test(storeQuery, query, openQuery, assertion);
  }

  @Test
  public void testSimpleDerefWithVariable() throws IOException {
    final String storeQuery = """
          jn:store('json-path1','mydoc.jn','{"first": 1, "second": 2}')
        """;
    final String query = """
        let $doc := jn:doc('json-path1','mydoc.jn')
        let $rec := sdb:select-item($doc, 1)
        for $key in bit:fields($rec)
        return $rec.$key
        """.stripIndent();
    final String assertion = """
          1 2
        """.strip();
    test(storeQuery, query, assertion);
  }

  @Test
  public void testSimpleRemove() throws IOException {
    final String storeQuery = """
          jn:store('json-path1','mydoc.jn','[{"generic": 1}, {"location": {"state": "CA", "city": "Los Angeles"}}]')
        """;
    final String query =
        "let $doc := jn:doc('json-path1','mydoc.jn') for $i at $pos in $doc where deep-equal($i.generic, 1) return delete json $doc[$pos - 1]";
    final String openQuery = "jn:doc('json-path1','mydoc.jn')";
    final String assertion = """
          [{"location":{"state":"CA","city":"Los Angeles"}}]
        """.strip();
    test(storeQuery, query, openQuery, assertion);
  }

  @Test
  public void testRemoveAll() throws IOException {
    final String storeQuery = """
          jn:store('json-path1','mydoc.jn','[{"generic": 1, "location": {"state": "CA", "city": "Los Angeles"}},
                                           {"generic": 2, "location": {"state": "NY", "city": "New York"}},
                                           {"generic": 3, "location": {"state": "AL", "city": "Montgomery"}}]')
        """.strip();
    final String query = """
          let $doc := jn:doc('json-path1','mydoc.jn')
          let $m := for $i at $pos in $doc
                    return $pos - 1
          for $i in $m order by $i descending return delete json $doc[$i]
        """.strip();
    final String openQuery = "jn:doc('json-path1','mydoc.jn')";
    final String assertion = """
          []
        """.strip();
    test(storeQuery, query, openQuery, assertion);
  }

  @Test
  public void testArrayIndexBounds() throws IOException {
    final String storeQuery = """
          jn:store('json-path1','mydoc.jn','[{"generic": 1, "location": {"state": "CA", "city": "Los Angeles"}},
                                           {"generic": 2, "location": {"state": "NY", "city": "New York"}},
                                           {"generic": 3, "location": {"state": "AL", "city": "Montgomery"}}]')
        """.strip();
    final String query = """
          let $doc := jn:doc('json-path1','mydoc.jn')
          return $doc[0:1]
        """.strip();
    final String assertion = """
          [{"generic":1,"location":{"state":"CA","city":"Los Angeles"}}]
        """.strip();
    test(storeQuery, query, assertion);
  }

  @Test
  public void testSimpleDeleteQuery() throws IOException {
    final String storeQuery = """
          jn:store('json-path1','mydoc.jn','[{"generic": 1, "location": {"state": "CA", "city": "Los Angeles"}}]')
        """;
    final String query =
        "for $i in jn:doc('json-path1','mydoc.jn') where deep-equal($i.generic, 1) return delete json $i.location";
    final String openQuery = "jn:doc('json-path1','mydoc.jn')";
    final String assertion = """
          [{"generic":1}]
        """.strip();
    test(storeQuery, query, openQuery, assertion);
  }

  @Test
  public void testSimpleReplaceValueQuery() throws IOException {
    final String storeQuery =
        """
              jn:store('json-path1','mydoc.jn','[{"generic": 1, "location": {"state": "CA", "city": "Los Angeles"}}, {"generic": 2, "location": {"state": "NY", "city": "New York"}}]')
            """;
    final String query =
        """
              for $i in jn:doc('json-path1','mydoc.jn') where deep-equal($i.generic, 2) return replace json value of $i."generic" with 1
            """;
    final String openQuery = "jn:doc('json-path1','mydoc.jn')";
    final String assertion =
        """
              [{"generic":1,"location":{"state":"CA","city":"Los Angeles"}},{"generic":1,"location":{"state":"NY","city":"New York"}}]
            """.strip();
    test(storeQuery, query, openQuery, assertion);
  }

  @Test
  public void testSubtreeReplaceValueQuery() throws IOException {
    final String storeQuery =
        """
              jn:store('json-path1','mydoc.jn','[{"generic": 1, "location": {"state": "CA", "city": "Los Angeles"}}, {"generic": 2, "location": {"state": "NY", "city": "New York"}}]')
            """;
    final String query =
        """
              let $obj := sdb:select-item(jn:doc('json-path1','mydoc.jn'), 2) return replace json value of $obj.location with {"state": "NY", "city": "New York"}
            """;
    final String openQuery = "jn:doc('json-path1','mydoc.jn')";
    final String assertion =
        """
              [{"generic":1,"location":{"state":"NY","city":"New York"}},{"generic":2,"location":{"state":"NY","city":"New York"}}]
            """.strip();
    test(storeQuery, query, openQuery, assertion);
  }

  @Test
  public void testInsertionQuery1() throws IOException {
    final String storeQuery = """
          jn:store('json-path1','mydoc.jn','[]')
        """;
    final String updateQuery1 = """
          append json {"generic": 1, "foo": jn:null()} into jn:doc('json-path1','mydoc.jn')
        """.strip();
    final String query = "jn:doc('json-path1','mydoc.jn')";
    final String assertion = """
          [{"generic":1,"foo":null}]
        """.strip();
    test(storeQuery, updateQuery1, query, assertion);
  }

  @Test
  public void testInsertionQuery2() throws IOException {
    final String storeQuery = """
          jn:store('json-path1','mydoc.jn','[]')
        """;
    final String updateQuery1 =
        """
              append json {"generic": 1, "location": {"state": "NY", "ddd": {"sssss": []}, "city": "New York", "foobar": [[],{"bar": true()},[],{}]},"foo":jn:null()} into jn:doc('json-path1','mydoc.jn')
            """.strip();
    final String query = "jn:doc('json-path1','mydoc.jn')";
    final String assertion =
        """
              [{"generic":1,"location":{"state":"NY","ddd":{"sssss":[]},"city":"New York","foobar":[[],{"bar":true},[],{}]},"foo":null}]
            """.strip();
    test(storeQuery, updateQuery1, query, assertion);
  }

  @Test
  public void testTimeTravelQuery() throws IOException {
    final String storeQuery = """
          jn:store('json-path1','mydoc.jn','[]')
        """;
    final String updateQuery1 =
        """
              append json {"generic": 1, "location": {"state": "NY", "city": "New York"}} into jn:doc('json-path1','mydoc.jn')
            """.strip();
    final String updateQuery2 =
        """
              insert json {'generic': 1, 'location': {'state': 'CA', 'city': 'Los Angeles'}} into jn:doc('json-path1','mydoc.jn') at position 0
            """.strip();
    final String query =
        "let $node := sdb:select-item(jn:doc('json-path1','mydoc.jn'), 1) let $result := for $rev in jn:all-times($node) return if (not(exists(jn:previous($rev)))) then sdb:revision($rev) else if (sdb:hash($rev) ne sdb:hash(jn:previous($rev))) then sdb:revision($rev) else () return for $i in $result order by $i descending return $i";
    final String assertion = """
          3 2 1
        """.strip();
    // Hash-based change detection: this resource must opt in to node hashes, which are off by
    // default since 1.0.
    testWithHashes(storeQuery, updateQuery1, updateQuery2, query, assertion);
  }

  @Test
  public void testArray() throws IOException {
    final String storeQuery =
        """
              jn:store('json-path1','mydoc.jn','[{"generic": 1, "location": {"state": "CA", "city": "Los Angeles"}}, {"generic": 1, "location": {"state": "NY", "city": "New York"}}]')
            """;
    final String query =
        "for $i in jn:doc('json-path1','mydoc.jn') where deep-equal($i.generic, 1) return {$i,'nodeKey': sdb:nodekey($i)}";
    final String assertion =
        """
              {"generic":1,"location":{"state":"CA","city":"Los Angeles"},"nodeKey":2} {"generic":1,"location":{"state":"NY","city":"New York"},"nodeKey":11}
            """.strip();
    testIgnoreNodeKeys(storeQuery, query, assertion);
  }

  @Test
  public void testReplaceInArray() throws IOException {
    final String storeQuery = "jn:store('json-path1','mydoc.jn','[\"foo\",true,false,null]')";
    final String updateQuery = """
          replace json value of jn:doc('json-path1','mydoc.jn')[1] with "yes"
        """;
    final String openQuery = "jn:doc('json-path1','mydoc.jn')";
    test(storeQuery, updateQuery, openQuery, "[\"foo\",\"yes\",false,null]");
  }

  @Test
  public void testRemoveFromArray() throws IOException {
    final String storeQuery = "jn:store('json-path1','mydoc.jn','[\"foo\",true,false,null]')";
    final String updateQuery = """
          delete json jn:doc('json-path1','mydoc.jn')[1]
        """;
    final String openQuery = "jn:doc('json-path1','mydoc.jn')";
    test(storeQuery, updateQuery, openQuery, "[\"foo\",false,null]");
  }

  @Test
  public void testAppendToArray() throws IOException {
    final String storeQuery = "jn:store('json-path1','mydoc.jn','[\"foo\",true,false,null]')";
    final String updateQuery = """
          append json (1, 2, 3) into jn:doc('json-path1','mydoc.jn')
        """;
    final String openQuery = "jn:doc('json-path1','mydoc.jn')";
    test(storeQuery, updateQuery, openQuery, "[\"foo\",true,false,null,[1,2,3]]");
  }

  @Test
  public void testInsertObjectIntoObject() throws IOException {
    final String storeQuery =
        "jn:store('json-path1','mydoc.jn','[{\"bla\":true},{\"bar\":\"foobar\"},{\"bla\":null,\"foo\":false,\"baz\":null}]')";
    final String updateQuery =
        """
              let $array := jn:doc('json-path1','mydoc.jn')
              return (insert json {"tr": true, "baba": [true,false,null,"foo",{"foo":"bar"}]} into $array[2], delete json $array[1])
            """;
    final String openQuery = "jn:doc('json-path1','mydoc.jn')";
    test(storeQuery, updateQuery, openQuery, """
        [{"bla":true},{"bla":null,"foo":false,"baz":null,"tr":true,"baba":[true,false,null,"foo",{"foo":"bar"}]}]
        """.strip());
  }

  @Test
  public void testInsertIntoArray1() throws IOException {
    final String storeQuery = "jn:store('json-path1','mydoc.jn','[\"foo\",true,false,null]')";
    final String updateQuery = """
          insert json (1, 2, 3) into jn:doc('json-path1','mydoc.jn') at position 3
        """;
    final String openQuery = "jn:doc('json-path1','mydoc.jn')";
    test(storeQuery, updateQuery, openQuery, "[\"foo\",true,false,[1,2,3],null]");
  }

  @Test
  public void testInsertIntoArray2() throws IOException {
    final String storeQuery = "jn:store('json-path1','mydoc.jn','[\"foo\",true,false,null]')";
    final String updateQuery = """
          insert json { "name": "keyword" } into jn:doc('json-path1','mydoc.jn') at position 3
        """;
    final String openQuery = "jn:doc('json-path1','mydoc.jn')";
    test(storeQuery, updateQuery, openQuery, "[\"foo\",true,false,{\"name\":\"keyword\"},null]");
  }

  @Test
  public void test() throws IOException {
    // sdb:hash change detection across revisions: this resource opts in to node hashes.
    query("""
        jn:store('json-path1','mydoc.jn','[{"test": "test string"}]')
        """.strip(), HashType.ROLLING);
    query("""
        let $array := jn:doc('json-path1','mydoc.jn')
        return rename json $array[0].test as "bar"
        """.strip(), HashType.ROLLING);
    query("""
        let $array := jn:doc('json-path1','mydoc.jn')
        return replace json value of $array[0].bar with "foobar"
        """.strip(), HashType.ROLLING);
    query("""
        let $array := jn:doc('json-path1','mydoc.jn')
        return insert json {"bla":true} into $array at position 0
        """.strip(), HashType.ROLLING);
    query("""
        let $array := jn:doc('json-path1','mydoc.jn')
        return append json {"bla":null} into $array
        """.strip(), HashType.ROLLING);
    query("""
        let $array := jn:doc('json-path1','mydoc.jn')
        return insert json {"foo": not(true), "baz": null} into $array[2]
        """.strip(), HashType.ROLLING);
    testWithHashes("jn:doc('json-path1','mydoc.jn')", """
        [{"bla":true},{"bar":"foobar"},{"bla":null,"foo":false,"baz":null}]
        """.strip());
    testWithHashes("sdb:revision(jn:doc('json-path1','mydoc.jn'))", "6");
    // test("""
    // let $nodeKey := sdb:nodekey(jn:doc('json-path1','mydoc.jn')[2])
    // return jn:diff('json-path1','mydoc.jn',5,6,$nodeKey,5000)
    // """.strip(), "");
    // A node's hash covers its left sibling key and not its right one (TXN-909). Revision 4 inserts
    // this object's left neighbor, which changes its hash while preserving its JSON value; revision 5
    // appends its right neighbor, which does not.
    testWithHashes(
        """
            let $node := jn:doc('json-path1','mydoc.jn')[1]
            let $result := for $node-in-rev in jn:all-times($node)
                           return
                             if ((not(exists(jn:previous($node-in-rev)))) or (sdb:hash($node-in-rev) ne sdb:hash(jn:previous($node-in-rev)))) then
                               $node-in-rev
                             else
                               ()
            return [
              for $node in $result
              return { "node": $node, "revision": sdb:revision($node) }
            ]
            """.strip(),
        """
            [{"node":{"test":"test string"},"revision":1},{"node":{"bar":"test string"},"revision":2},{"node":{"bar":"foobar"},"revision":3},{"node":{"bar":"foobar"},"revision":4}]
            """.strip());
    query("jn:diff('json-path1','mydoc.jn',1,2)", HashType.ROLLING);
  }

  @Test
  public void testInsertIntoArrayAsFirst() throws IOException {
    final String storeQuery = "jn:store('json-path1','mydoc.jn','[\"foo\",true,false,null]')";
    final String updateQuery = """
          insert json (1, 2, 3) into jn:doc('json-path1','mydoc.jn') at position 0
        """;
    final String openQuery = "jn:doc('json-path1','mydoc.jn')";
    test(storeQuery, updateQuery, openQuery, "[[1,2,3],\"foo\",true,false,null]");
  }

  @Test
  public void testInsertIntoObject() throws IOException {
    final String storeQuery = """
          jn:store('json-path1','mydoc.jn','{"foo": "bar"}')
        """;
    final String updateQuery = """
          insert json {"baz": true()} into jn:doc('json-path1','mydoc.jn')
        """;
    final String openQuery = "jn:doc('json-path1','mydoc.jn')";
    test(storeQuery, updateQuery, openQuery, "{\"foo\":\"bar\",\"baz\":true}");
  }

  @Test
  public void testRemoveFromObject() throws IOException {
    final String storeQuery = """
          jn:store('json-path1','mydoc.jn','{"foo": "bar", "baz": true}')
        """;
    final String updateQuery = """
          delete json jn:doc('json-path1','mydoc.jn').foo
        """;
    final String openQuery = "jn:doc('json-path1','mydoc.jn')";
    test(storeQuery, updateQuery, openQuery, "{\"baz\":true}");
  }

  @Test
  public void testRemoveFromObjectViaSdbSelectItem() throws IOException {
    final String storeQuery = """
          jn:store('json-path1','mydoc.jn','{"foo": "bar", "baz": true}')
        """;
    // Use sdb:select-item to get the 'foo' object-record (nodeKey 2) and delete it directly
    final String updateQuery = """
          delete json sdb:select-item(jn:doc('json-path1','mydoc.jn'), 2)
        """;
    final String openQuery = "jn:doc('json-path1','mydoc.jn')";
    test(storeQuery, updateQuery, openQuery, "{\"baz\":true}");
  }

  @Test
  public void testRenameFieldInObject() throws IOException {
    final String storeQuery = """
          jn:store('json-path1','mydoc.jn','{"foo": "bar", "baz": true}')
        """;
    final String updateQuery = """
          rename json jn:doc('json-path1','mydoc.jn').foo as "buzz"
        """;
    final String openQuery = "jn:doc('json-path1','mydoc.jn')";
    test(storeQuery, updateQuery, openQuery, "{\"buzz\":\"bar\",\"baz\":true}");
  }

  @Test
  public void testReplaceInObject() throws IOException {
    final String storeQuery = "jn:store('json-path1','mydoc.jn','{\"foo\": \"bar\", \"baz\": true}')";
    final String updateQuery = """
          replace json value of jn:doc('json-path1','mydoc.jn').baz with "yes"
        """;
    final String openQuery = "jn:doc('json-path1','mydoc.jn')";
    test(storeQuery, updateQuery, openQuery, "{\"foo\":\"bar\",\"baz\":\"yes\"}");
  }

  @Test
  public void testArrayIteration() throws IOException {
    final String storeQuery =
        "jn:store('json-path1','mydoc.jn','[{\"key\":0,\"value\":true},{\"key\":\"hey\",\"value\":false}]')";
    final String openQuery =
        "for $i in jn:doc('json-path1','mydoc.jn') where deep-equal($i.key, 0) return { $i, \"nodekey\": sdb:nodekey($i) }";
    test(storeQuery, openQuery, "{\"key\":0,\"value\":true,\"nodekey\":2}");
  }

  @Test
  public void testNesting1() throws IOException {
    final String storeQuery =
        "jn:store('json-path1','mydoc.jn','[{\"key\":0},{\"value\":{\"key\":true}},{\"key\":\"hey\",\"value\":false}]')";
    final String openQuery =
        "for $i in jn:doc('json-path1','mydoc.jn')[].value where $i instance of object() and $i.key eq true() return { $i, \"nodekey\": sdb:nodekey($i) }";
    testIgnoreNodeKeys(storeQuery, openQuery, "{\"key\":true,\"nodekey\":7}");
  }

  // Path index.
  @Test
  public void testNesting2() throws IOException {
    final String storeQuery =
        "jn:store('json-path1','mydoc.jn','[{\"key\":0},{\"value\":[{\"key\":{\"boolean\":true}},{\"newkey\":\"yes\"}]},{\"key\":\"hey\",\"value\":false}]')";
    final String indexQuery =
        "let $doc := jn:doc('json-path1','mydoc.jn') let $stats := jn:create-path-index($doc, ('//*', '//[]')) return {\"revision\": sdb:commit($doc)}";
    final String openQuery =
        "for $i in jn:doc('json-path1','mydoc.jn')[].value[].key[?$$.boolean] return { $i, \"nodekey\": sdb:nodekey($i) }";
    testIgnoreNodeKeys(storeQuery, indexQuery, openQuery, "{\"boolean\":true,\"nodekey\":10}");
  }

  // CAS index.
  @Test
  public void testNesting3() throws IOException {
    final String storeQuery =
        "jn:store('json-path1','mydoc.jn','[{\"key\":0},{\"value\":[{\"key\":{\"boolean\":5}},{\"newkey\":\"yes\"}]},{\"key\":\"hey\",\"value\":false}]')";
    final String indexQuery =
        "let $doc := jn:doc('json-path1','mydoc.jn') let $stats := jn:create-cas-index($doc, 'xs:integer', '/[]/value/[]/key/boolean') return {\"revision\": sdb:commit($doc)}";
    final String openQuery =
        "for $i in jn:doc('json-path1','mydoc.jn')[1].value[].key[?$$.boolean gt 3] return { $i, \"nodekey\": sdb:nodekey($i) }";
    testIgnoreNodeKeys(storeQuery, indexQuery, openQuery, "{\"boolean\":5,\"nodekey\":10}");
  }

  @Test
  public void testNesting4() throws IOException {
    final URI docUri = JSON_RESOURCE_PATH.resolve("twitter.json").toUri();
    final String storeQuery = String.format("jn:load('json-path1','mydoc.jn','%s')", docUri);
    final String indexQuery =
        "let $doc := jn:doc('json-path1','mydoc.jn') let $stats := jn:create-cas-index($doc, 'xs:string', '/statuses/[]/user/entities/url/urls/[]/url') return {\"revision\": sdb:commit($doc)}";
    final String openQuery =
        "for $i in jn:doc('json-path1','mydoc.jn').statuses[].user.entities.url[?$$.urls[].url eq 'https://t.co/TcEE6NS8nD'] order by sdb:nodekey($i) return {\"result\": $i, \"nodekey\": sdb:nodekey($i) }";
    testIgnoreNodeKeys(storeQuery, indexQuery, openQuery,
        Files.readString(JSON_RESOURCE_PATH.resolve("testNesting4").resolve("expectedOutput")));
  }

  @Test
  public void testNesting5() throws IOException {
    final URI docUri = JSON_RESOURCE_PATH.resolve("testNesting5").resolve("trade-apis.json").toUri();
    final String storeQuery = String.format("jn:load('json-path1','mydoc.jn','%s')", docUri);
    final String indexQuery =
        "let $doc := jn:doc('json-path1','mydoc.jn') let $stats := jn:create-path-index($doc, ('/paths/\\/consolidated_screening_list\\/search/get/tags/[]', '/paths/\\/consolidated_screening_list\\/search/get/tags')) return {\"revision\": sdb:commit($doc)}";
    final String openQuery =
        "let $result := jn:doc('json-path1','mydoc.jn').paths.\"/consolidated_screening_list/search\".get.parameters return { \"result\": $result, \"nodekey\": sdb:nodekey($result) }";
    testIgnoreNodeKeys(storeQuery, indexQuery, openQuery,
        Files.readString(JSON_RESOURCE_PATH.resolve("testNesting5").resolve("expectedOutput")));
  }

  @Test
  public void testNesting6() throws IOException {
    final URI docUri = JSON_RESOURCE_PATH.resolve("testNesting6").resolve("trade-apis.json").toUri();
    final String storeQuery = String.format("jn:load('json-path1','mydoc.jn','%s')", docUri);
    final String indexQuery =
        "let $doc := jn:doc('json-path1','mydoc.jn') let $stats := jn:create-path-index($doc, ('/paths/\\/consolidated_screening_list\\/search/get','/paths/\\/consolidated_screening_list\\/search/get/parameters/[]/name')) return {\"revision\": sdb:commit($doc)}";
    final String openQuery = """
        for $i in jn:doc('json-path1','mydoc.jn').paths."/consolidated_screening_list/search".get
        let $j := $i.parameters[].name
        return for $k in $j
               where $k eq 'keyword'
               return { "result": $i, "nodekey": sdb:nodekey($i) }
               """.stripIndent();
    testIgnoreNodeKeys(storeQuery, indexQuery, openQuery,
        Files.readString(JSON_RESOURCE_PATH.resolve("testNesting6").resolve("expectedOutput")));
  }

  @Test
  public void testNesting7() throws IOException {
    final URI docUri = JSON_RESOURCE_PATH.resolve("testNesting7").resolve("trade-apis.json").toUri();
    final String storeQuery = String.format("jn:load('json-path1','mydoc.jn','%s')", docUri);
    final String indexQuery =
        "let $doc := jn:doc('json-path1','mydoc.jn') let $stats := jn:create-cas-index($doc, 'xs:string', '/paths/\\/consolidated_screening_list\\/search/get/parameters/[]/name') return {\"revision\": sdb:commit($doc)}";
    final String openQuery =
        "let $result := jn:doc('json-path1','mydoc.jn').paths.\"/consolidated_screening_list/search\".get[?$$.parameters[].name = 'keyword'] return { \"result\": $result, \"nodekey\": sdb:nodekey($result) }";
    testIgnoreNodeKeys(storeQuery, indexQuery, openQuery,
        Files.readString(JSON_RESOURCE_PATH.resolve("testNesting7").resolve("expectedOutput")));
  }

  @Test
  public void testNesting8() throws IOException {
    final URI docUri = JSON_RESOURCE_PATH.resolve("testNesting8").resolve("trade-apis.json").toUri();
    final String storeQuery = String.format("jn:load('json-path1','mydoc.jn','%s')", docUri);
    final String indexQuery =
        "let $doc := jn:doc('json-path1','mydoc.jn') let $stats := jn:create-path-index($doc, '/paths/\\/consolidated_screening_list\\/search/get/parameters/[]/name') return {\"revision\": sdb:commit($doc)}";
    final String openQuery =
        "let $result := jn:doc('json-path1','mydoc.jn').paths.\"/consolidated_screening_list/search\".get.parameters[3].name return { \"result\": $result }";
    test(storeQuery, indexQuery, openQuery,
        Files.readString(JSON_RESOURCE_PATH.resolve("testNesting8").resolve("expectedOutput")));
  }

  @Test
  public void testNesting9() throws IOException {
    final URI docUri = JSON_RESOURCE_PATH.resolve("testNesting9").resolve("multiple-revisions.json").toUri();
    final String storeQuery = String.format("jn:load('json-path1','mydoc.jn','%s')", docUri);
    final String indexQuery =
        "let $doc := jn:doc('json-path1','mydoc.jn') let $stats := jn:create-path-index($doc, '/sirix/[]/revision/tada/[]/foo') return {\"revision\": sdb:commit($doc)}";
    final String openQuery =
        "let $result := jn:doc('json-path1','mydoc.jn').sirix[1].revision.tada[0].foo return { \"result\": $result }";
    test(storeQuery, indexQuery, openQuery,
        Files.readString(JSON_RESOURCE_PATH.resolve("testNesting9").resolve("expectedOutput")));
  }

  @Test
  public void testNesting10() throws IOException {
    final URI docUri = JSON_RESOURCE_PATH.resolve("testNesting10").resolve("multiple-revisions.json").toUri();
    final String storeQuery = String.format("jn:load('json-path1','mydoc.jn','%s')", docUri);
    final String indexQuery =
        "let $doc := jn:doc('json-path1','mydoc.jn') let $stats := jn:create-path-index($doc, '/sirix/[]/revision/tada') return {\"revision\": sdb:commit($doc)}";
    final String openQuery =
        "let $result := jn:doc('json-path1','mydoc.jn').sirix[1].revision.tada[0] return { \"result\": $result }";
    test(storeQuery, indexQuery, openQuery,
        Files.readString(JSON_RESOURCE_PATH.resolve("testNesting10").resolve("expectedOutput")));
  }

  @Test
  public void testNesting11() throws IOException {
    final URI docUri = JSON_RESOURCE_PATH.resolve("testNesting11").resolve("multiple-revisions.json").toUri();
    final String storeQuery = String.format("jn:load('json-path1','mydoc.jn','%s')", docUri);
    final String indexQuery =
        "let $doc := jn:doc('json-path1','mydoc.jn') let $stats := jn:create-path-index($doc, '/sirix/[]/revision/tada/[]') return {\"revision\": sdb:commit($doc)}";
    final String openQuery =
        "let $result := jn:doc('json-path1','mydoc.jn').sirix[2].revision.tada[4] return { \"result\": $result }";
    test(storeQuery, indexQuery, openQuery,
        Files.readString(JSON_RESOURCE_PATH.resolve("testNesting11").resolve("expectedOutput")));
  }

  @Test
  public void testNesting12() throws IOException {
    final URI docUri = JSON_RESOURCE_PATH.resolve("testNesting12").resolve("multiple-revisions.json").toUri();
    final String storeQuery = String.format("jn:load('json-path1','mydoc.jn','%s')", docUri);
    final String indexQuery =
        "let $doc := jn:doc('json-path1','mydoc.jn') let $stats := jn:create-path-index($doc, ('/sirix/[]/revision/tada/[]/foo','/sirix/[]/revision/tada/[]/[]/foo')) return {\"revision\": sdb:commit($doc)}";
    final String openQuery =
        "let $result := jn:doc('json-path1','mydoc.jn').sirix[2].revision.tada[][].foo return $result";
    test(storeQuery, indexQuery, openQuery,
        Files.readString(JSON_RESOURCE_PATH.resolve("testNesting12").resolve("expectedOutput")));
  }

  @Test
  public void testNesting13() throws IOException {
    final URI docUri = JSON_RESOURCE_PATH.resolve("testNesting13").resolve("multiple-revisions.json").toUri();
    final String storeQuery = String.format("jn:load('json-path1','mydoc.jn','%s')", docUri);
    final String indexQuery =
        "let $doc := jn:doc('json-path1','mydoc.jn') let $stats := jn:create-cas-index($doc, 'xs:string', '/sirix/[]/revision/tada//[]/foo/[]/baz') return {\"revision\": sdb:commit($doc)}";
    final String openQuery =
        "let $result := jn:doc('json-path1','mydoc.jn').sirix[2].revision.tada[?$$[][].foo[].baz = 'bar'] return $result";
    test(storeQuery, indexQuery, openQuery,
        Files.readString(JSON_RESOURCE_PATH.resolve("testNesting13").resolve("expectedOutput")));
  }

  @Test
  public void testNesting14() throws IOException {
    final URI docUri = JSON_RESOURCE_PATH.resolve("testNesting14").resolve("multiple-revisions.json").toUri();
    final String storeQuery = String.format("jn:load('json-path1','mydoc.jn','%s')", docUri);
    final String indexQuery =
        "let $doc := jn:doc('json-path1','mydoc.jn') let $stats := jn:create-path-index($doc, '/sirix/[]/revision/tada//[]/foo/[]/baz') return {\"revision\": sdb:commit($doc)}";
    final String openQuery = "jn:doc('json-path1','mydoc.jn').sirix[2].revision.tada[4][].foo[1].baz";
    test(storeQuery, indexQuery, openQuery,
        Files.readString(JSON_RESOURCE_PATH.resolve("testNesting14").resolve("expectedOutput")));
  }

  @Test
  public void testNesting15() throws IOException {
    final URI docUri = JSON_RESOURCE_PATH.resolve("testNesting15").resolve("multiple-revisions.json").toUri();
    final String storeQuery = String.format("jn:load('json-path1','mydoc.jn','%s')", docUri);
    final String indexQuery =
        "let $doc := jn:doc('json-path1','mydoc.jn') let $stats := jn:create-path-index($doc, '/sirix/[]/revision/tada//[]/foo/[]/baz') return {\"revision\": sdb:commit($doc)}";
    final String openQuery = "jn:doc('json-path1','mydoc.jn').sirix[2].revision.tada[4][0].foo[1].baz";
    test(storeQuery, indexQuery, openQuery,
        Files.readString(JSON_RESOURCE_PATH.resolve("testNesting15").resolve("expectedOutput")));
  }

  @Test
  public void testNesting16() throws IOException {
    final URI docUri = JSON_RESOURCE_PATH.resolve("testNesting16").resolve("multiple-revisions.json").toUri();
    final String storeQuery = String.format("jn:load('json-path1','mydoc.jn','%s')", docUri);
    final String indexQuery =
        "let $doc := jn:doc('json-path1','mydoc.jn') let $stats := jn:create-path-index($doc, '/sirix/[]/revision/tada//[]/foo/[]/baz') return {\"revision\": sdb:commit($doc)}";
    final String openQuery =
        "let $baz := jn:doc('json-path1','mydoc.jn') let $return := $baz.sirix[2].revision.tada[4][0].foo[1].baz return $return";
    test(storeQuery, indexQuery, openQuery,
        Files.readString(JSON_RESOURCE_PATH.resolve("testNesting16").resolve("expectedOutput")));
  }

  // Same as 6 with one index access
  @Test
  public void testNesting17() throws IOException {
    final URI docUri = JSON_RESOURCE_PATH.resolve("testNesting17").resolve("trade-apis.json").toUri();
    final String storeQuery = String.format("jn:load('json-path1','mydoc.jn','%s')", docUri);
    final String indexQuery =
        "let $doc := jn:doc('json-path1','mydoc.jn') let $stats := jn:create-path-index($doc, ('/paths/\\/consolidated_screening_list\\/search/get')) return {\"revision\": sdb:commit($doc)}";
    final String openQuery = """
        for $i in jn:doc('json-path1','mydoc.jn').paths."/consolidated_screening_list/search".get
        let $j := $i.parameters[].name
        return for $k in $j
               where $k eq 'keyword'
               return { "result": $i, "nodekey": sdb:nodekey($i) }
               """.stripIndent();
    testIgnoreNodeKeys(storeQuery, indexQuery, openQuery,
        Files.readString(JSON_RESOURCE_PATH.resolve("testNesting17").resolve("expectedOutput")));
  }

  // Same as 6 without index access
  @Test
  public void testNesting18() throws IOException {
    final URI docUri = JSON_RESOURCE_PATH.resolve("testNesting18").resolve("trade-apis.json").toUri();
    final String storeQuery = String.format("jn:load('json-path1','mydoc.jn','%s')", docUri);
    final String indexQuery =
        "let $doc := jn:doc('json-path1','mydoc.jn') let $stats := jn:create-path-index($doc, ('/pathx')) return {\"revision\": sdb:commit($doc)}";
    final String openQuery = """
        for $i in jn:doc('json-path1','mydoc.jn').paths."/consolidated_screening_list/search".get
        let $j := $i.parameters[].name
        return for $k in $j
               where $k eq 'keyword'
               return { "result": $i, "nodekey": sdb:nodekey($i) }
               """.stripIndent();
    testIgnoreNodeKeys(storeQuery, indexQuery, openQuery,
        Files.readString(JSON_RESOURCE_PATH.resolve("testNesting18").resolve("expectedOutput")));
  }

  @Test
  public void testNesting19() throws IOException {
    final URI docUri = JSON_RESOURCE_PATH.resolve("testNesting19").resolve("trade-apis.json").toUri();
    final String storeQuery = String.format("jn:load('json-path1','mydoc.jn','%s')", docUri);
    final String indexQuery =
        "let $doc := jn:doc('json-path1','mydoc.jn') let $stats := jn:create-path-index($doc, ('foo')) return {\"revision\": sdb:commit($doc)}";
    final String openQuery = """
        for $i in jn:doc('json-path1','mydoc.jn').paths."/consolidated_screening_list/search"
        let $j := $i.get
        let $l := $j.parameters[].name
        return for $k in $l
               where $k eq 'keyword'
               return { "result": $i, "nodekey": sdb:nodekey($i) }
               """.stripIndent();
    testIgnoreNodeKeys(storeQuery, indexQuery, openQuery,
        Files.readString(JSON_RESOURCE_PATH.resolve("testNesting19").resolve("expectedOutput")));
  }

  @Test
  public void testNesting20() throws IOException {
    final URI docUri = JSON_RESOURCE_PATH.resolve("testNesting20").resolve("trade-apis.json").toUri();
    final String storeQuery = String.format("jn:load('json-path1','mydoc.jn','%s')", docUri);
    final String indexQuery =
        "let $doc := jn:doc('json-path1','mydoc.jn') let $stats := jn:create-path-index($doc, ('/paths/\\/consolidated_screening_list\\/search','/paths/\\/consolidated_screening_list\\/search/get/parameters/[]/name')) return {\"revision\": sdb:commit($doc)}";
    final String openQuery = """
        for $i in jn:doc('json-path1','mydoc.jn').paths."/consolidated_screening_list/search"
        let $j := $i.get
        let $l := $j.parameters[].name
        return for $k in $l
               where $k eq 'keyword'
               return { "result": $i, "nodekey": sdb:nodekey($i) }
               """.stripIndent();
    testIgnoreNodeKeys(storeQuery, indexQuery, openQuery,
        Files.readString(JSON_RESOURCE_PATH.resolve("testNesting20").resolve("expectedOutput")));
  }

  @Test
  public void testNesting21() throws IOException {
    final URI docUri = JSON_RESOURCE_PATH.resolve("testNesting21").resolve("multiple-revisions.json").toUri();
    final String storeQuery = String.format("jn:load('json-path1','mydoc.jn','%s')", docUri);
    final String indexQuery =
        "let $doc := jn:doc('json-path1','mydoc.jn') let $stats := jn:create-cas-index($doc, 'xs:string', '/sirix/[]/revision/tada//[]/foo/[]/baz') return {\"revision\": sdb:commit($doc)}";
    final String openQuery =
        "let $result := jn:doc('json-path1','mydoc.jn').sirix[2].revision.tada[?$$[][].foo[].baz >= 'baa' and $$[][].foo[].baz <= 'brr'] return $result";
    test(storeQuery, indexQuery, openQuery,
        Files.readString(JSON_RESOURCE_PATH.resolve("testNesting21").resolve("expectedOutput")));
  }

  @Test
  public void testNesting22() throws IOException {
    final URI docUri = JSON_RESOURCE_PATH.resolve("testNesting22").resolve("multiple-revisions.json").toUri();
    final String storeQuery = String.format("jn:load('json-path1','mydoc.jn','%s')", docUri);
    final String indexQuery =
        "let $doc := jn:doc('json-path1','mydoc.jn') let $stats := jn:create-name-index($doc, 'foo') return {\"revision\": sdb:commit($doc)}";
    final String openQuery = "let $result := jn:doc('json-path1','mydoc.jn').sirix[].revision.foo return $result";
    test(storeQuery, indexQuery, openQuery,
        Files.readString(JSON_RESOURCE_PATH.resolve("testNesting22").resolve("expectedOutput")));
  }

  @Test
  public void testNesting23() throws IOException {
    final URI docUri = JSON_RESOURCE_PATH.resolve("testNesting23").resolve("multiple-revisions.json").toUri();
    final String storeQuery = String.format("jn:load('json-path1','mydoc.jn','%s')", docUri);
    final String indexQuery =
        "let $doc := jn:doc('json-path1','mydoc.jn') let $stats := jn:create-name-index($doc, 'revision') return {\"revision\": sdb:commit($doc)}";
    final String openQuery = "let $result := jn:doc('json-path1','mydoc.jn').sirix[].revision.foo return $result";
    test(storeQuery, indexQuery, openQuery,
        Files.readString(JSON_RESOURCE_PATH.resolve("testNesting22").resolve("expectedOutput")));
  }

  @Test
  public void testNesting24() throws IOException {
    final URI docUri = JSON_RESOURCE_PATH.resolve("testNesting24").resolve("multiple-revisions.json").toUri();
    final String storeQuery = String.format("jn:load('json-path1','mydoc.jn','%s')", docUri);
    final String indexQuery =
        "let $doc := jn:doc('json-path1','mydoc.jn') let $stats := jn:create-cas-index($doc, 'xs:string', '/sirix/[]/revision/tada//[]/foo/[]/baz') return {\"revision\": sdb:commit($doc)}";
    final String openQuery =
        "let $result := jn:doc('json-path1','mydoc.jn').sirix[2].revision.tada[][].foo[].baz[?starts-with($$, 'ba')] return $result";
    test(storeQuery, indexQuery, openQuery,
        Files.readString(JSON_RESOURCE_PATH.resolve("testNesting24").resolve("expectedOutput")));
  }

  @Test
  public void testNesting25() throws IOException {
    final URI docUri = JSON_RESOURCE_PATH.resolve("testNesting25").resolve("multiple-revisions.json").toUri();
    final String storeQuery = String.format("jn:load('json-path1','mydoc.jn','%s')", docUri);
    final String indexQuery =
        "let $doc := jn:doc('json-path1','mydoc.jn') let $stats := jn:create-path-index($doc, '/sirix/[]/revision/tada//[]/foo/[]') return {\"revision\": sdb:commit($doc)}";
    final String openQuery =
        "let $result := jn:doc('json-path1','mydoc.jn').sirix[2].revision.tada[][].foo[] return $result";
    test(storeQuery, indexQuery, openQuery,
        Files.readString(JSON_RESOURCE_PATH.resolve("testNesting25").resolve("expectedOutput")));
  }

  @Test
  public void testNesting26() throws IOException {
    final URI docUri = JSON_RESOURCE_PATH.resolve("testNesting26").resolve("multiple-revisions.json").toUri();
    final String storeQuery = String.format("jn:load('json-path1','mydoc.jn','%s')", docUri);
    final String openQuery =
        "let $result := jn:doc('json-path1','mydoc.jn').sirix[2].revision.tada[][].foo[] return $result";
    test(storeQuery, openQuery,
        Files.readString(JSON_RESOURCE_PATH.resolve("testNesting26").resolve("expectedOutput")));
  }

  @Test
  public void testNesting27() throws IOException {
    final URI docUri = JSON_RESOURCE_PATH.resolve("testNesting27").resolve("multiple-revisions.json").toUri();
    final String storeQuery = String.format("jn:load('json-path1','mydoc.jn','%s')", docUri);
    final String openQuery =
        "let $result := jn:doc('json-path1','mydoc.jn').sirix[2].revision.tada[][].foo[][] return $result";
    test(storeQuery, openQuery,
        Files.readString(JSON_RESOURCE_PATH.resolve("testNesting27").resolve("expectedOutput")));
  }

  @Test
  public void testNesting28() throws IOException {
    final URI docUri = JSON_RESOURCE_PATH.resolve("testNesting28").resolve("multiple-revisions.json").toUri();
    final String storeQuery = String.format("jn:load('json-path1','mydoc.jn','%s')", docUri);
    final String indexQuery =
        "let $doc := jn:doc('json-path1','mydoc.jn') let $stats := jn:create-cas-index($doc, 'xs:string', '/sirix/[]/revision/tada//[]/foo/[]/baz') return {\"revision\": sdb:commit($doc)}";
    final String openQuery =
        "let $result := jn:doc('json-path1','mydoc.jn').sirix[2].revision.tada[][].foo[].baz[] return $result";
    test(storeQuery, indexQuery, openQuery,
        Files.readString(JSON_RESOURCE_PATH.resolve("testNesting28").resolve("expectedOutput")));
  }

  @Test
  public void testNesting29() throws IOException {
    final URI docUri = JSON_RESOURCE_PATH.resolve("testNesting29").resolve("multiple-revisions.json").toUri();
    final String storeQuery = String.format("jn:load('json-path1','mydoc.jn','%s')", docUri);
    final String indexQuery =
        "let $doc := jn:doc('json-path1','mydoc.jn') let $stats := jn:create-cas-index($doc, 'xs:string', '/sirix/[]/revision/tada//[]/foo/[]/baz') return {\"revision\": sdb:commit($doc)}";
    final String openQuery =
        "let $result := jn:doc('json-path1','mydoc.jn').sirix[2].revision[?$$.tada[][].foo[1].baz = 'bar'] return $result";
    test(storeQuery, indexQuery, openQuery,
        Files.readString(JSON_RESOURCE_PATH.resolve("testNesting29").resolve("expectedOutput")));
  }

  @Test
  public void testNesting30() throws IOException {
    final URI docUri = JSON_RESOURCE_PATH.resolve("testNesting30").resolve("multiple-revisions.json").toUri();
    final String storeQuery = String.format("jn:load('json-path1','mydoc.jn','%s')", docUri);
    final String indexQuery =
        "let $doc := jn:doc('json-path1','mydoc.jn') let $stats := jn:create-path-index($doc, '/sirix/[]/revision/tada/[]') return {\"revision\": sdb:commit($doc)}";
    final String openQuery =
        "let $result := jn:doc('json-path1','mydoc.jn').sirix[2].revision.tada[-1] return { \"result\": $result }";
    test(storeQuery, indexQuery, openQuery,
        Files.readString(JSON_RESOURCE_PATH.resolve("testNesting30").resolve("expectedOutput")));
  }

  @Test
  public void testNesting31() throws IOException {
    final URI docUri = JSON_RESOURCE_PATH.resolve("testNesting31").resolve("multiple-revisions.json").toUri();
    final String storeQuery = String.format("jn:load('json-path1','mydoc.jn','%s')", docUri);
    final String indexQuery =
        "let $doc := jn:doc('json-path1','mydoc.jn') let $stats := jn:create-path-index($doc, '/sirix/[]/revision/tada/[]') return {\"revision\": sdb:commit($doc)}";
    final String findAndScanPathIndexQuery = """
        let $doc := jn:doc('json-path1','mydoc.jn')
        let $pathIndexNumber := jn:find-path-index($doc, '/sirix/[]/revision/tada/[]')
        return jn:scan-path-index($doc, $pathIndexNumber, '/sirix/[]/revision/tada/[]')
        """.strip();
    test(storeQuery, indexQuery, findAndScanPathIndexQuery,
        Files.readString(JSON_RESOURCE_PATH.resolve("testNesting31").resolve("expectedOutput")));
  }

  // Doesn't use the index yet, but it should be possible to use it.
  @Test
  public void testNesting32() throws IOException {
    final URI docUri = JSON_RESOURCE_PATH.resolve("testNesting32").resolve("multiple-revisions.json").toUri();
    final String storeQuery = String.format("jn:load('json-path1','mydoc.jn','%s')", docUri);
    final String indexQuery =
        "let $doc := jn:doc('json-path1','mydoc.jn') let $stats := jn:create-cas-index($doc, 'xs:string', '/sirix/[]/revision/tada//[]/foo/[]/baz') return {\"revision\": sdb:commit($doc)}";
    final String openQuery =
        "let $result := jn:doc('json-path1','mydoc.jn').sirix[2].revision.tada[4][?$$[].foo[1].baz = 'bar'] return $result";
    test(storeQuery, indexQuery, openQuery,
        Files.readString(JSON_RESOURCE_PATH.resolve("testNesting32").resolve("expectedOutput")));
  }

  @Test
  public void testNonExistentPath1() throws IOException {
    final String storeQuery =
        "jn:store('json-path1','mydoc.jn','[{\"key\":0},{\"value\":[{\"key\":{\"boolean\":true}},{\"newkey\":\"yes\"}]},{\"key\":\"hey\",\"value\":false}]')";
    final String indexQuery =
        "let $doc := jn:doc('json-path1','mydoc.jn') let $stats := jn:create-path-index($doc, ('//*', '//[]')) return {\"revision\": sdb:commit($doc)}";
    final String openQuery = "jn:doc('json-path1','mydoc.jn')[].value[].key[?$$.boolean].nonExistent";
    test(storeQuery, indexQuery, openQuery, "");
  }

  @Test
  public void testNonExistentPath2() throws IOException {
    final String storeQuery =
        "jn:store('json-path1','mydoc.jn','[{\"key\":0},{\"value\":[{\"key\":{\"boolean\":true}},{\"newkey\":\"yes\"}]},{\"key\":\"hey\",\"value\":false}]')";
    final String indexQuery =
        "let $doc := jn:doc('json-path1','mydoc.jn') let $stats := jn:create-path-index($doc, ('//*', '//[]')) return {\"revision\": sdb:commit($doc)}";
    final String openQuery = "jn:doc('json-path1','mydoc.jn')[].value[].key.nonExistent";
    test(storeQuery, indexQuery, openQuery, "");
  }

  @Test
  public void testCreateAndScanNameIndex() throws IOException {
    final URI docUri =
        JSON_RESOURCE_PATH.resolve("testCreateAndScanNameIndex").resolve("multiple-revisions.json").toUri();
    final String storeQuery = String.format("jn:load('json-path1','mydoc.jn','%s')", docUri);
    final String indexQuery =
        "let $doc := jn:doc('json-path1','mydoc.jn') let $stats := jn:create-name-index($doc, ('foo','bar')) return {\"revision\": sdb:commit($doc)}";
    final String findAndScanNameIndexQuery = """
        let $doc := jn:doc('json-path1','mydoc.jn')
        let $nameIndexNumber := jn:find-name-index($doc, 'foo')
        for $node in jn:scan-name-index($doc, $nameIndexNumber, 'foo')
        order by sdb:revision($node), sdb:nodekey($node)
        return {"nodeKey": sdb:nodekey($node), "path": sdb:path($node), "revision": sdb:revision($node)}
        """.strip();
    // Output embeds sdb:nodekey(...) — fused primitives shift nodeKey integers but the path,
    // revision and identity are identical in both modes.
    testIgnoreNodeKeys(storeQuery, indexQuery, findAndScanNameIndexQuery,
        Files.readString(JSON_RESOURCE_PATH.resolve("testCreateAndScanNameIndex").resolve("expectedOutput")));
  }

  @Test
  public void testCreateAndScanPathIndex() throws IOException {
    final URI docUri =
        JSON_RESOURCE_PATH.resolve("testCreateAndScanPathIndex").resolve("multiple-revisions.json").toUri();
    final String storeQuery = String.format("jn:load('json-path1','mydoc.jn','%s')", docUri);
    final String indexQuery = """
        let $doc := jn:doc('json-path1','mydoc.jn')
        let $stats := jn:create-path-index($doc, '/sirix/[]/revision/tada//[]/foo')
        return {"revision": sdb:commit($doc)}
        """.strip();
    final String findAndScanPathIndexQuery = """
        let $doc := jn:doc('json-path1','mydoc.jn')
        let $pathIndexNumber := jn:find-path-index($doc, '/sirix/[]/revision/tada//[]/foo')
        for $node in jn:scan-path-index($doc, $pathIndexNumber, '/sirix/[]/revision/tada//[]/foo')
        order by sdb:revision($node), sdb:nodekey($node)
        return {"nodeKey": sdb:nodekey($node), "path": sdb:path($node)}
        """.strip();
    testIgnoreNodeKeys(storeQuery, indexQuery, findAndScanPathIndexQuery,
        Files.readString(JSON_RESOURCE_PATH.resolve("testCreateAndScanPathIndex").resolve("expectedOutput")));
  }

  @Test
  public void testCreateAndScanCASIndex() throws IOException {
    final URI docUri =
        JSON_RESOURCE_PATH.resolve("testCreateAndScanCASIndex").resolve("multiple-revisions.json").toUri();
    final String storeQuery = String.format("jn:load('json-path1','mydoc.jn','%s')", docUri);
    final String indexQuery = """
        let $doc := jn:doc('json-path1','mydoc.jn')
        let $stats := jn:create-cas-index($doc,'xs:decimal','/sirix/[]/revision/foo/[]')
        return {"revision": sdb:commit($doc)}
        """.strip();
    final String findAndScanPathIndexQuery = """
        let $doc := jn:doc('json-path1','mydoc.jn')
        let $casIndexNumber := jn:find-cas-index($doc, 'xs:decimal', '/sirix/[]/revision/foo/[]')
        for $node in jn:scan-cas-index-range($doc, $casIndexNumber, 2.33, 100, false(), true(), ())
        order by sdb:revision($node), sdb:nodekey($node)
        return {"nodeKey": sdb:nodekey($node), "node": $node}
        """.strip();
    testIgnoreNodeKeys(storeQuery, indexQuery, findAndScanPathIndexQuery,
        Files.readString(JSON_RESOURCE_PATH.resolve("testCreateAndScanCASIndex").resolve("expectedOutput")));
  }

  @Test
  public void testCreateAndScanCASIndex2() throws IOException {
    final URI docUri =
        JSON_RESOURCE_PATH.resolve("testCreateAndScanCASIndex2").resolve("multiple-revisions.json").toUri();
    final String storeQuery = String.format("jn:load('json-path1','mydoc.jn','%s')", docUri);
    final String indexQuery = """
        let $doc := jn:doc('json-path1','mydoc.jn')
        let $stats := jn:create-cas-index($doc,'xs:string',('//*','//[]'))
        return {"revision": sdb:commit($doc)}
        """.strip();
    // Under legacy the CAS hits on object-fields are primitive OBJECT_STRING_VALUE records whose
    // parent OBJECT_KEY carries the path, so {@code select-parent} is required. Under fusion
    // object-field hits are the fused OBJECT_NAMED_STRING itself, which IS the path-carrier —
    // {@code select-parent} would walk too far up to the OBJECT (no pathNodeKey) and return a
    // null path. Array-item hits (STRING_VALUE under an ARRAY) still require {@code
    // select-parent} in both modes because array values never fuse. The conditional lookup
    // below tries the node's own path first (works for fused records) and falls back to the
    // parent's path (works for both STRING_VALUE array items and legacy OBJECT_STRING_VALUE).
    final String findAndScanPathIndexQuery = """
        let $doc := jn:doc('json-path1','mydoc.jn')
        let $casIndexNumber := jn:find-cas-index($doc, 'xs:string', '//*')
        for $node in jn:scan-cas-index($doc, $casIndexNumber, 'bar', '==', ())
        order by sdb:revision($node), sdb:nodekey($node)
        let $self := sdb:path($node)
        let $path := if (exists($self)) then $self else sdb:path(sdb:select-parent($node))
        return {"nodeKey": sdb:nodekey($node), "node": $node, "path": $path}
        """.strip();
    testIgnoreNodeKeys(storeQuery, indexQuery, findAndScanPathIndexQuery,
        Files.readString(JSON_RESOURCE_PATH.resolve("testCreateAndScanCASIndex2").resolve("expectedOutput")));
  }

  @Test
  public void testCreateAndScanCASIndex3() throws IOException {
    final URI docUri =
        JSON_RESOURCE_PATH.resolve("testCreateAndScanCASIndex3").resolve("copperfield-book.json").toUri();
    final String storeQuery = String.format("jn:load('json-path1','mydoc.jn','%s')", docUri);
    final String indexQuery = """
        let $doc := jn:doc('json-path1','mydoc.jn')
        let $stats := jn:create-cas-index($doc,'xs:string',('//*','//[]'))
        return {"revision": sdb:commit($doc)}
        """.strip();
    // Conditional path: fused records are themselves the path-carrier; legacy primitives need
    // a {@code select-parent} hop to reach their OBJECT_KEY. Array items always require the
    // hop. Prefer the self path and fall back to the parent — works in both modes.
    final String findAndScanPathIndexQuery = """
        let $doc := jn:doc('json-path1','mydoc.jn')
        let $casIndexNumber := jn:find-cas-index($doc, 'xs:string', '//@context')
        for $node in jn:scan-cas-index($doc, $casIndexNumber, 'http://iiif.io/api/search/0/context.json', '==', ())
        order by sdb:revision($node), sdb:nodekey($node)
        let $self := sdb:path($node)
        let $path := if (exists($self)) then $self else sdb:path(sdb:select-parent($node))
        return {"nodeKey": sdb:nodekey($node), "node": $node, "path": $path}
        """.strip();
    testIgnoreNodeKeys(storeQuery, indexQuery, findAndScanPathIndexQuery,
        Files.readString(JSON_RESOURCE_PATH.resolve("testCreateAndScanCASIndex3").resolve("expectedOutput")));
  }
}
