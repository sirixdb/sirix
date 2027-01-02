package io.sirix.query;

import io.brackit.query.Query;
import io.brackit.query.QueryException;
import io.brackit.query.node.parser.DocumentParser;
import io.sirix.index.projection.ProjectionIndexBuilder;
import io.sirix.index.projection.ProjectionIndexCatalog;
import io.sirix.query.node.BasicXmlDBStore;
import io.sirix.query.scan.XmlProjectionReader;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.TestInstance.Lifecycle;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * QRY-912: a query over XML records gives the same answer, or the same error, with a projection
 * index as without one. Each query runs on a resource with an index and on a copy without; the
 * counter of answers from an index says which of the two ways was taken.
 */
@Verifies("QRY-912")
@TestInstance(Lifecycle.PER_CLASS)
final class XmlProjectionQueryTest {

  /** Every cell has one value of its type, or none. */
  private static final String CLEAN = """
      <rs xmlns:o="urn:o"><r id="1" k="x"><n>a</n><s>10</s><d>1.5</d><b>true</b><o:q>p</o:q><in><z>1</z></in></r>\
      <r id="2" k="y"><n>b</n><s>2</s><d>0.1</d><b>false</b><o:q>q</o:q><q>none</q></r>\
      <r id="3"><n>a</n><s>-4</s><d>0.2</d></r>\
      <r id="10" k="x"><n></n><s>0</s><d>-7</d><b>true</b><in><z>5</z></in></r>\
      <r id="11" k="it's"><n>B</n><d>1000000</d></r>\
      <r id="12"/><r id="20" k="y"><n>a b</n><s>9007199254740992</s><d>0.3</d><in><z>12</z></in></r></rs>""";

  /** Texts that are no number, that are written in another way, or that come more than once. */
  private static final String ODD = """
      <rs xmlns:o="urn:o"><r id="1" k="x"><n>a</n><s>10</s><d>1.50</d><b>1</b></r>\
      <r id="02" k=""><n>b<i>c</i></n><s> 7 </s><d>1e2</d><b>false</b></r>\
      <r id="3" k="z"><n>a</n><n>c</n><s>x</s><d>-0</d></r>\
      <r id="4"><n> a </n><s>3</s><s>4</s><d>INF</d><in><z>1</z><z>2</z></in></r>\
      <r id="5"><n>b</n><s>5</s><d>2</d></r></rs>""";

  /** Written in other ways, but each a number. */
  private static final String PADDED = """
      <rs><r id="01"><n>a</n><s>010</s><d>1.50</d></r><r id=" 2"><n>b</n><s>+2</s><d>2.0</d></r>\
      <r id="3"><n>a</n><s>3</s><d>1e1</d></r></rs>""";

  /** A record in a record. */
  private static final String NESTED = """
      <rs><r id="1"><n>a</n><s>1</s><d>1</d><r id="2"><n>b</n><s>2</s><d>2</d></r></r><r id="3"><s>3</s></r></rs>""";

  /** Records inside records whose numbers add up to another sum in the order of the records. */
  private static final String ORDERED = """
      <rs><r id="1"><r id="2"><r id="4"><d>1</d></r><d>-10000000000000000</d></r><d>10000000000000000</d></r></rs>""";

  /** Numbers that come in several records, and instants. */
  private static final String INSTANTS = """
      <rs><r id="1"><s>2</s><d>0.5</d><t>2027-01-02T00:00:00Z</t></r>\
      <r id="2"><s>2</s><d>0.25</d><t>2027-01-01T00:00:00Z</t></r><r id="3"><s>3</s></r></rs>""";

  /** The only name below the first record belongs to the record inside it. */
  private static final String INNER_ONLY = """
      <rs><r id="1"><r id="2"><n>b</n><s>2</s></r></r><r id="3"><n>c</n><s>3</s></r></rs>""";

  private static final String FIELDS = "'/rs/r/@id','/rs/r/@k','/rs/r/n','/rs/r/s','/rs/r/d','/rs/r/b','/rs/r/in/z'";
  private static final String TYPED = "xn:create-projection-index($doc,'/rs/r',(" + FIELDS
      + "),('long','string','string','long','double','boolean','long'))";
  private static final String TEXT = "xn:create-projection-index($doc,'/rs/r',(" + FIELDS + "))";
  private static final String BELOW = "xn:create-projection-index($doc,'//r',('//r/@id','//r//n','//r/s','//r/d'),"
      + "('long','string','long','double'))";
  private static final String INSTANT =
      "xn:create-projection-index($doc,'/rs/r',('/rs/r/@id','/rs/r/s','/rs/r/d','/rs/r/t'),"
          + "('long','long','double','dateTime'))";
  private static final String NAMESPACE =
      "xn:create-projection-index($doc,'/rs/r',('/rs/r/@id','/rs/r/o:q')," + "('long','string'))";

  /**
   * The queries over {@code $d}: {@code +} marks those that the index with types answers on
   * {@link #CLEAN}.
   */
  private static final String QUERIES =
      """
          + count(DOC/rs/r[?@id = 2])
          + count(DOC/rs/r[?@k = "x"])
          + count(DOC/rs/r[?s > 1])
          + count(DOC/rs/r[?s > 1.5])
          + count(DOC/rs/r[?s >= 9007199254740993])
          + count(DOC/rs/r[?s = -4])
          + count(DOC/rs/r[?2 < s])
          + count(DOC/rs/r[?d = 0.1])
          + count(DOC/rs/r[?d < 0.3 and s != 10])
          ? count(DOC/rs/r[?d < 0.3 or n = "B"])
          + count(DOC/rs/r[?s < 3 or @id > 11])
          ? count(DOC/rs/r[?s < 3 or n = "B"])
          + count(DOC/rs/r[?not(s = 10)])
          ? sum(for $r in DOC/rs/r where $r/s < 3 or $r/@id > 11 return $r/s)
          ? max(for $r in DOC/rs/r where not($r/n = "a") return $r/s)
          ? for $r in DOC/rs/r where $r/s < 3 or $r/@id > 11 return string($r/n)
          ? DOC/rs/r[?s < 3 or @id > 11]/n
          ? DOC/rs/r[?not(s = 10)]/@id/string()
          ? for $r in DOC/rs/r where not($r/n = "a") and $r/@id > 1 order by $r/n return string($r/@id)
          ? for $r in DOC/rs/r where $r/s < 3 or $r/@id > 11 let $k := $r/n group by $k return <g>{count($r)}</g>
          + count(DOC/rs/r[?n = ""])
          + count(DOC/rs/r[?n != "a"])
          + count(DOC/rs/r[?n < "b"])
          + count(DOC/rs/r[?n eq "a"])
          + count(DOC/rs/r[?@k = "it's"])
          + count(DOC/rs/r[?contains(n, "a")])
          + count(DOC/rs/r[?xs:double(s) gt 1])
          + count(DOC/rs/r[?in/z > 4])
          + count(DOC/rs/r[?@id > 2][?s < 5])
          ? count(DOC/rs/r[?s eq 2])
          ? count(DOC/rs/r[?s = "2"])
          ? count(DOC/rs/r[?s = "02"])
          ? count(DOC/rs/r[?n = 2])
          ? count(DOC/rs/r[?b = true()])
          ? count(DOC/rs/r[?s])
          ? count(DOC/rs/r[?n])
          ? count(DOC/rs/r[?s and n])
          ? count(DOC/rs/r[?s = s])
          ? count(DOC/rs/r[?q = "none"])
          ? count(DOC/rs/r[?s = (2, 10)])
          ? count(DOC/rs/r[?string-length(n) = 1])
          ? count(DOC/rs/r[?exists(s)])
          ? count(DOC/rs/r)
          ? count(DOC//r)
          ? count(DOC//s)
          + count(DOC/rs/r/s)
          + sum(DOC/rs/r/s)
          + sum(DOC/rs/r/d)
          + avg(DOC/rs/r/d)
          + min(DOC/rs/r/s)
          + max(DOC/rs/r/s)
          + min(DOC/rs/r/d)
          + max(DOC/rs/r/d)
          + sum(DOC/rs/r[?@id < 11]/s)
          + avg(DOC/rs/r[?@id < 11]/s)
          + sum(DOC/rs/r[?@id > 100]/s)
          + avg(DOC/rs/r[?@id > 100]/s)
          + min(DOC/rs/r[?@id > 100]/s)
          + count(DOC/rs/r[?@id > 100]/s)
          + sum(DOC/rs/r[?@id > 100]/d)
          + min(DOC/rs/r[?@id > 100]/d)
          + sum(DOC/rs/r[?@id > 100]/s) instance of xs:integer
          + sum(DOC/rs/r[?@id < 11]/s) instance of xs:double
          + min(DOC/rs/r/s) instance of xs:double
          + sum(DOC/rs/r/in/z)
          ? sum(DOC/rs/r/n)
          ? sum(DOC/rs/r/b)
          ? min(DOC/rs/r/n)
          ? max(DOC/rs/r/@k)
          ? sum(DOC//r/s)
          ? sum(DOC//s)
          ? count(DOC//r/n)
          ? count(DOC//r[?s > 1]/n)
          ? sum(DOC//r[?s > 1]/@id)
          + sum(for $r in DOC/rs/r where $r/s < 11 return $r/s)
          + sum(for $r in DOC/rs/r where $r/s < 11 return $r/data(d))
          + count(for $r in DOC/rs/r where $r/@k = "x" return $r)
          + count(for $r in DOC/rs/r let $s := $r/s where $s > 1 and $r/n = "a" return $s)
          + sum(for $r in DOC/rs/r where $r/@id < 11 return $r/s * 2)
          + sum(for $r in DOC/rs/r return $r/s + $r/d)
          ? sum(for $r in DOC/rs/r return xs:double($r/d))
          + distinct-values(DOC/rs/r/n)
          + distinct-values(DOC/rs/r/@k)
          ? distinct-values(DOC/rs/r/s)
          + string-join(DOC/rs/r/n, "|")
          + data(DOC/rs/r/@id)
          + data(DOC/rs/r/d)
          + DOC/rs/r[?@id = 2]
          + DOC/rs/r[?s > 1]/n
          + DOC/rs/r[?s > 1]/@k
          + DOC/rs/r[?s > 1]/in/z
          + DOC/rs/r[?@k = "x"][?string-length(n) = 1]/n
          + DOC/rs/r[?@id = 1]/o:q
          ? DOC//r[?s > 1]/n
          ? DOC//r[?s > 1]//n
          ? DOC//r[?s > 0]/r
          ? DOC/rs/r[?s > 1]/../r/n
          + for $r in DOC/rs/r where $r/s > 1 return $r
          + for $r in DOC/rs/r where $r/s > 1 return $r/n
          + for $r in DOC/rs/r where $r/s > 1 return string($r/n)
          + for $r in DOC/rs/r where $r/s > 1 return <x n="{$r/n}">{string($r/@id)}</x>
          + for $r in DOC/rs/r return <x n="{$r/n}">{string($r/d)}</x>
          + for $r in DOC/rs/r where $r/s > 1 return <x>{$r/n}</x>
          + for $r in DOC/rs/r where $r/s > 1 and $r/n = "a" return {"n": string($r/n), "s": $r/s * 2}
          ? for $r in DOC/rs/r return {"n": $r/n}
          + for $r in DOC/rs/r where $r/s > 1 and string-length($r/n) = 1 return data($r/@id)
          + for $r in DOC/rs/r let $q := $r/q where $r/s > 1 return <x>{$q}</x>
          + for $r in DOC/rs/r return if ($r/s > 1) then string($r/n) else "no"
          + for $r in DOC/rs/r return if ($r/n) then string($r/@id) else "no"
          + for $r in DOC/rs/r return if (exists($r/s)) then count($r/s) else empty($r/n)
          + for $r in DOC/rs/r order by $r/n return string($r/@id)
          + for $r in DOC/rs/r order by $r/@k descending, $r/n return string($r/@id)
          + for $r in DOC/rs/r order by xs:double($r/s) return string($r/@id)
          + for $r in DOC/rs/r order by xs:double($r/d) descending return string($r/@id)
          + for $r in DOC/rs/r order by $r/n empty greatest return string($r/@id)
          + for $r in DOC/rs/r where $r/s > 0 order by $r/@id return $r/n
          + for $r in DOC/rs/r where $r/s > 0 order by $r/n return string($r/s)
          ? subsequence(for $r in DOC/rs/r order by xs:double($r/d) return $r, 1, 3)
          + subsequence(for $r in DOC/rs/r where $r/d > -100 order by xs:double($r/d) return $r, 1, 3)
          ? subsequence(for $r in DOC/rs/r order by xs:double($r/d) descending return $r, 1, 3)
          + subsequence(for $r in DOC/rs/r where $r/d > -100 order by xs:double($r/d) descending return $r, 1, 3)
          ? subsequence(for $r in DOC/rs/r order by xs:double($r/d) descending return $r, 2, 2)
          + subsequence(for $r in DOC/rs/r where $r/d > -100 order by xs:double($r/d) descending return $r, 2, 2)
          ? subsequence(for $r in DOC/rs/r order by $r/n return <x>{$r/n}</x>, 1, 3)
          + subsequence(for $r in DOC/rs/r where $r/n != "zz" order by $r/n return <x>{$r/n}</x>, 1, 3)
          + subsequence(for $r in DOC/rs/r order by $r/n descending return string($r/@id), 1, 3)
          ? subsequence(for $r in DOC/rs/r order by xs:double($r/d) return $r/n, 1, 3)
          + subsequence(for $r in DOC/rs/r where $r/d > -100 order by xs:double($r/d) return $r/n, 1, 3)
          + subsequence(for $r in DOC/rs/r where $r/s > 1 order by $r/n return $r/q, 1, 1)
          + subsequence(for $r in DOC/rs/r where $r/s > 1 order by $r/@k return $r, 1, 2)
          + for $r in DOC/rs/r let $k := $r/@k group by $k return <g>{count($r)}</g>
          + for $r in DOC/rs/r let $k := $r/n group by $k return <g k="{$k}">{count($r)}</g>
          + for $r in DOC/rs/r let $k := $r/n group by $k return <g>{data($k), sum($r/s), count($r/s), avg($r/s)}</g>
          + for $r in DOC/rs/r let $k := $r/n group by $k return <g>{string($k), sum($r/d), min($r/d), max($r/d)}</g>
          + for $r in DOC/rs/r let $k := $r/@k let $s := $r/s group by $k return <g k="{$k}">{min($s), max($s)}</g>
          + for $r in DOC/rs/r where $r/@id < 11 let $k := $r/n group by $k return {"k": data($k), "s": sum($r/s)}
          + for $r in DOC/rs/r let $k := $r/n group by $k order by $k return <g k="{$k}">{count($r)}</g>
          + for $r in DOC/rs/r let $k := $r/n group by $k order by count($r) descending, $k return string($k)
          + for $r in DOC/rs/r let $k := $r/n group by $k where count($r) > 1 return string($k)
          + for $r in DOC/rs/r let $k := $r/n let $j := $r/@k group by $k, $j return <g k="{$k}" j="{$j}">{count($r)}</g>
          + for $r in DOC/rs/r let $k := $r/s group by $k return <g k="{$k}">{count($r)}</g>
          ? for $r in DOC/rs/r let $k := $r/d group by $k return <g k="{$k}">{count($r)}</g>
          ? for $r in DOC/rs/r let $k := $r/b group by $k return <g k="{$k}">{count($r)}</g>
          ? for $r in DOC/rs/r let $k := $r/n group by $k return <g>{$k}</g>
          ? for $r in DOC/rs/r let $k := $r/n group by $k return $k
          ? for $r in DOC/rs/r let $k := $r/n group by $k return <g>{$r/s}</g>
          ? for $r in DOC//r let $k := $r/n group by $k return <g k="{$k}">{count($r), sum($r/s)}</g>
          ? for $r in DOC//r order by $r/@id return string($r/n)
          ? for $r in DOC//r where $r/s > 1 return $r/n
          + let $d := DOC return count($d/rs/r[?s > 1])
          + let $d := DOC for $r in $d/rs/r where $r/s > 1 return $r/n
          + let $d := DOC return sum($d/rs/r/s) + count($d/rs/r[?n = "a"])
          + for $x in (1, 2, 3) return count(DOC/rs/r[?s > 1]) + $x
          + for $x in (1, 2) for $y in DOC/rs/r[?@id = 2] return <x>{$x, $y/n}</x>
          ? for $x in (1, 2) return count(DOC/rs/r[?s > $x])
          ? for $x in DOC/rs/r for $y in DOC/rs/r where $x/n = $y/n return string($y/@id)
          ? for $r in DOC/rs/r where $r/s + 1 = 3 return $r/n
          ? for $r in DOC/rs/r where $r/s > 1 return $r/..
          ? for $r in DOC/rs/r where $r/s > 1 return $r is $r
          ? for $r in DOC/rs/r where $r/s > 1 return name($r/n)
          ? for $r in DOC/rs/r where $r/s > 1 return $r/n instance of element()
          ? for $r in DOC/rs/r where $r/s > 1 return data($r/n) instance of xs:untypedAtomic
          ? for $r in DOC/rs/r where $r/s > 1 return data($r/s) instance of xs:untypedAtomic
          ? for $r in DOC/rs/r where $r/s > 1 return ($r/n, $r/s)
          ? for $r in DOC/rs/r where $r/n = "a" and $r/s > 1 return $r/s eq 10
          ? for $r in DOC/rs/r where $r/n = "a" return $r/s + "1"
          ? for $r in DOC/rs/r return xs:integer($r/s)
          ? for $r in DOC/rs/r return xs:integer($r/d)
          ? for $r in DOC/rs/r return -$r/s
          ? for $r in DOC/rs/r return $r/s idiv 3
          ? for $r in DOC/rs/r return concat($r/n, "-", $r/s)
          ? for $r in DOC/rs/r return upper-case($r/n)
          ? for $r in DOC/rs/r return $r/n || "x"
          ? for $r in DOC/rs/r where $r/n < $r/@k return string($r/@id)
          ? for $r in DOC/rs/r where $r/s < $r/@id return string($r/@id)
          ? for $r in DOC/rs/r where some $x in $r/n satisfies $x = "a" return string($r/@id)
          ? for $r at $p in DOC/rs/r where $r/s > 1 return $p
          ? (DOC/rs/r[?s > 1])[[1]]
          ? sum(for $r in DOC/rs/r where $r/s > 1 order by $r/n return $r/d)
          ? for $r in DOC/rs/r/in where $r/z > 1 return $r
          ? count(DOC/rs/r[?@id])
          ? DOC/rs/r[?@id = 2]/@id + 1
          ? DOC/*/r[?s > 1]/n
          ? DOC/rs/*[?s > 1]/n
          ? DOC/rs/r[?s > 1]/*
          ? DOC/rs/r[?s > 1]/n/text()
          ? for $r in DOC/rs/r where $r/n/text() = "a" return string($r/@id)
          + for $r in DOC/rs/r let $k := $r/n group by $k let $c := count($r) where $c > 1 order by $k return <g k="{$k}">{$c, $c + 1}</g>
          ? for $r in DOC/rs/r let $k := $r/n group by $k let $k := count($r) return <g>{$k}</g>
          ? for $r in DOC/rs/r let $k := $r/s group by $k return <g>{sum($k), max($k), count($k)}</g>
          ? for $r in DOC/rs/r let $k := $r/n group by $k let $f := $r/s return <g>{count($r), $f}</g>
          ? for $r in DOC/rs/r let $k := $r/n group by $k return <g>{count($r) * 2, count($r), max($r/s), max($r/d)}</g>
          + fn:count(DOC/rs/r[?s > 1])
          ? for $r in DOC/rs/r return count($r/n/text())
          ? for $r in DOC/rs/r where exists($r/n/text()) return string($r/@id)
          ? for $r in DOC/rs/r return count($r/n/node())
          ? for $r in DOC/rs/r return count($r/n/*)
          ? for $r in DOC/rs/r return string($r/n/../@id)
          ? for $r in DOC/rs/r return string($r/n/following-sibling::s)
          ? for $r in DOC/rs/r return string($r/n[?1])
          ? for $r in DOC/rs/r return string($r/in/z[?$$ > 1])
          ? count(DOC//@id)
          ? count(DOC/rs//@id)
          ? sum(DOC//r/@id)
          ? count(DOC//r//@id)
          ? sum(DOC/rs/r//@id)
          ? count(DOC/rs/r//in//z)
          ? for $r in DOC/rs/r where not($r/n) return string($r/@id)
          ? for $r in DOC/rs/r return boolean($r/n)
          ? for $r in DOC/rs/r return not($r/n)
          ? for $r in DOC/rs/r return if ($r/n) then 1 else 2
          ? for $r in DOC/rs/r where $r/n and $r/s return string($r/@id)
          ? for $r in DOC/rs/r where $r/n return string($r/@id)
          ? count(DOC/rs/r[?n])
          ? count(DOC/rs/r[?not(n)])
          ? for $r in DOC/rs/r return xs:string($r/s)
          ? for $r in DOC/rs/r return xs:string($r/d)
          ? for $r in DOC/rs/r return xs:integer($r/s)
          ? for $r in DOC/rs/r return xs:decimal($r/d)
          ? for $r in DOC/rs/r return $r/s > -5
          ? for $r in DOC/rs/r return -5.5 < $r/d
          ? for $r in DOC/rs/r return $r/s >= 10
          ? for $r in DOC/rs/r return $r/s = 10
          ? for $r in DOC/rs/r return $r/n ge "a"
          ? for $r in DOC/rs/r return $r/n >= "a"
          ? for $r in DOC/rs/r return $r/n eq "a"
          ? for $r in DOC/rs/r return $r/s << $r/d
          ? for $r in DOC/rs/r return $r is $r
          ? DOC/rs/r[?position() = 2]/@id/string()
          ? count(DOC/rs/r[?s > 1][?position() = 1])
          ? count(DOC/rs/r[?position() = 1][?s > 1])
          ? DOC/rs/r[?last() > 2 and s > 1]/n/string()
          ? count(DOC/rs/r[?contains($$, "a")])
          ? count(DOC/rs/r[?contains(string(), "a")])
          ? count(DOC/rs/r[?string-length(string(n)) = 1])
          ? count(DOC/rs/r[?$$/s > 1])
          ? count(DOC/rs/r[?$$/@id = 2])
          ? count(DOC/rs/r[?$$ = "a"])
          ? for $r in DOC/rs/r group by $r return count($r)
          ? for $r in DOC/rs/r where exists($r) return string($r/n)
          ? for $r in DOC/rs/r return count($r)
          ? for $r in DOC/rs/r return string($r)
          ? for $r in DOC/rs/r return name($r)
          + for $r in DOC/rs/r where fn:not(fn:empty($r/s)) return fn:string($r/n)
          ? for $r in DOC/rs/r let $k := $r/s group by $k return <g>{sum($k), count($r)}</g>
          ? for $r in DOC/rs/r let $k := $r/s group by $k return <g>{max($k), min($k), avg($k)}</g>
          ? for $r in DOC/rs/r let $k := $r/n group by $k let $k := "x" return <g k="{$k}">{count($r)}</g>
          ? for $r in DOC/rs/r let $k := $r/n group by $k let $c := count($r) where $c > 1 return <g k="{$k}">{$c}</g>
          ? for $r in DOC/rs/r let $k := $r/n group by $k let $m := max($r/s) order by $m descending, $k return string($k)
          ? for $r in DOC/rs/r let $k := $r/n group by $k let $q := $r/s return <g k="{$k}">{count($q)}</g>
          ? string-join(DOC//r/d, ",")
          ? string-join(DOC//r//d, ",")
          ? string-join(DOC/rs/r/in/z, ",")
          ? sum(DOC//r/d)
          ? avg(DOC//r//d)
          ? sum(for $r in DOC//r return $r/d)
          ? count(DOC/rs/r[?n]/s)
          ? sum(DOC/rs/r[?s > 1]/in/z)
          ? sum(DOC/rs/r/in[?z > 1]/z)
          ? count(DOC/rs/*/s)
          ? sum(DOC/rs/r/following-sibling::r/s)
          ? sum(DOC/rs/r/in/../s)
          ? let $u := 2 for $r in DOC/rs/r where $r/s > $u return string($r/@id)
          ? let $doc := DOC let $u := 2 for $r in $doc/rs/r where $r/s > $u return string($r/@id)
          ? let $doc := DOC let $u := 2 for $r in $doc/rs/r where $r/s > 1 return string($r/@id)
          ? let $doc := DOC for $r in $doc/rs/r where $r/s > 1 return name($doc/*)
          ? let $doc := DOC for $r in $doc/rs/r let $x := count($doc/rs/r) where $r/s > 1 return $x
          ? for $r in DOC/rs/r where ($r/s > 1) return string($r/@id)
          ? for $r in DOC/rs/r where (($r/s > 1) and ($r/n = "a")) return string($r/@id)
          ? DOC/rs/r[?(n)]/@id/string()
          ? DOC/rs/r[?(s > 1)]/@id/string()
          ? DOC/rs/r[?(2)]/@id/string()
          ? DOC/rs/r[?in/z]/@id/string()
          ? DOC/rs/r[?string-length(n)]/@id/string()
          ? DOC/rs/r[?count(n)]/@id/string()
          ? DOC/rs/r[?s > last()]/@id/string()
          ? DOC/rs/r[?s > 1 and position() < 3]/@id/string()
          ? count(DOC/rs/r[?@id > 1 and @id = "2"])
          ? count(DOC/rs/r[?contains(n, "a") and n = "a"])
          ? count(DOC/rs/r[?contains(n, k)])
          ? count(DOC/rs/r[?contains("abc", n)])
          ? count(DOC/rs/r[?starts-with(n, "a")])
          ? count(DOC/rs/r[?1 = 1])
          ? count(DOC/rs/r[?1 = 2])
          ? count(DOC/rs/r[?s << d])
          ? count(DOC/rs/r[?s is d])
          ? count(DOC/rs/r[?xs:double(n) = "a"])
          ? count(DOC/rs/r[?xs:double(s) eq 2])
          ? count(DOC/rs/r[?s >= 9007199254740992])
          ? count(DOC/rs/r[?s > -9007199254740992])
          ? for $r in DOC/rs/r where $r/s > 0 let $x := xs:double($r/n) where $r/@id = 1000 return $x
          ? for $r in DOC/rs/r where xs:double($r/n) > 1 and $r/@id = 1000 return $r
          ? for $r in DOC/rs/r where $r/@id = 1000 and xs:double($r/n) > 1 return $r
          ? for $r in DOC/rs/r where xs:double($r/n) > 1 where $r/@id = 1000 return string($r/@id)
          ? for $r in DOC/rs/r order by $r/n where $r/@id > 2 return string($r/@id)
          ? for $r in DOC/rs/r order by xs:double($r/n) where $r/@id = 1000 return string($r/@id)
          ? for $r in DOC/rs/r let $s := $r/s where $s > 1 return <x>{$s}</x>
          ? for $r in DOC/rs/r let $s := $r/s + 1 where $s > 1 and $r/@id > 1 return $s
          ? for $r in DOC/rs/r let $r := $r/n return string($r)
          ? subsequence(for $r in DOC/rs/r where $r/@id < 9 order by $r/@id return $r/n, 1, 0)
          ? subsequence(for $r in DOC/rs/r order by xs:double($r/@id) return string($r/n), 1, 1)
          ? subsequence(DOC/rs/r[?s > 1], 1, 1)
          ? subsequence(DOC/rs/r/n, 2, 2)
          ? count(DOC/rs/r[?s > 1000000])
          ? DOC/rs/r[?s > 1000000]/n
          ? count(DOC/rs/r[?t = "2027-01-01T00:00:00Z"])
          ? count(DOC/rs/r[?t > "2027-01-01T00:00:00Z"])
          ? for $r in DOC/rs/r where $r/t > "2027-01-01T00:00:00Z" return string($r/@id)
          ? for $r in DOC/rs/r order by $r/t return string($r/t)
          ? for $r in DOC/rs/r let $k := $r/t group by $k return <g k="{$k}">{count($r)}</g>
          ? max(DOC/rs/r/t)
          ? sum(for $r in DOC/rs/r where $r/@id > 1000 return $r/d)
          ? avg(for $r in DOC/rs/r where $r/@id > 1000 return $r/d)
          ? min(for $r in DOC/rs/r where $r/@id > 1000 return $r/d)
          ? max(for $r in DOC/rs/r where $r/@id > 1000 return $r/d)
          ? count(for $r in DOC/rs/r where $r/@id > 1000 return $r/d)
          ? sum(for $r in DOC/rs/r where $r/@id > 1000 return $r/s)
          ? min(for $r in DOC/rs/r where $r/@id > 1000 return $r/s)
          ? count(for $r in DOC/rs/r where $r/@id > 1000 return $r/s)
          ? for $r in DOC/rs/r let $k := $r/n group by $k return <g k="{$k}">{max($r/s), count($r), min($r/s)}</g>
          ? for $r in DOC/rs/r let $k := $r/n group by $k where $r/s > 1 return <g k="{$k}">{count($r)}</g>
          ? for $r in DOC/rs/r let $k := $r/n group by $k where not($r/s > 1) return <g k="{$k}">{count($r)}</g>
          ? for $r in DOC/rs/r where $r/s * 2 > 3 let $k := $r/n group by $k return <g k="{$k}">{count($r)}</g>
          ? for $r in DOC/rs/r where $r/s > 1 and string-length($r/n) = 1 let $k := $r/n group by $k return <g k="{$k}">{count($r)}</g>
          ? for $r in DOC/rs/r let $x := $r/s * 2 let $k := $r/n group by $k return <g k="{$k}">{sum($x)}</g>
          ? for $r in DOC/rs/r let $k := $r/n let $k := $r/@k group by $k return <g k="{$k}">{count($r)}</g>
          ? for $r in DOC/rs/r[?s > 1][?string-length(n) = 1] return $r
          ? for $r in DOC/rs/r[?string-length(n) = 1][?s > 1] return $r/n
          ? for $r in DOC/rs/r[?s > 1][?string-length(n) = 1] where $r/@id > 2 return $r/n
          ? subsequence(for $r in DOC/rs/r[?@id > 0][?string-length(n) = 1] order by $r/n return $r, 1, 2)
          ? count(for $r in DOC/rs/r[?s > 1][?string-length(n) = 1] return $r)
          ? count(DOC/rs/r[?@id > 1][?count(n)])
          ? DOC/rs/r[?@id > 1][?count(n)]/@id/string()
          ? DOC/rs/r[?@id > 1][?2]/@id/string()
          ? DOC/rs/r[?@id > 1][?n/string-length($$)]/@id/string()
          ? DOC/rs/r[?@id > 1][?xs:integer("1")]/@id/string()
          ? DOC/rs/r[?@id > 1][?(s, n)]/@id/string()
          ? DOC/rs/r[?@id > 1][?(1)]/@id/string()
          ? count(DOC/rs/self::node()/r[?s > 1])
          ? count(DOC/rs/self::rs/r[?s > 1])
          ? count(DOC/rs/descendant-or-self::*/r[?s > 1])
          ? count(DOC/rs/descendant-or-self::rs/r[?s > 1])
          ? count(DOC/rs/descendant::node()/r[?s > 1])
          ? count(DOC/rs/descendant-or-self::node()/r[?s > 1])
          ? count(DOC/rs/descendant-or-self::node()[?s]/r[?s > 1])
          ? count(DOC//r//s)
          ? sum(DOC//r//s)
          ? avg(DOC//r//s)
          ? min(DOC//r//s)
          ? max(DOC//r//@id)
          ? count(DOC//r[?s > 1]//s)
          ? sum(DOC//r[?@id > 0]//s)
          ? DOC//r[?@id > 0]/..
          ? DOC//r[?@id > 0]/../@id/string()
          ? DOC//r[?@id > 0]//s/string()
          ? count(DOC/rs/r/n/string())
          ? sum(DOC/rs/r/n/string-length($$))
          ? count(DOC/rs/r[?s > 1][?contains(string(), "a")])
          ? count(DOC/rs/r[?s > 1 and string() != "x"])
          ? count(DOC/rs/r[?s > 1 and string-length() > 3])
          ? count(DOC/rs/r[?s > 1][?$$ != "a"])
          ? count(DOC/rs/r[?s > 1 and string($$) != "x"])
          ? count(DOC/rs/r[?s > 1 and $$/n = "a"])
          ? count(DOC/rs/r[?s * 2 > 2 and string-length($$/n) = 1])
          ? count(DOC/rs/r[?s > 1 and local-name() = "r"])
          ? for $r in DOC/rs/r[?s > 1 and string() != "x"] return string($r/n)
          ? for $r in DOC/rs/r where $r/s > 1 and string($r) != "x" return string($r/n)
          ? for $r in DOC/rs/r where $r/s > 1 group by $r return count($r)
          ? for $r in DOC/rs/r let $k := $r/n group by $r, $k return <g k="{$k}">{count($r)}</g>
          ? for $r in DOC/rs/r let $x := 1 let $k := $r/n group by $x, $k return <g k="{$k}">{$x, count($r)}</g>
          ? for $r in DOC/rs/r let $s := $r/s let $n := $r/n where $s > 1 return <x>{count($s), count($n), string($n)}</x>
          ? for $r in DOC/rs/r let $x := 5 where $r/s > 1 return <x>{count($x), exists($x), string($r/n)}</x>
          ? count(DOC/rs/r[?s > 1 and s != "3"])
          ? count(DOC/rs/r[?s = "010" or s > 100])
          ? count(DOC/rs/r[?s > 1 and s = "010"])
          ? count(DOC/rs/r[?s > 1 and s = "+2"])
          ? count(DOC/rs/r[?s = "10" or s = 2])
          ? count(DOC/rs/r[?d > 1 and d = "1.50"])
          ? count(DOC/rs/r[?d = "2" or d = "1.5"])
          ? sum(for $r in DOC/rs/r where $r/s > 1 and $r/s = "010" return $r/s)
          ? for $r in DOC/rs/r where $r/s > 1 and $r/s != "10" return string($r/@id)
          ? count(DOC//r[?s > 1 and s != "010"])
          ? count(DOC//r//n)
          ? count(DOC//r[?s > 1]//n)
          ? min(DOC//r//n)
          ? max(for $r in DOC//r return $r//n)
          ? count(for $r in DOC//r return $r//n)
          ? for $r in DOC/rs/r let $q := $r/n * 2 where $r/s > 100 return $q
          ? for $r in DOC/rs/r let $q := $r/n * 2 where $r/s > 100 return <x>{$q, string($r/@id)}</x>
          ? for $r in DOC/rs/r order by $r/n * 1 where $r/s > 100 return string($r/@id)
          ? subsequence(for $r in DOC/rs/r where $r/d != 0.1 order by xs:double($r/d) return $r, 1, 2)
          ? subsequence(for $r in DOC/rs/r where $r/d != 1.5 order by xs:double($r/d) descending return string($r/@id), 1, 2)
          ? subsequence(for $r in DOC/rs/r where $r/d > 0 order by xs:double($r/d) descending, xs:double($r/@id) return $r/n, 1, 3)
          ? subsequence(for $r in DOC//r where $r/d > 0 order by xs:double($r/d) return string($r/@id), 1, 1)
          ? declare function local:count($x) { 7 }; local:count(DOC/rs/r)
          ? declare function local:sum($x) { 7 }; local:sum(DOC/rs/r/s)
          ? declare function local:string($x) { <f>{$x}</f> }; for $r in DOC/rs/r return local:string($r/n)
          ? declare function local:not($x) { $x }; count(DOC/rs/r[?local:not(s = 10)])
          ? declare function local:exists($x) { name($x) }; for $r in DOC/rs/r return local:exists($r/n)
          """;

  @TempDir
  static Path directory;

  private BasicXmlDBStore store;
  private SirixCompileChain chain;
  private SirixQueryContext ctx;

  private final long failed = XmlProjectionReader.failedCount();

  private static final String SHARED_DICTIONARIES = "sirix.projection.globalDict";

  private record Resource(String name, String xml, List<String> indexes) {
  }

  private static final List<Resource> RESOURCES =
      List.of(new Resource("clean", CLEAN, List.of(TYPED)), new Resource("clean-text", CLEAN, List.of(TEXT)),
          new Resource("clean-both", CLEAN, List.of(TEXT, BELOW, NAMESPACE, TYPED)),
          new Resource("odd", ODD, List.of(TYPED)), new Resource("odd-both", ODD, List.of(BELOW, TEXT, TYPED)),
          new Resource("padded", PADDED, List.of(TYPED)), new Resource("padded-text", PADDED, List.of(TEXT, BELOW)),
          new Resource("nested", NESTED, List.of(TYPED, BELOW)), new Resource("nested-below", NESTED, List.of(BELOW)),
          new Resource("inner-only", INNER_ONLY, List.of(BELOW)), new Resource("ordered", ORDERED, List.of(BELOW)),
          new Resource("instants", INSTANTS, List.of(INSTANT)), new Resource("clean-shared", CLEAN, List.of(TYPED)),
          new Resource("odd-shared", ODD, List.of(TEXT, BELOW)));

  @BeforeAll
  void load() {
    ProjectionIndexCatalog.clearCache();
    store = BasicXmlDBStore.newBuilder().location(directory).buildPathSummary(true).build();
    chain = SirixCompileChain.createWithNodeStore(store);
    ctx = SirixQueryContext.createWithNodeStore(store);
    for (final Resource resource : RESOURCES) {
      store.create(resource.name, "r", new DocumentParser(resource.xml));
      store.create(resource.name + "-plain", "r", new DocumentParser(resource.xml));
      // A text column of many different texts has one dictionary for all row groups; here each has.
      final boolean shared = resource.name.endsWith("-shared");
      final String before = System.getProperty(SHARED_DICTIONARIES);
      if (shared) {
        System.setProperty(SHARED_DICTIONARIES, "always");
      }
      try {
        createIndexes(resource);
      } finally {
        if (shared && before == null) {
          System.clearProperty(SHARED_DICTIONARIES);
        } else if (shared) {
          System.setProperty(SHARED_DICTIONARIES, before);
        }
      }
      if (shared) {
        assertTrue(ProjectionIndexBuilder.globalDictionaryColumnsBuilt() > 0, resource.name);
      }
    }
  }

  private void createIndexes(final Resource resource) {
    for (final String index : resource.indexes) {
      new Query(chain, "declare namespace o = 'urn:o'; let $doc := xn:doc('" + resource.name + "','r') let $i := "
          + index + " return sdb:commit($doc)").evaluate(ctx);
    }
  }

  @AfterAll
  void close() {
    ctx.close();
    chain.close();
    store.close();
  }

  private static Stream<String> queries() {
    return QUERIES.lines();
  }

  @ParameterizedTest
  @MethodSource("queries")
  void anIndexChangesNoAnswer(final String line) {
    final String query = line.substring(2);
    for (final Resource resource : RESOURCES) {
      final String expected = run(query, resource.name + "-plain");
      assertNotEquals("error err:XPST0003", expected, "the query is no query");
      final long before = XmlProjectionReader.servedCount();
      assertEquals(expected, run(query, resource.name), resource.name);
      if (line.charAt(0) == '+' && resource.name.equals("clean")) {
        assertTrue(XmlProjectionReader.servedCount() > before, () -> "read from the document: " + query);
      }
    }
    assertEquals(failed, XmlProjectionReader.failedCount(), "an index could not be read");
  }

  /**
   * A parallel chain leaves the order of groups and of equal sort keys open, with and without an
   * index, so the contents are compared. A limit may cut equal keys differently and is left out. So
   * is a condition behind a sort whose key is an error: there Brackit's parallel sort throws a
   * NullPointerException, without an index too.
   */
  @ParameterizedTest
  @MethodSource("queriesWithoutALimit")
  void aParallelChainGivesTheSameContents(final String query) {
    try (final SirixCompileChain parallel = SirixCompileChain.createParallel(store, null)) {
      for (final String resource : List.of("clean", "odd", "padded")) {
        assertArrayEquals(sortedText(run(parallel, query, resource + "-plain")),
            sortedText(run(parallel, query, resource)), resource);
      }
    }
  }

  private static Stream<String> queriesWithoutALimit() {
    return queries().map(line -> line.substring(2))
                    .filter(query -> !query.contains("subsequence") && !query.contains("order by xs:double($r/n) where")
                        && !query.contains("order by $r/n * 1 where"));
  }

  private static char[] sortedText(final String answer) {
    final char[] text = answer.toCharArray();
    Arrays.sort(text);
    return text;
  }

  private String run(final String query, final String database) {
    return run(chain, query, database);
  }

  /** The serialized answer, or the code of the error. */
  private String run(final SirixCompileChain chain, final String query, final String database) {
    final var out = new ByteArrayOutputStream();
    final String text = "declare namespace o = 'urn:o'; " + query.replace("DOC", "xn:doc('" + database + "','r')");
    try {
      new Query(chain, text).serialize(ctx, new PrintStream(out, true, StandardCharsets.UTF_8));
    } catch (final QueryException failed) {
      return "error " + failed.getCode();
    }
    return out.toString(StandardCharsets.UTF_8);
  }
}
