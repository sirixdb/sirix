package io.sirix.query.function.xml.temporal;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.brackit.query.Query;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.node.BasicXmlDBStore;
import io.sirix.spec.Verifies;
import io.sirix.utils.SirixFiles;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.StringJoiner;
import java.util.concurrent.atomic.AtomicInteger;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.Tuple;
import net.jqwik.api.constraints.Size;
import net.jqwik.api.lifecycle.AfterContainer;
import net.jqwik.api.lifecycle.BeforeContainer;
import org.jspecify.annotations.Nullable;

/**
 * VER-402 against an oracle: on random records, {@code xn:valid-at} and {@code xn:open-bitemporal}
 * answer what a plain list of instants says. The oracle is written from the requirement and calls
 * no product code.
 *
 * <p>
 * All bounds and points lie on a handful of instants, one microsecond apart in part, so equal and
 * touching endpoints are the common case. Bounds may lie one nanosecond off such an instant, which
 * no point can name.
 */
@Verifies("VER-402")
@Verifies("QRY-910")
final class XmlValidTimeOracleProperty {
  private static final Instant BASE = Instant.parse("2026-02-28T23:59:59Z");
  private static final List<Instant> INSTANTS = List.of(BASE, BASE.plusNanos(1_000), BASE.plusNanos(2_000),
      BASE.plusMillis(1), BASE.plusSeconds(1), BASE.plusSeconds(86_400), Instant.parse("1969-12-31T23:59:59.999999Z"));
  private static final List<String> MALFORMED =
      List.of("", "soon", "2026-02-28", "2026-02-30T00:00:00Z", " 2026-02-28T23:59:59Z", "2026-02-28T23:59:59");
  private static final AtomicInteger RESOURCES = new AtomicInteger();

  // jqwik invokes @BeforeContainer before the properties; NullAway does not recognize that lifecycle.
  @SuppressWarnings("NullAway.Init")
  private static Path directory;
  @SuppressWarnings("NullAway.Init")
  private static BasicXmlDBStore store;
  @SuppressWarnings("NullAway.Init")
  private static SirixQueryContext context;
  @SuppressWarnings("NullAway.Init")
  private static SirixCompileChain chain;

  /** What a record says about one bound: its text, or none, and the instant the text denotes. */
  record Bound(@Nullable String text, @Nullable Instant instant) {
  }

  record Entry(Bound from, Bound to) {
    boolean validAt(final Instant point, final boolean endIncluded) {
      if (from.instant == null && to.instant == null) {
        return false;
      }
      final boolean started = from.instant == null || from.instant.equals(point) || from.instant.isBefore(point);
      final boolean ended =
          to.instant != null && (to.instant.isBefore(point) || !endIncluded && to.instant.equals(point));
      return started && !ended;
    }
  }

  @BeforeContainer
  static void openStore() throws Exception {
    directory = Files.createTempDirectory("sirix-xml-valid-time-");
    store = BasicXmlDBStore.newBuilder().location(directory).build();
    context = SirixQueryContext.createWithNodeStore(store);
    chain = SirixCompileChain.createWithNodeStore(store);
  }

  @AfterContainer
  static void closeStore() {
    chain.close();
    context.close();
    store.close();
    SirixFiles.recursiveRemove(directory);
  }

  @Property(tries = 60)
  void theScanAnswersWhatTheListOfInstantsSays(@ForAll("entries") @Size(max = 12) final List<Entry> entries,
      @ForAll final boolean attributes) {
    final String resource = "r" + RESOURCES.incrementAndGet();
    final StringBuilder xml = new StringBuilder("<r>");
    for (int i = 0; i < entries.size(); i++) {
      append(xml, i, entries.get(i), attributes);
    }
    new Query(chain, "xn:store('db','" + resource + "'," + xml.append("</r>") + ",{" + (attributes
        ? XmlValidTimeFixture.ATTRIBUTES
        : XmlValidTimeFixture.CHILDREN) + "})").evaluate(context);

    for (final Instant point : INSTANTS) {
      assertEquals(expected(entries, point, true), ids("xn:valid-at('db','" + resource + "',", point),
          () -> "valid-at " + point + " of " + xml);
      assertEquals(expected(entries, point, false),
          ids("xn:open-bitemporal('db','" + resource + "',xs:dateTime('" + XmlValidTimeFixture.LATEST + "'),", point),
          () -> "open-bitemporal " + point + " of " + xml);
    }
  }

  private static String expected(final List<Entry> entries, final Instant point, final boolean endIncluded) {
    final StringJoiner ids = new StringJoiner(" ");
    for (int i = 0; i < entries.size(); i++) {
      if (entries.get(i).validAt(point, endIncluded)) {
        ids.add("e" + i);
      }
    }
    return ids.toString();
  }

  private static String ids(final String call, final Instant point) {
    return XmlValidTimeFixture.evaluate(chain, context,
        "for $r in " + call + "xs:dateTime('" + point + "')) return string($r/@id)");
  }

  private static void append(final StringBuilder xml, final int id, final Entry entry, final boolean attributes) {
    xml.append("<p id='e").append(id).append('\'');
    if (attributes) {
      attribute(xml, "validTo", entry.to.text);
      attribute(xml, "validFrom", entry.from.text);
      xml.append("/>");
    } else {
      xml.append('>');
      child(xml, "validFrom", entry.from.text);
      child(xml, "validTo", entry.to.text);
      xml.append("</p>");
    }
    // Nodes between the records are not records.
    xml.append(id % 2 == 0
        ? "text"
        : "<!--c-->");
  }

  private static void attribute(final StringBuilder xml, final String name, final @Nullable String text) {
    if (text != null) {
      xml.append(' ').append(name).append("='").append(text).append('\'');
    }
  }

  private static void child(final StringBuilder xml, final String name, final @Nullable String text) {
    if (text != null) {
      xml.append('<').append(name).append('>').append(text).append("</").append(name).append('>');
    }
  }

  @Provide
  Arbitrary<List<Entry>> entries() {
    return Combinators.combine(bounds(), bounds()).as(Entry::new).list();
  }

  private static Arbitrary<Bound> bounds() {
    final Arbitrary<Instant> exact = Arbitraries.of(INSTANTS);
    final Arbitrary<Instant> beside =
        Combinators.combine(exact, Arbitraries.of(-1L, 1L)).as((instant, nanos) -> instant.plusNanos(nanos));
    return Arbitraries.frequencyOf(Tuple.of(6, exact.map(instant -> new Bound(instant.toString(), instant))),
        Tuple.of(2, beside
                          .map(instant -> new Bound(instant.toString(), instant))),
        Tuple.of(2,
            exact.map(instant -> new Bound(
                DateTimeFormatter.ISO_OFFSET_DATE_TIME.format(instant.atOffset(ZoneOffset.ofHoursMinutes(-5, -30))),
                instant))),
        Tuple.of(1, Arbitraries.of(MALFORMED).map(text -> new Bound(text, null))),
        Tuple.of(2, Arbitraries.just(new Bound(null, null))));
  }
}
