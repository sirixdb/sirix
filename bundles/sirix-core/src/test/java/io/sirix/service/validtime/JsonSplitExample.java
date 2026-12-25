package io.sirix.service.validtime;

import io.sirix.api.json.JsonNodeTrx;
import org.jspecify.annotations.Nullable;

import java.util.List;

/**
 * The JSON examples of spec/VTP-valid-time-split.md. {@code Jan} stands for the first instant of
 * that month in 2026, UTC, in every text here.
 *
 * @param number the number of the example in the chapter
 * @param before the records of revision 1
 * @param selected the node keys the caller names
 * @param from the start of the portion, or {@code null}
 * @param to the end of the portion, or {@code null}
 * @param city the city the update sets, or {@code null} for a delete
 * @param after the records of revision 2
 * @param keys their node keys
 * @param records the {@code records} member of the response
 * @param diff the entries of the diff between the two revisions
 */
record JsonSplitExample(String number, String before, long[] selected, @Nullable String from, @Nullable String to,
    @Nullable String city, String after, List<Long> keys, String records, List<String> diff) {

  private static final String R1 = "{'id':'r1','validFrom':'Jan','validTo':'Jul','city':'Berlin'}";
  private static final String R1_TO_NULL = R1.replace("'Jul'", "null");
  private static final String R1_WITHOUT_TO = R1.replace("'validTo':'Jul',", "");

  static List<JsonSplitExample> all() {
    return List.of(
        update("1 overlap at the start", R1, "Jan", "Mar", "Munich",
            r1("Jan", "Mar", "Munich") + "," + r1("Mar", "Jul", "Berlin"), List.of(2L, 7L),
            affected(2, "Jan", "Jul", "Jan", "Mar", "changed 2 Jan Mar", "trailing 7 Mar Jul"),
            List.of("update 5", "update 6", "insert 7")),

        update("2 in the middle", R1, "Mar", "Jun", "Munich",
            r1("Jan", "Mar", "Berlin") + "," + r1("Mar", "Jun", "Munich") + "," + r1("Jun", "Jul", "Berlin"),
            List.of(7L, 2L, 12L),
            affected(2, "Jan", "Jul", "Mar", "Jun", "leading 7 Jan Mar", "changed 2 Mar Jun", "trailing 12 Jun Jul"),
            List.of("insert 7", "update 4", "update 5", "update 6", "insert 12")),

        update("3 at the end", R1, "Jun", null, "Munich", r1("Jan", "Jun", "Berlin") + "," + r1("Jun", "Jul", "Munich"),
            List.of(7L, 2L), affected(2, "Jan", "Jul", "Jun", "Jul", "leading 7 Jan Jun", "changed 2 Jun Jul"),
            List.of("insert 7", "update 4", "update 6")),

        update("4 exact cover", R1, "Jan", "Jul", "Munich", r1("Jan", "Jul", "Munich"), List.of(2L),
            affected(2, "Jan", "Jul", "Jan", "Jul", "changed 2 Jan Jul"), List.of("update 6")),

        update("5 disjoint, touching", R1, "Jul", null, "Munich", R1, List.of(2L), "", List.of()),

        update("6 open-ended, absent", R1_WITHOUT_TO, "Mar", "Jun", "Munich",
            "{'id':'r1','validFrom':'Jan','city':'Berlin','validTo':'Mar'},"
                + "{'id':'r1','validFrom':'Mar','city':'Munich','validTo':'Jun'},"
                + "{'id':'r1','validFrom':'Jun','city':'Berlin'}",
            List.of(6L, 2L, 11L),
            affected(2, "Jan", null, "Mar", "Jun", "leading 6 Jan Mar", "changed 2 Mar Jun", "trailing 11 Jun null"),
            List.of("insert 6", "update 4", "update 5", "insert 15", "insert 11")),

        update("7 open-ended, stored null", R1_TO_NULL, "Mar", "Jun", "Munich",
            r1("Jan", "Mar", "Berlin") + "," + r1("Mar", "Jun", "Munich") + "," + r1("Jun", null, "Berlin"),
            List.of(7L, 2L, 13L),
            affected(2, "Jan", null, "Mar", "Jun", "leading 7 Jan Mar", "changed 2 Mar Jun", "trailing 13 Jun null"),
            List.of("insert 7", "update 4", "replace 5 by 18", "update 6", "insert 13")),

        update("8 patch changes nothing", R1, "Mar", "Jun", "Berlin",
            r1("Jan", "Mar", "Berlin") + "," + r1("Mar", "Jun", "Berlin") + "," + r1("Jun", "Jul", "Berlin"),
            List.of(7L, 2L, 12L),
            affected(2, "Jan", "Jul", "Mar", "Jun", "leading 7 Jan Mar", "changed 2 Mar Jun", "trailing 12 Jun Jul"),
            List.of("insert 7", "update 4", "update 5", "insert 12")),

        new JsonSplitExample("9 three records",
            R1 + ",{'id':'r2','validFrom':'May','validTo':'Jul','city':'Berlin'}"
                + ",{'id':'r3','validFrom':'Aug','city':'Berlin'}",
            new long[] {12, 2, 7}, "Mar", "Jun", "Munich",
            r1("Jan", "Mar", "Berlin") + "," + r1("Mar", "Jun", "Munich") + "," + r1("Jun", "Jul", "Berlin")
                + ",{'id':'r2','validFrom':'May','validTo':'Jun','city':'Munich'}"
                + ",{'id':'r2','validFrom':'Jun','validTo':'Jul','city':'Berlin'}"
                + ",{'id':'r3','validFrom':'Aug','city':'Berlin'}",
            List.of(16L, 2L, 21L, 7L, 26L, 12L),
            affected(2, "Jan", "Jul", "Mar", "Jun", "leading 16 Jan Mar", "changed 2 Mar Jun", "trailing 21 Jun Jul")
                + "," + affected(7, "May", "Jul", "May", "Jun", "changed 7 May Jun", "trailing 26 Jun Jul"),
            List.of("insert 16", "update 4", "update 5", "update 6", "insert 21", "update 10", "update 11",
                "insert 26")),

        delete("11 start", R1, null, "Mar", r1("Mar", "Jul", "Berlin"), List.of(7L),
            affected(2, "Jan", "Jul", "Jan", "Mar", "trailing 7 Mar Jul"), List.of("replace 2 by 7")),

        delete("12 middle", R1, "Mar", "Jun", r1("Jan", "Mar", "Berlin") + "," + r1("Jun", "Jul", "Berlin"),
            List.of(7L, 12L), affected(2, "Jan", "Jul", "Mar", "Jun", "leading 7 Jan Mar", "trailing 12 Jun Jul"),
            List.of("insert 7", "insert 12", "delete 2")),

        delete("13 end", R1, "Jun", null, r1("Jan", "Jun", "Berlin"), List.of(7L),
            affected(2, "Jan", "Jul", "Jun", "Jul", "leading 7 Jan Jun"), List.of("replace 2 by 7")),

        delete("14 all of it", R1, null, null, "", List.of(), affected(2, "Jan", "Jul", "Jan", "Jul"),
            List.of("delete 2")),

        delete("15 disjoint", R1, "Jul", null, R1, List.of(2L), "", List.of()),

        delete("a stored null in a delete", R1_TO_NULL, "Mar", "Jun",
            r1("Jan", "Mar", "Berlin") + "," + r1("Jun", null, "Berlin"), List.of(7L, 13L),
            affected(2, "Jan", null, "Mar", "Jun", "leading 7 Jan Mar", "trailing 13 Jun null"),
            List.of("insert 7", "insert 13", "delete 2")));
  }

  private static JsonSplitExample update(final String number, final String before, final @Nullable String from,
      final @Nullable String to, final String city, final String after, final List<Long> keys, final String records,
      final List<String> diff) {
    return new JsonSplitExample(number, before, new long[] {2}, from, to, city, after, keys, records, diff);
  }

  private static JsonSplitExample delete(final String number, final String before, final @Nullable String from,
      final @Nullable String to, final String after, final List<Long> keys, final String records,
      final List<String> diff) {
    return new JsonSplitExample(number, before, new long[] {2}, from, to, null, after, keys, records, diff);
  }

  private static String r1(final String from, final @Nullable String to, final String city) {
    return "{'id':'r1','validFrom':'" + from + "','validTo':" + text(to) + ",'city':'" + city + "'}";
  }

  private static String text(final @Nullable String bound) {
    return bound == null || bound.equals("null")
        ? "null"
        : "'" + bound + "'";
  }

  /** @param pieces each as role, node key, start and end */
  private static String affected(final long nodeKey, final @Nullable String from, final @Nullable String to,
      final @Nullable String portionFrom, final @Nullable String portionTo, final String... pieces) {
    final StringBuilder json = new StringBuilder("{'nodeKey':" + nodeKey + ",'from':" + text(from) + ",'to':" + text(to)
        + ",'portion':{'from':" + text(portionFrom) + ",'to':" + text(portionTo) + "},'pieces':[");
    for (final String piece : pieces) {
      final String[] parts = piece.split(" ");
      json.append("{'role':'")
          .append(parts[0])
          .append("','nodeKey':")
          .append(parts[1])
          .append(",'from':")
          .append(text(parts[2]))
          .append(",'to':")
          .append(text(parts[3]))
          .append("},");
    }
    if (pieces.length > 0) {
      json.setLength(json.length() - 1);
    }
    return json.append("]}").toString();
  }

  /** The month names of the chapter as instants, and ' as ". */
  static String expand(final String text) {
    String json = text.replace('\'', '"');
    final String[] months = {"Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep"};
    for (int month = 0; month < months.length; month++) {
      json = json.replace("\"" + months[month] + "\"", "\"" + instant(months[month]) + "\"");
    }
    return json;
  }

  static @Nullable String instant(final @Nullable String month) {
    return month == null
        ? null
        : "2026-0" + ("JanFebMarAprMayJunJulAugSep".indexOf(month) / 3 + 1) + "-01T00:00:00Z";
  }

  static ValidTimeRange portion(final @Nullable String from, final @Nullable String to) {
    return ValidTimeRange.parse(instant(from), instant(to));
  }

  static ValidTimeSplitPatch setCity(final String city) {
    return ValidTimeSplitPatch.forJson("[{\"op\":\"replace\",\"path\":\"/city\",\"value\":\"" + city + "\"}]");
  }

  /** Runs the example on a writer whose resource holds {@link #before}. */
  ValidTimeSplitResult run(final JsonNodeTrx wtx) {
    return city == null
        ? ValidTimeSplit.delete(wtx, selected, 0, selected.length, portion(from, to))
        : ValidTimeSplit.update(wtx, selected, 0, selected.length, portion(from, to), setCity(city));
  }

  @Override
  public String toString() {
    return number;
  }
}
