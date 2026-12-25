package io.sirix.service.validtime;

import io.sirix.api.json.JsonNodeTrx;
import org.jspecify.annotations.Nullable;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;

/**
 * Random records and calls whose endpoints come from a pool of eight months, so that many are equal
 * or touch.
 */
final class RandomSplits {

  /** @param city the new city, or {@code null} for a delete */
  record Call(long[] nodeKeys, @Nullable Instant from, @Nullable Instant to, @Nullable String city) {

    ValidTimeSplitResult run(final JsonNodeTrx wtx, final long[] order) {
      final ValidTimeRange portion = portion();
      return city == null
          ? ValidTimeSplit.delete(wtx, order, 0, order.length, portion)
          : ValidTimeSplit.update(wtx, order, 0, order.length, portion, JsonSplitExample.setCity(city));
    }

    private ValidTimeRange portion() {
      if (from == null) {
        return to == null
            ? ValidTimeRange.unbounded()
            : ValidTimeRange.until(to);
      }
      return to == null
          ? ValidTimeRange.from(from)
          : ValidTimeRange.between(from, to);
    }

    boolean selects(final long nodeKey) {
      for (final long key : nodeKeys) {
        if (key == nodeKey) {
          return true;
        }
      }
      return false;
    }

    boolean covers(final Instant instant) {
      return IntervalOracle.covers(from, to, instant);
    }
  }

  private RandomSplits() {}

  /**
   * One record: a different {@code id} for each, a city, and its bounds stored, null or absent in any
   * place.
   */
  static String record(final Random random, final int id) {
    final int one = random.nextInt(8);
    final int two = one + 1 + random.nextInt(8 - one);
    final boolean isOpen = random.nextInt(3) == 0;
    final boolean isStartOpen = isOpen && random.nextBoolean();
    final List<String> members = new ArrayList<>(List.of("\"id\":" + id, "\"city\":\"Berlin\"", "\"Aa\":" + id % 3));
    bound(random, members, "validFrom", isStartOpen
        ? null
        : month(one));
    bound(random, members, "validTo", isOpen && !isStartOpen
        ? null
        : month(two));
    if (random.nextInt(3) == 0) {
      members.add("\"more\":{\"list\":[1,{\"city\":\"Berlin\"},[]],\"none\":null}");
    }
    return "{" + String.join(",", members) + "}";
  }

  private static void bound(final Random random, final List<String> members, final String name,
      final @Nullable Instant instant) {
    if (instant != null || random.nextBoolean()) {
      members.add(random.nextInt(members.size() + 1), "\"" + name + "\":" + (instant == null
          ? "null"
          : "\"" + instant + "\""));
    }
  }

  static String records(final Random random, final int count) {
    final List<String> records = new ArrayList<>(count);
    for (int id = 0; id < count; id++) {
      records.add(record(random, id));
    }
    return "[" + String.join(",", records) + "]";
  }

  /** A call for some of the records, in any order, some of them twice. */
  static Call call(final Random random, final List<StoredRow> rows, final int number) {
    final List<Long> selected = new ArrayList<>();
    for (final StoredRow row : rows) {
      for (int times = random.nextInt(3); times > 0; times--) {
        selected.add(row.nodeKey());
      }
    }
    Collections.shuffle(selected, random);
    final int one = random.nextInt(8);
    return new Call(selected.stream().mapToLong(Long::longValue).toArray(), random.nextInt(4) == 0
        ? null
        : month(one),
        random.nextInt(4) == 0
            ? null
            : month(one + 1 + random.nextInt(8 - one)),
        random.nextInt(4) == 0
            ? null
            : "city " + number);
  }

  static Instant month(final int number) {
    return Instant.parse("2026-0" + (number + 1) + "-01T00:00:00Z");
  }
}
