package io.sirix.service.json.serialize;

import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import io.sirix.api.json.JsonNodeReadOnlyTrx;

import java.io.ByteArrayOutputStream;
import java.io.OutputStream;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.BooleanSupplier;

/**
 * Test-only binding to the public core boundary of the diff-annotated read: the serializer, its
 * work observer, the composed commit diffs and the cancellation exception. The boundary types are
 * resolved by name so that these cases compile against a build without them; a case that runs
 * without the boundary fails and says which type is missing, as the REST observation binding does.
 *
 * <p>
 * Nothing here interprets the response. The cases read the serialized bytes and observer reports.
 * Successful public cursor calls supply an independent floor, not an exact positioning count;
 * REST-309's gap note records the resulting evidence limits.
 */
final class CoreDiffRead {
  private static final String PACKAGE = "io.sirix.service.json.serialize.";

  private static final Class<?> SERIALIZER = find("DiffReadSerializer");
  private static final Class<?> CANDIDATES = find("DiffReadCandidates");
  private static final Class<?> WORK = find("DiffReadWork");
  private static final Class<?> OBSERVER = find("DiffReadWork$Observer");
  private static final Class<?> PURPOSE = find("DiffReadWork$Purpose");
  private static final Class<?> CANCELLED = find("DiffReadCancelledException");

  /** The disjoint purposes of REST-309: every positioning belongs to exactly one of them. */
  enum Purpose {
    CLASSIFICATION, CHILD_COUNT_RECOVERY, SIBLING_ORDER, SIZING, SERIALIZATION
  }

  private CoreDiffRead() {
    throw new AssertionError("no instances");
  }

  private static Class<?> find(final String name) {
    try {
      return Class.forName(PACKAGE + name);
    } catch (final ClassNotFoundException absent) {
      return null;
    }
  }

  private static Class<?> required(final Class<?> type, final String name) {
    if (type == null) {
      throw new IllegalStateException("REST-302 to REST-310 need " + PACKAGE + name
          + ": an enabled core conformance case has no boundary to measure");
    }
    return type;
  }

  static boolean available() {
    return SERIALIZER != null && CANDIDATES != null && WORK != null && OBSERVER != null && PURPOSE != null
        && CANCELLED != null;
  }

  static boolean isCancellation(final Throwable thrown) {
    return CANCELLED != null && CANCELLED.isInstance(thrown);
  }

  /** The arguments of one call. Keys are inclusive and side-qualified (REST-307). */
  static final class Request {
    private long nodeId;
    private boolean oldSide;
    private long first = -1;
    private boolean firstOld;
    private long last = -1;
    private boolean lastOld;
    private long maxLevel = Long.MAX_VALUE;
    private int budget = 5000;
    private int runMin = 8;
    private boolean pretty;
    private long cancelAfterReads = -1;
    private List<JsonArray> steps;

    Request scope(final long key, final boolean old) {
      nodeId = key;
      oldSide = old;
      return this;
    }

    Request range(final long firstKey, final boolean firstKeyOld, final long lastKey, final boolean lastKeyOld) {
      first = firstKey;
      firstOld = firstKeyOld;
      last = lastKey;
      lastOld = lastKeyOld;
      return this;
    }

    Request maxLevel(final long level) {
      maxLevel = level;
      return this;
    }

    Request budget(final int changeBudget) {
      budget = changeBudget;
      return this;
    }

    Request runMin(final int minimum) {
      runMin = minimum;
      return this;
    }

    Request pretty() {
      pretty = true;
      return this;
    }

    /** Composed per-commit {@code diffs} arrays in revision order; absent means computed. */
    Request steps(final List<JsonArray> operations) {
      steps = operations;
      return this;
    }

    /** Report the connection as closed once this many record reads have been observed. */
    Request cancelAfter(final long reads) {
      cancelAfterReads = reads;
      return this;
    }

    Request copy() {
      final Request copy = new Request().scope(nodeId, oldSide)
                                        .range(first, firstOld, last, lastOld)
                                        .maxLevel(maxLevel)
                                        .budget(budget)
                                        .runMin(runMin)
                                        .cancelAfter(cancelAfterReads)
                                        .steps(steps);
      if (pretty) {
        copy.pretty();
      }
      return copy;
    }
  }

  record Observed(Map<Purpose, Map<Long, Long>> byPurpose,
      Map<Integer, Map<Purpose, Map<Long, Long>>> byRevisionAndPurpose, Map<Long, Long> positions, long unattributed,
      List<Integer> absentOperations, int comparisons, long successfulCalls) {
    long reads() {
      long total = 0;
      for (final long count : positions.values()) {
        total += count;
      }
      return total;
    }

    Map<Long, Long> of(final Purpose purpose) {
      return byPurpose.getOrDefault(purpose, Collections.emptyMap());
    }

    /** What one purpose positioned on one revision's side, by key. */
    Map<Long, Long> of(final int revision, final Purpose purpose) {
      return byRevisionAndPurpose.getOrDefault(revision, Collections.emptyMap())
                                 .getOrDefault(purpose, Collections.emptyMap());
    }

    /** How many positionings of one purpose fell on these keys of one revision's side. */
    long positionsOn(final int revision, final Purpose purpose, final Collection<Long> keys) {
      long total = 0;
      for (final Map.Entry<Long, Long> entry : of(revision, purpose).entrySet()) {
        if (keys.contains(entry.getKey())) {
          total += entry.getValue();
        }
      }
      return total;
    }

    /**
     * Whether some purpose other than child-count recovery positioned every one of these keys on
     * one revision's side, which is how a test sees that side's whole length already obtained.
     */
    boolean lengthObtainedWithoutRecovery(final int revision, final Collection<Long> keys) {
      final Map<Purpose, Map<Long, Long>> side =
          byRevisionAndPurpose.getOrDefault(revision, Collections.emptyMap());
      for (final long key : keys) {
        boolean positioned = false;
        for (final Map.Entry<Purpose, Map<Long, Long>> purpose : side.entrySet()) {
          if (purpose.getKey() != Purpose.CHILD_COUNT_RECOVERY && purpose.getValue().containsKey(key)) {
            positioned = true;
            break;
          }
        }
        if (!positioned) {
          return false;
        }
      }
      return true;
    }

    long positionsOn(final Collection<Long> keys) {
      long total = 0;
      for (final Map.Entry<Long, Long> entry : positions.entrySet()) {
        if (keys.contains(entry.getKey())) {
          total += entry.getValue();
        }
      }
      return total;
    }

    boolean touches(final Collection<Long> keys) {
      return positionsOn(keys) > 0;
    }
  }

  /** The response body and the work of one call. */
  record Response(String body, Observed work) {
    JsonObject json() {
      return JsonParser.parseString(body).getAsJsonObject();
    }
  }

  /** One call that may have been cancelled: the bytes written so far, the work, and the throw. */
  record Attempt(Response response, RuntimeException thrown) {
  }

  private static final class Recorder implements InvocationHandler {
    private final Map<Purpose, Map<Long, Long>> byPurpose = new EnumMap<>(Purpose.class);
    private final Map<Integer, Map<Purpose, Map<Long, Long>>> byRevisionAndPurpose = new LinkedHashMap<>();
    private final Map<Long, Long> positions = new LinkedHashMap<>();
    private final List<Integer> absent = new ArrayList<>();
    private long unattributed;
    private long reads;
    private int comparisons;

    @Override
    public Object invoke(final Object proxy, final Method method, final Object[] arguments) {
      final String name = method.getName();
      if ("recordRead".equals(name)) {
        final long key = (Long) arguments[0];
        reads++;
        positions.merge(key, 1L, Long::sum);
        if (arguments.length < 2 || arguments[1] == null) {
          unattributed++;
        } else {
          final Purpose purpose = Purpose.valueOf(((Enum<?>) arguments[1]).name());
          byPurpose.computeIfAbsent(purpose, ignored -> new LinkedHashMap<>()).merge(key, 1L, Long::sum);
          if (arguments.length > 2 && arguments[2] != null) {
            byRevisionAndPurpose.computeIfAbsent((Integer) arguments[2], ignored -> new EnumMap<>(Purpose.class))
                                .computeIfAbsent(purpose, ignored -> new LinkedHashMap<>())
                                .merge(key, 1L, Long::sum);
          }
        }
        return null;
      }
      if ("comparisonStarted".equals(name)) {
        comparisons++;
        return null;
      }
      if ("absentOperation".equals(name)) {
        absent.add((Integer) arguments[0]);
        return null;
      }
      if ("hashCode".equals(name)) {
        return System.identityHashCode(proxy);
      }
      if ("equals".equals(name)) {
        return proxy == arguments[0];
      }
      if ("toString".equals(name)) {
        return "core-diff-read-observer";
      }
      return null;
    }

    Observed observed(final CursorCalls calls) {
      final Map<Purpose, Map<Long, Long>> copy = new EnumMap<>(Purpose.class);
      byPurpose.forEach((purpose, counts) -> copy.put(purpose, Map.copyOf(counts)));
      final Map<Integer, Map<Purpose, Map<Long, Long>>> sides = new LinkedHashMap<>();
      byRevisionAndPurpose.forEach((revision, counts) -> {
        final Map<Purpose, Map<Long, Long>> side = new EnumMap<>(Purpose.class);
        counts.forEach((purpose, keys) -> side.put(purpose, Map.copyOf(keys)));
        sides.put(revision, Collections.unmodifiableMap(side));
      });
      return new Observed(Collections.unmodifiableMap(copy), Collections.unmodifiableMap(sides), Map.copyOf(positions),
          unattributed, List.copyOf(absent), comparisons, calls.total());
    }
  }

  static final class CursorCalls {
    private long successful;

    long total() {
      return successful;
    }

    JsonNodeReadOnlyTrx wrap(final JsonNodeReadOnlyTrx reader) {
      return (JsonNodeReadOnlyTrx) Proxy.newProxyInstance(JsonNodeReadOnlyTrx.class.getClassLoader(),
          new Class<?>[] {JsonNodeReadOnlyTrx.class}, (proxy, method, arguments) -> {
            final Object result;
            try {
              result = method.invoke(reader, arguments);
            } catch (final InvocationTargetException invoked) {
              throw invoked.getCause();
            }
            if (method.getName().startsWith("moveTo") && Boolean.TRUE.equals(result)) {
              successful++;
            }
            return result;
          });
    }
  }

  static Response serialize(final JsonNodeReadOnlyTrx oldReader, final JsonNodeReadOnlyTrx newReader,
      final String database, final String resource, final Request request) {
    final Attempt attempt = attempt(oldReader, newReader, database, resource, request);
    if (attempt.thrown() != null) {
      throw attempt.thrown();
    }
    return attempt.response();
  }

  static Attempt attempt(final JsonNodeReadOnlyTrx oldReader, final JsonNodeReadOnlyTrx newReader,
      final String database, final String resource, final Request request) {
    required(SERIALIZER, "DiffReadSerializer");
    final Class<?> work = required(WORK, "DiffReadWork");
    final Class<?> observerType = required(OBSERVER, "DiffReadWork$Observer");
    final Recorder recorder = new Recorder();
    final Object observer =
        Proxy.newProxyInstance(observerType.getClassLoader(), new Class<?>[] {observerType}, recorder);
    final CursorCalls cursorCalls = new CursorCalls();
    final JsonNodeReadOnlyTrx countedOld = cursorCalls.wrap(oldReader);
    final JsonNodeReadOnlyTrx countedNew = cursorCalls.wrap(newReader);
    final long limit = request.cancelAfterReads;
    final BooleanSupplier cancelled = limit < 0
        ? () -> false
        : () -> recorder.reads >= limit;
    final ByteArrayOutputStream output = new ByteArrayOutputStream();
    RuntimeException thrown = null;
    try {
      final Object counters = work.getConstructor(BooleanSupplier.class, observerType).newInstance(cancelled, observer);
      final Class<?>[] types = {JsonNodeReadOnlyTrx.class, JsonNodeReadOnlyTrx.class, String.class, String.class,
          long.class, boolean.class, long.class, boolean.class, long.class, boolean.class, long.class, int.class,
          int.class, boolean.class, OutputStream.class, work};
      final Object[] arguments = {countedOld, countedNew, database, resource, request.nodeId, request.oldSide,
          request.first, request.firstOld, request.last, request.lastOld, request.maxLevel, request.budget,
          request.runMin, request.pretty, output, counters};
      final Object serializer;
      if (request.steps == null) {
        serializer = SERIALIZER.getConstructor(types).newInstance(arguments);
      } else {
        final Class<?> candidatesType = required(CANDIDATES, "DiffReadCandidates");
        final Object candidates = candidatesType.getConstructor().newInstance();
        final Method addStep = candidatesType.getMethod("addStep", JsonArray.class, work);
        for (final JsonArray step : request.steps) {
          addStep.invoke(candidates, step, counters);
        }
        final Class<?>[] extended = Arrays.copyOf(types, types.length + 1);
        extended[types.length] = candidatesType;
        final Object[] all = Arrays.copyOf(arguments, arguments.length + 1);
        all[arguments.length] = candidates;
        serializer = SERIALIZER.getConstructor(extended).newInstance(all);
      }
      SERIALIZER.getMethod("serialize").invoke(serializer);
    } catch (final InvocationTargetException invoked) {
      thrown = rethrow(invoked.getCause());
    } catch (final ReflectiveOperationException broken) {
      thrown = new IllegalStateException("the core diff-read boundary does not match its contract", broken);
    }
    return new Attempt(new Response(output.toString(StandardCharsets.UTF_8), recorder.observed(cursorCalls)), thrown);
  }

  private static RuntimeException rethrow(final Throwable cause) {
    if (cause instanceof RuntimeException runtime) {
      return runtime;
    }
    if (cause instanceof Error error) {
      throw error;
    }
    return new IllegalStateException(cause);
  }
}
