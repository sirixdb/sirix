package io.sirix.rest.crud;

import io.brackit.query.Query;
import io.sirix.access.trx.page.NodeStorageEngineReader;
import io.sirix.index.IndexType;
import io.sirix.index.path.summary.PathNode;
import io.sirix.index.path.summary.PathSummaryReader;
import io.sirix.node.NodeKind;
import net.bytebuddy.agent.ByteBuddyAgent;
import net.bytebuddy.agent.builder.AgentBuilder;
import net.bytebuddy.agent.builder.ResettableClassFileTransformer;
import net.bytebuddy.asm.Advice;
import org.jspecify.annotations.Nullable;

import java.lang.instrument.Instrumentation;
import java.util.concurrent.atomic.AtomicLong;

import static net.bytebuddy.matcher.ElementMatchers.is;
import static net.bytebuddy.matcher.ElementMatchers.named;
import static net.bytebuddy.matcher.ElementMatchers.namedOneOf;
import static net.bytebuddy.matcher.ElementMatchers.takesArguments;

/**
 * Test-only observation of the engine's record boundary during an isolated real HTTP request.
 * Advice executes on the request worker, regardless of which thread sent the request.
 */
public final class PathSummaryStorageProbe implements AutoCloseable {
  private static volatile @Nullable PathSummaryStorageProbe active;

  private final Instrumentation instrumentation;
  private final ResettableClassFileTransformer transformer;
  private final Observer observer;
  private final @Nullable RowObserver rowObserver;
  private volatile long unsupportedPathKey = -1;
  private volatile NodeKind unsupportedKind = NodeKind.TEXT;
  private final AtomicLong queryExecutions = new AtomicLong();
  private volatile boolean unsupportedKindObserved;

  public PathSummaryStorageProbe(Observer observer) {
    this(observer, null);
  }

  public PathSummaryStorageProbe(Observer observer, @Nullable RowObserver rowObserver) {
    if (active != null) {
      throw new IllegalStateException("The storage probe requires an isolated test");
    }
    this.observer = observer;
    this.rowObserver = rowObserver;
    instrumentation = ByteBuddyAgent.install();
    transformer =
        new AgentBuilder.Default().disableClassFormatChanges()
                                  .with(AgentBuilder.RedefinitionStrategy.RETRANSFORMATION)
                                  .type(is(NodeStorageEngineReader.class))
                                  .transform((builder, type, loader, module, domain) -> builder.visit(
                                      Advice.to(RecordAdvice.class)
                                            .on(named("getRecord").and(
                                                takesArguments(long.class, IndexType.class, int.class)))))
                                  .type(is(PathNode.class))
                                  .transform((builder, type, loader, module, domain) -> builder.visit(
                                      Advice.to(KindAdvice.class).on(named("getPathKind").and(takesArguments(0)))))
                                  .type(is(PathSummaryReader.class))
                                  .transform((builder, type, loader, module, domain) -> builder.visit(
                                      Advice.to(RowAdvice.class).on(named("moveTo").and(takesArguments(long.class)))))
                                  .type(is(Query.class))
                                  .transform((builder, type, loader, module, domain) -> builder.visit(
                                      Advice.to(QueryAdvice.class).on(namedOneOf("execute", "evaluate", "serialize"))))
                                  .installOn(instrumentation);
    active = this;
  }

  @Override
  public void close() {
    active = null;
    if (!transformer.reset(instrumentation, AgentBuilder.RedefinitionStrategy.RETRANSFORMATION)) {
      throw new IllegalStateException("Could not remove the storage probe");
    }
  }

  @FunctionalInterface
  public interface Observer {
    void visit(int revision, long recordKey, IndexType indexType);
  }

  /** Fires on each cursor move to a stored path node once the path summary is open. */
  @FunctionalInterface
  public interface RowObserver {
    void row(int revision, long nodeKey);
  }

  // Inlined advice runs in the engine class. It calls a public bridge in the test class.
  public static void record(int revision, long recordKey, IndexType indexType) {
    final var probe = active;
    if (probe != null) {
      probe.observer.visit(revision, recordKey, indexType);
    }
  }

  public static void row(PathSummaryReader reader, long nodeKey) {
    final var probe = active;
    if (probe != null && probe.rowObserver != null) {
      probe.rowObserver.row(reader.getRevisionNumber(), nodeKey);
    }
  }

  public static boolean unsupported(long nodeKey) {
    final var probe = active;
    if (probe == null || nodeKey <= 0 || nodeKey != probe.unsupportedPathKey) {
      return false;
    }
    probe.unsupportedKindObserved = true;
    return true;
  }

  public void injectUnsupportedKind(long nodeKey) {
    injectUnsupportedKind(nodeKey, NodeKind.TEXT);
  }

  public void injectUnsupportedKind(long nodeKey, NodeKind kind) {
    unsupportedKind = kind;
    unsupportedPathKey = nodeKey;
  }

  /** The kind to report for {@code nodeKey}: the injected one, or the {@code stored} one. */
  public static NodeKind kindOf(long nodeKey, NodeKind stored) {
    final var probe = active;
    return probe != null && unsupported(nodeKey)
        ? probe.unsupportedKind
        : stored;
  }

  public boolean unsupportedKindObserved() {
    return unsupportedKindObserved;
  }

  public static void queryExecuted() {
    final var probe = active;
    if (probe != null) {
      probe.queryExecutions.incrementAndGet();
    }
  }

  public long queryExecutions() {
    return queryExecutions.get();
  }

  public static class QueryAdvice {
    @Advice.OnMethodEnter
    public static void beforeExecute() {
      queryExecuted();
    }
  }

  public static class RecordAdvice {
    @Advice.OnMethodEnter
    public static void beforeRead(@Advice.This NodeStorageEngineReader reader, @Advice.Argument(0) long recordKey,
        @Advice.Argument(1) IndexType indexType) {
      record(reader.getRevisionNumber(), recordKey, indexType);
    }
  }

  public static class RowAdvice {
    @Advice.OnMethodEnter
    public static void beforeMove(@Advice.This PathSummaryReader reader, @Advice.FieldValue("init") boolean init,
        @Advice.Argument(0) long nodeKey) {
      if (!init && nodeKey > 0) {
        row(reader, nodeKey);
      }
    }
  }

  public static class KindAdvice {
    @Advice.OnMethodExit
    public static void afterKind(@Advice.This PathNode node, @Advice.Return(readOnly = false) NodeKind kind) {
      kind = kindOf(node.getNodeKey(), kind);
    }
  }
}
