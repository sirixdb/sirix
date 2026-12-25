package io.sirix.access.trx.node;

import io.sirix.index.ChangeListener;
import io.sirix.node.interfaces.immutable.ImmutableNode;
import org.jspecify.annotations.Nullable;

import java.lang.reflect.Field;
import java.util.function.Consumer;

/** Lets a test of another package stop a commit between its stages. */
public final class CommitStageTestSupport {
  private CommitStageTestSupport() {}

  /** Runs {@code hook} at every stage of a pipelined commit; {@code null} removes it. */
  public static void onPipelinedStage(final @Nullable Consumer<String> hook) {
    AbstractNodeTrxImpl.asyncCommitTestHook = hook;
  }

  /**
   * Runs {@code action} when a commit of a resource without indexes applies its index maintenance.
   */
  public static void onIndexMaintenance(final IndexController<?, ?> controller, final Runnable action) {
    try {
      final Field listeners = AbstractIndexController.class.getDeclaredField("listenerSnapshot");
      listeners.setAccessible(true);
      listeners.set(controller, new ChangeListener[] {new ChangeListener() {
        @Override
        public void listen(final IndexController.ChangeType type, final ImmutableNode node, final long pathNodeKey) {
          // The commit's maintenance is what the test stops, not the changes that lead to it.
        }

        @Override
        public void beforeCommit() {
          action.run();
        }
      }});
    } catch (final ReflectiveOperationException e) {
      throw new IllegalStateException("Cannot reach the listeners of an index controller", e);
    }
  }
}
