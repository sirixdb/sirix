package io.sirix.api;

import io.sirix.access.ResourceConfiguration;
import io.sirix.exception.SirixIOException;
import io.sirix.exception.SirixUsageException;
import org.jspecify.annotations.Nullable;

import java.util.List;
import java.util.function.Function;

/**
 * New resources that appear together and complete, or not at all (TXN-407).
 *
 * <p>
 * Each resource is written under an internal name and gets its own when {@link #publish()}
 * succeeds. Use the handle in a try-with-resources block, so {@link #close()} removes what was not
 * published:
 * </p>
 *
 * <pre>
 * try (var creation = database.beginResourceCreation()) {
 *   String internal = creation.stage("orders", name -&gt; ResourceConfiguration.newBuilder(name).build());
 *   writeContentInto(internal);
 *   creation.publish();
 * }
 * </pre>
 *
 * <p>
 * The handle keeps the names it will publish from everybody else until it is closed: whoever wants
 * to create, replace or remove a resource of such a name waits. It is confined to the thread that
 * opened it.
 * </p>
 *
 * @author Johannes Lichtenberger
 */
public interface ResourceCreation extends AutoCloseable {

  /**
   * Create an empty resource that will be named {@code resourceName}. Waits for an operation that
   * holds that name.
   *
   * @param resourceName the name the resource gets when it is published
   * @param settings the settings of the resource for the name it is given, which is the internal one
   * @return the name to write the content under, or {@code null} if {@code resourceName} is taken. An
   *         {@code IN_MEMORY} resource cannot be renamed: it is written under its own name
   * @throws SirixUsageException if the name is reserved
   * @throws SirixIOException if the resource cannot be created
   */
  @Nullable
  String stage(String resourceName, Function<String, ResourceConfiguration> settings);

  /**
   * As {@link #stage}, for a caller that can use another name: a name that somebody holds counts as
   * taken, and is not waited for.
   *
   * @param resourceName the name the resource gets when it is published
   * @param settings the settings of the resource for the name it is given
   * @return the name to write the content under, or {@code null} if {@code resourceName} is taken or
   *         held
   */
  @Nullable
  String stageIfFree(String resourceName, Function<String, ResourceConfiguration> settings);

  /**
   * Give every staged resource its name, all or none. Sessions of the staged resources are closed.
   *
   * @return the names of the resources, in the order in which they were staged
   * @throws SirixUsageException if the handle was already published or closed
   * @throws SirixIOException if the resources cannot be published; none of them is visible then
   */
  List<String> publish();

  /** Remove what was staged and not published, and give the names free. */
  @Override
  void close();
}
