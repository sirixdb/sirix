package io.sirix.query;

import io.brackit.query.jdm.DocumentException;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.api.Database;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceCreation;
import io.sirix.api.ResourceSession;
import io.sirix.exception.CommitOutcomeUnknownException;
import io.sirix.exception.SirixIOException;
import io.sirix.io.StorageType;

import java.util.List;
import java.util.function.Consumer;
import java.util.function.Function;

/**
 * Adds the resources of one store or load to an existing database, all complete or none, and writes
 * into a resource that exists in one transaction ({@code spec: TXN-406}).
 */
public final class ResourceAdditions {

  private ResourceAdditions() {
    throw new AssertionError("No instances");
  }

  /**
   * Publishes what {@code write} stages and fills, or removes it if that fails.
   *
   * @param database the database the resources are added to
   * @param write stages the resources and writes their content
   * @return the names of the new resources, in the order in which they were staged
   */
  public static List<String> publish(final Database<?> database, final Consumer<ResourceCreation> write) {
    try (ResourceCreation creation = database.beginResourceCreation()) {
      write.accept(creation);
      return creation.publish();
    } catch (final RuntimeException failure) {
      final CommitOutcomeUnknownException unknown = CommitOutcomeUnknownException.findIn(failure);
      if (unknown == null) {
        throw failure;
      }
      // Whether that commit is durable does not matter any more: what it wrote is removed (TXN-705).
      final SirixIOException nothingStored = new SirixIOException(
          "Nothing was stored in database '" + database.getName() + "': the content could not be made durable.",
          unknown.getCause());
      nothingStored.addSuppressed(failure);
      throw nothingStored;
    }
  }

  /**
   * Creates the resource of a store that names it. The caller holds that name and has found it free.
   *
   * @param creation the store the resource belongs to
   * @param resourceName the name the resource gets
   * @param settings the settings of the resource for the name it is given
   * @return the name to write the content under
   * @throws DocumentException if the name is taken after all
   */
  public static String stage(final ResourceCreation creation, final String resourceName,
      final Function<String, ResourceConfiguration> settings) {
    final String internal = creation.stage(resourceName, settings);
    if (internal == null) {
      throw new DocumentException("The resource '%s' exists already", resourceName);
    }
    return internal;
  }

  /**
   * Writes one more resource of a store that names none: {@code resource<n>} for the first free
   * {@code n}. A name that somebody holds is passed over, so stores that run at the same time do not
   * wait for each other.
   *
   * @param creation the store the resource belongs to
   * @param databaseName the name of the database, as the authorization knows it
   * @param first the first number to try
   * @param settings the settings of the resource for the name it is given
   * @param write writes the content of the resource it is given the name of
   * @return the number after the one that was used
   */
  public static int addUnderFreeName(final ResourceCreation creation, final String databaseName, final int first,
      final Function<String, ResourceConfiguration> settings, final Consumer<String> write) {
    for (int number = first;; number++) {
      final String candidate = "resource" + number;
      MutationAuthorization.requireStore(databaseName, candidate, false);
      final String internal = creation.stageIfFree(candidate, settings);
      if (internal != null) {
        write.accept(internal);
        return number + 1;
      }
    }
  }

  /**
   * Whether an import can write its pages to the data file while it reads, without publishing a
   * revision ({@code spec: TXN-701}).
   *
   * @param storage where the resource is stored
   * @return {@code true} for the backends that have such epochs
   */
  public static boolean hasStorageEpochs(final StorageType storage) {
    return storage == StorageType.FILE_CHANNEL || storage == StorageType.MEMORY_MAPPED;
  }

  /**
   * Begins the one transaction that writes a content into a resource that exists. It publishes nothing
   * before its commit, and the pages it holds in memory do not grow with the content where the storage
   * of the resource has epochs (TXN-406, clauses 3 and 10).
   *
   * @param session the resource
   * @param nodesPerEpoch the store's limit for an automatic commit, which ends an epoch here
   * @return the transaction
   */
  public static <W extends NodeTrx & NodeCursor> W beginUpdate(final ResourceSession<?, W> session,
      final int nodesPerEpoch) {
    return hasStorageEpochs(session.getResourceConfig().getStorageType())
        ? session.beginNodeTrx(nodesPerEpoch, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH)
        : session.beginNodeTrx();
  }
}
