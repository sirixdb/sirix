package io.sirix.rest.crud

import io.sirix.access.ResourceAccessScope
import io.sirix.access.ResourceConfiguration
import io.sirix.api.NodeTrx
import io.sirix.api.ResourceSession
import io.sirix.api.json.JsonResourceSession
import io.sirix.query.RevisionConflictException
import io.sirix.query.WriterRelease
import io.sirix.query.json.JsonDBStore
import io.sirix.query.node.XmlDBStore

/**
 * A resource an attempt asked to write to. The route holds a session of its own for the resource its
 * path names, and a writer belongs to one session, so [ofRoute] tells which of the two to ask.
 */
internal class WrittenResource(
    val settings: ResourceConfiguration,
    val isJson: Boolean,
    val ofRoute: Boolean
) {
    fun isSame(other: WrittenResource): Boolean =
        settings.resource == other.settings.resource && ofRoute == other.ofRoute

    companion object {
        fun of(session: ResourceSession<*, *>, route: Boolean): WrittenResource =
            WrittenResource(session.resourceConfig, session is JsonResourceSession, route)
    }
}

/** One evaluation of the query of a request (REST-228). */
internal class QueryAttempt(
    /** What the earlier attempts asked to write to, in the last attempt; empty in the others. */
    val writersToTake: List<WrittenResource>
) {
    /** What this evaluation was allowed to write and has changed; `null` until it begins. */
    var policy: QueryWritePolicy? = null
}

/**
 * REST-228: evaluates a query again when another writer has committed to what it wanted to change
 * (QRY-811), as long as the request itself has committed, created and removed nothing.
 *
 * The last attempt gets the resources the earlier ones wrote to, and takes their writers before it
 * evaluates ([WritersTaken]): nobody can commit to them meanwhile, so the request cannot starve.
 *
 * @param evaluate evaluates the query once and closes everything it opened, whether it fails or not
 */
internal suspend fun <V> evaluateUntilApplied(evaluate: suspend (QueryAttempt) -> V): V {
    var written: List<WrittenResource> = emptyList()
    for (number in 1 until QUERY_ATTEMPTS) {
        val attempt = QueryAttempt(emptyList())
        try {
            return evaluate(attempt)
        } catch (failure: Throwable) {
            val policy = attempt.policy
            if (policy == null || policy.hasChangedSomething || revisionConflictIn(failure) == null) throw failure
            written = written + policy.written().filter { new -> written.none(new::isSame) }
        }
    }
    return evaluate(QueryAttempt(written))
}

/** Two evaluations without a writer held, and a last one that holds them. */
internal const val QUERY_ATTEMPTS = 3

/** The refused change behind [failure], however the engine or a nested evaluation wrapped it. */
internal fun revisionConflictIn(failure: Throwable?): RevisionConflictException? =
    generateSequence(failure) { it.cause }.filterIsInstance<RevisionConflictException>().firstOrNull()

/**
 * The writers an attempt holds from before its evaluation. They are taken in the order of the resource
 * directories, which is the same for all requests, so two last attempts do not wait for each other.
 */
internal class WritersTaken(
    private val jsonStore: JsonDBStore,
    private val xmlStore: XmlDBStore,
    private val route: ResourceSession<*, *>?
) : AutoCloseable {
    private val writers = ArrayList<NodeTrx>()

    /** Each writer is asked for and admitted under [policy], as one the query takes itself. */
    fun take(policy: QueryWritePolicy, resources: List<WrittenResource>) {
        ResourceAccessScope.where(policy).run {
            resources.sortedBy { it.settings.resource.toString() }.forEach { resource ->
                sessionOf(resource)?.let { writers.add(it.beginNodeTrx() as NodeTrx) }
            }
        }
    }

    /** `null` for a resource that has been removed since: the evaluation finds out and says so. */
    private fun sessionOf(resource: WrittenResource): ResourceSession<*, *>? {
        if (resource.ofRoute) return route
        val name = resource.settings.name
        val databaseName = resource.settings.resource.parent.parent.fileName.toString()
        val database =
            if (resource.isJson) jsonStore.lookup(databaseName)?.getDatabase()
            else xmlStore.lookup(databaseName)?.getDatabase()
        return if (database != null && database.existsResource(name)) database.beginResourceSession(name) else null
    }

    /** Gives back what the query did not use; what it committed is closed already. */
    override fun close() {
        if (writers.isEmpty()) return
        val unused = IllegalStateException("A writer that was taken for a query was not used")
        writers.filterNot { it.isClosed }.forEach { WriterRelease.rollbackAndClose(it, unused) }
        // The compile chain closes the stores; it does not exist if the evaluation never began.
        jsonStore.close()
        xmlStore.close()
    }
}
