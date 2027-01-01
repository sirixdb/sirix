package io.sirix.rest.crud

import io.sirix.access.ResourceAccessScope
import io.sirix.access.ResourceConfiguration
import io.sirix.api.ResourceSession
import io.sirix.api.json.JsonResourceSession
import io.sirix.query.ResourceId
import io.sirix.query.RevisionConflictException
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

/** One evaluation of the query of a request (REST-231). */
internal class QueryAttempt(
    /** What the earlier attempts asked to write to, in the last attempt; empty in the others. */
    val writersToTake: List<WrittenResource>
) {
    /** What this evaluation was allowed to write and has changed; `null` until it begins. */
    var policy: QueryWritePolicy? = null
}

/**
 * REST-231: evaluates a query again when another writer has committed to what it wanted to change
 * (QRY-814), as long as the request itself has committed, created and removed nothing.
 *
 * The last attempt gets the resources the earlier ones wrote to, and takes their writers before it
 * evaluates ([takeWriters]): nobody can commit to them meanwhile, so the request cannot starve.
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
 * Takes the writers of [resources] for an attempt that holds them from before its evaluation, in the order
 * in which every query takes those of its updates (QRY-815), so nobody waits for an attempt that waits for
 * them. Each writer is asked for and admitted under [policy], as one the query takes itself.
 *
 * They belong to the sessions of the stores and of the route. Closing these, which the attempt does however
 * it ends, rolls back and gives back what the query did not commit.
 */
internal fun takeWriters(
    resources: List<WrittenResource>, policy: QueryWritePolicy, jsonStore: JsonDBStore, xmlStore: XmlDBStore,
    route: ResourceSession<*, *>?
): Unit = ResourceAccessScope.where(policy).run {
    for (resource in resources.sortedBy { ResourceId.of(it.settings) }) {
        (if (resource.ofRoute) route else sessionOf(resource, jsonStore, xmlStore))?.beginNodeTrx()
    }
}

/** `null` for a resource that has been removed since: the evaluation finds out and says so. */
private fun sessionOf(resource: WrittenResource, jsonStore: JsonDBStore, xmlStore: XmlDBStore): ResourceSession<*, *>? {
    val name = resource.settings.name
    val databaseName = resource.settings.resource.parent.parent.fileName.toString()
    val database =
        if (resource.isJson) jsonStore.lookup(databaseName)?.getDatabase()
        else xmlStore.lookup(databaseName)?.getDatabase()
    return if (database != null && database.existsResource(name)) database.beginResourceSession(name) else null
}
