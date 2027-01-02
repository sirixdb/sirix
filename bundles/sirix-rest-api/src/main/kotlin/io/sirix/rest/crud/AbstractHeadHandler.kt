package io.sirix.rest.crud

import io.netty.handler.codec.http.HttpResponseStatus
import io.sirix.access.DatabaseType
import io.sirix.access.Databases
import io.sirix.api.Database
import io.sirix.api.ResourceSession
import io.vertx.core.http.HttpHeaders
import io.vertx.ext.web.Route
import io.vertx.ext.web.RoutingContext
import io.vertx.kotlin.coroutines.coAwait
import java.nio.file.Path

/**
 * Answers HEAD with the status, `Content-Type` and `ETag` of the GET of the same request (REST-203,
 * REST-205), from the readers GET uses and in GET's order, so that a request with two faults gets the
 * same refusal. It serializes nothing and evaluates no query: what only that can find out is the one
 * difference.
 */
abstract class AbstractHeadHandler<T : ResourceSession<*, *>>(private val location: Path) {

    suspend fun handle(ctx: RoutingContext): Route {
        val databaseName = ctx.pathParam("database")
        val resource = ctx.pathParam("resource")

        if (databaseName == null || resource == null) {
            throw IllegalStateException("Database name and resource name must be given.")
        }

        PathValidation.validatePathParam(databaseName, "database")
        PathValidation.validatePathParam(resource, "resource")
        requireQuerySwitches(ctx, null, "prettyPrint")

        // ordered = false, as for GET: a read does not wait for the other blocking work of the server.
        ctx.vertx().executeBlocking({ head(databaseName, ctx, resource) }, false).coAwait()

        return ctx.currentRoute()!!
    }

    private fun head(databaseName: String, ctx: RoutingContext, resource: String) {
        // REST-203: same nodeId contract as GET. Parse before any I/O; a malformed value is a 400.
        val nodeId: Long? = ctx.queryParam("nodeId").getOrNull(0)?.let { requireLongParam("nodeId", it) }

        val isQuery = !ctx.queryParam("query").getOrNull(0).isNullOrEmpty()
        val snapshot = if (isQuery) {
            IfMatchHeader.of(ctx.request())
            snapshotOf(ctx, null)
        } else {
            null
        }
        val databasePath = location.resolve(databaseName)
        snapshot?.requireRecordedDatabaseExists(databaseName, Databases.existsDatabase(databasePath))

        openDatabaseOrRefuse(databasePath, format, HttpResponseStatus.NOT_ACCEPTABLE) { openDatabase(databasePath) }.use { database ->
            snapshot?.requireRecordedResourcesExist(database)
            // Closing the database closes the session.
            val manager = database.beginSessionOrNotFound(resource)
            if (isQuery) {
                requireQueryContext(ctx, manager, snapshot, nodeId)
                // REST-205: a query result carries no token.
                ctx.response().putHeader(HttpHeaders.CONTENT_TYPE, contentType)
            } else {
                val revisions = Revisions.toSerialize(ctx, manager)
                if (nodeId != null) {
                    requireNodeInEveryRevision(manager, revisions, nodeId)
                }
                requireServableBody(ctx, manager, revisions, nodeId)
                requireReadable(manager, revisions)
                putReadHeaders(ctx, contentType, manager, revisions)
            }
        }

        ctx.response().end()
    }

    /** Refuses what GET refuses before it evaluates the query, whose text is not read here. */
    private fun requireQueryContext(ctx: RoutingContext, manager: T, snapshot: QuerySnapshot?, nodeId: Long?) {
        val selected = Revisions.ofQueryContext(ctx, manager)
        val context = if (snapshot != null && isContextRevisionImplicit(ctx)) {
            intArrayOf(snapshot.revisionFor(manager))
        } else {
            selected
        }
        queryCommitTimestamp(ctx, null)
        if (nodeId != null) {
            requireNodeInEveryRevision(manager, context, nodeId)
        } else {
            requireReadable(manager, context)
        }
    }

    /** The media type GET serves the resource in. */
    protected abstract val contentType: String

    /** The format this handler reads. */
    protected abstract val format: DatabaseType

    abstract fun openDatabase(dbFile: Path): Database<T>

    /**
     * Refuses a parameter that shapes the body and that GET would refuse, with the reader GET uses.
     *
     * @throws IllegalArgumentException (400) naming the parameter
     */
    protected abstract fun requireServableBody(ctx: RoutingContext, manager: T, revisions: IntArray, nodeId: Long?)
}
