package io.sirix.rest.crud

import io.sirix.access.Databases
import io.sirix.api.Database
import io.sirix.api.ResourceSession
import io.vertx.core.http.HttpHeaders
import io.vertx.ext.web.Route
import io.vertx.ext.web.RoutingContext
import io.vertx.kotlin.coroutines.coAwait
import java.nio.file.Path

abstract class AbstractHeadHandler< T : ResourceSession<*, *>> (
        private val location: Path){
    suspend fun handle(ctx: RoutingContext): Route {
        val databaseName = ctx.pathParam("database")
        val resource = ctx.pathParam("resource")

        if (databaseName == null || resource == null) {
            throw IllegalStateException("Database name and resource name must be given.")
        }

        PathValidation.validatePathParam(databaseName, "database")
        PathValidation.validatePathParam(resource, "resource")

        require(ctx.queryParam("diffAgainst").isEmpty()) { "HEAD does not support diffAgainst" }
        DiffReadHandler.rejectWithoutDiff(ctx)
        ctx.vertx().executeBlocking<Unit> {
            head(databaseName, ctx, resource)
        }.coAwait()

        return ctx.currentRoute()!!
    }
    fun head(databaseName: String, ctx: RoutingContext, resource: String) {
        // REST-203: same nodeId contract as GET. Parse before any I/O; a malformed value is a 400.
        val nodeId: Long? = ctx.queryParam("nodeId").getOrNull(0)?.let { requireLongParam("nodeId", it) }

        // Check if database exists first
        val dbPath = location.resolve(databaseName)
        if (!Databases.existsDatabase(dbPath)) {
            ctx.response().setStatusCode(404).end()
            return
        }
        val database = openDatabase(location.resolve(databaseName))

        database.use {
            // Check if resource exists - return 404 if not
            if (!database.existsResource(resource)) {
                ctx.response().setStatusCode(404).end()
                return
            }

            val manager = database.beginResourceSession(resource)

            manager.use {
                eTagOf(ctx, manager, nodeId)?.let { ctx.response().putHeader(HttpHeaders.ETAG, it) }
            }
        }

        ctx.response().end()
    }

    /**
     * REST-205: the token the GET of the same request carries, or null where that GET carries none:
     * it serializes several revisions or evaluates a query. The revisions come from the reader GET
     * uses, and what it refuses is refused here. A `nodeId` selects no other token, but it must
     * exist in every revision selected, as for GET. A query is not evaluated.
     */
    private fun eTagOf(ctx: RoutingContext, manager: T, nodeId: Long?): String? {
        val isQuery = !ctx.queryParam("query").getOrNull(0).isNullOrEmpty()
        val revisions = if (isQuery) Revisions.ofQueryContext(ctx, manager) else Revisions.toSerialize(ctx, manager)
        if (nodeId != null) {
            requireNodeInEveryRevision(manager, revisions, nodeId)
        }
        return if (isQuery || revisions.size > 1) null else ConditionalToken.entityTag(manager.resourceConfig, revisions[0])
    }

    abstract fun openDatabase(dbFile: Path): Database<T>
}
