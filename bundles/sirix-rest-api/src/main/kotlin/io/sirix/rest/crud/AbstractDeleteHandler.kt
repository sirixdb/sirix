package io.sirix.rest.crud

import io.netty.handler.codec.http.HttpResponseStatus
import io.vertx.core.Context
import io.vertx.core.http.HttpHeaders
import io.vertx.ext.web.RoutingContext
import io.vertx.ext.web.handler.HttpException
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.kotlin.coroutines.dispatcher
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.withContext
import io.brackit.query.jdm.StructuredItemStore
import io.sirix.access.DatabaseType
import io.sirix.access.Databases
import io.sirix.access.ResourceAccessScope
import io.sirix.access.User
import io.sirix.api.Database
import io.vertx.ext.web.Route
import java.nio.file.Files
import java.nio.file.Path

abstract class AbstractDeleteHandler(protected val location: Path) {
    suspend fun handle(ctx: RoutingContext): Route {
        val databaseName: String? = ctx.pathParam("database") ?: ctx.get("databaseName")
        val resource: String? = ctx.pathParam("resource")
        // A nodeId narrows the delete to one subtree. A malformed one must never read as "absent",
        // which would widen the delete to the whole resource.
        val nodeId: Long? = requireSubtreeNodeId(ctx)

        if (databaseName != null) {
            PathValidation.validatePathParam(databaseName, "database")
        }
        if (resource != null) {
            PathValidation.validatePathParam(resource, "resource")
        }

        if (databaseName == null) {
            dropDatabasesOfType(ctx, getDatabaseType())
        } else {
            delete(databaseName, resource, nodeId, ctx)
        }

        return ctx.currentRoute()!!
    }

    protected suspend fun dropDatabasesOfType(ctx: RoutingContext, dbType: DatabaseType) {
        // Initialize queryResource context and store.
        val dbStore = createStore(ctx)

        ctx.vertx().executeBlocking {
            val databases = Files.list(location)

            databases.use {
                val targets = databases.filter { Files.isDirectory(it) && Databases.getDatabaseType(it) == dbType }
                    .toList()
                // Every database is judged before the first one is removed: the refusal of one of
                // them must leave all of them as they were.
                targets.forEach { requireNoStrictResource(it) }
                targets.forEach { dbStore.drop(it.fileName.toString()) }
            }
        }.coAwait()
    }

    abstract fun createStore(ctx: RoutingContext): StructuredItemStore

    protected suspend fun delete(databaseName: String, resPathName: String?, nodeId: Long?, ctx: RoutingContext) {
        val dbFile = location.resolve(databaseName)
        val context = ctx.vertx().orCreateContext
        val dispatcher = ctx.vertx().dispatcher()

        if (resPathName == null) {
            if (!Files.exists(dbFile)) {
                throw HttpException(
                    HttpResponseStatus.NOT_FOUND.code(),
                    IllegalStateException("Database not found.")
                )
            }
            requireNoStrictResource(dbFile)
            removeDatabase(dbFile, dispatcher)
            return
        }

        val sirixDBUser = SirixDBUser.create(ctx)

        val database = database(dbFile, sirixDBUser)

        database.use {
            if (!database.existsResource(resPathName)) {
                throw HttpException(
                    HttpResponseStatus.NOT_FOUND.code(),
                    IllegalStateException("Resource not found.")
                )
            }

            if (nodeId == null) {
                removeResource(context, database, dbFile, resPathName, ctx)
            } else {
                removeSubtree(database, resPathName, nodeId, context, ctx)
            }
        }
    }

    abstract fun database(
        dbFile: Path,
        sirixDBUser: User
    ): Database<*>

    private suspend fun removeDatabase(dbFile: Path?, dispatcher: CoroutineDispatcher) {
        withContext(dispatcher) {
            Databases.removeDatabase(dbFile)
        }
    }

    private suspend fun removeResource(
        ctx: Context, database: Database<*>, dbFile: Path, resPathName: String,
        routingCtx: RoutingContext
    ) {
        // REST-204, REST-212: the whole resource is the target, so the precondition is the
        // resource-level check of TXN-311, evaluated inside the removal itself. Only a delete a
        // precondition is at stake for binds the policy; any other one admits no writer and
        // removes the resource as it did before.
        val conditional = hasPreconditionHeader(routingCtx.request()) || strictResourceConfig(dbFile, resPathName) != null
        ctx.executeBlocking {
            // REST-205: a resource delete publishes no surviving head, so it returns no ETag.
            if (conditional) {
                ResourceAccessScope.where(ResourceDeletePolicy(routingCtx.request(), resPathName))
                    .call<Unit, RuntimeException> { database.removeResource(resPathName) }
            } else {
                database.removeResource(resPathName)
            }
        }.coAwait()
    }

    private suspend fun removeSubtree(
        database: Database<*>,
        resPathName: String,
        nodeId: Long,
        ctx: Context,
        routingCtx: RoutingContext
    ) {
        ctx.executeBlocking {
            val manager = database.beginResourceSession(resPathName)
            manager.use {
                val wtx = manager.beginNodeTrx()

                wtx.use {
                    // REST-204: after writer admission, before any mutation. A supplied precondition
                    // is evaluated first, so a node that a concurrent commit removed answers 412;
                    // without one the absent node keeps its 404 rather than a silent success.
                    checkWritePrecondition(routingCtx.request(), wtx, WriteTarget.subtree(nodeId))
                    wtx.moveToOrNotFound(nodeId)

                    wtx.remove()
                    wtx.commit()
                    // REST-205: the delete of a node publishes one surviving resource head.
                    routingCtx.response().putHeader(
                        HttpHeaders.ETAG,
                        ConditionalToken.entityTag(manager.resourceConfig, wtx.revisionNumber - 1)
                    )
                }
            }
        }.coAwait()
    }

    protected abstract fun getDatabaseType(): DatabaseType
}