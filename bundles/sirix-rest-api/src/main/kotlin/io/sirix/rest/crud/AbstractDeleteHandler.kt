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
import io.sirix.access.Databases
import io.sirix.access.trx.node.CommittedWriter
import io.sirix.access.ResourceAccessScope
import io.sirix.access.User
import io.sirix.api.Database
import io.vertx.ext.web.Route
import java.nio.file.Files
import java.nio.file.Path

abstract class AbstractDeleteHandler(protected val location: Path) {
    suspend fun handle(ctx: RoutingContext): Route {
        // DeleteHandler resolves the database before it delegates here, from the path parameter or
        // from the name of the database it is iterating, so a request always names one. It also
        // confines that name (REST-202) before it resolves it, and a name it iterated is a
        // directory the storage root itself listed, so there is nothing left to confine here.
        val databaseName: String = ctx.pathParam("database") ?: ctx.get("databaseName")!!
        val resource: String? = ctx.pathParam("resource")
        // A nodeId narrows the delete to one subtree. A malformed one must never read as "absent",
        // which would widen the delete to the whole resource.
        val nodeId: Long? = requireSubtreeNodeId(ctx)

        // REST-202: the resource name is the one path parameter no caller has confined yet.
        if (resource != null) {
            PathValidation.validatePathParam(resource, "resource")
        }

        delete(databaseName, resource, nodeId, ctx)

        return ctx.currentRoute()!!
    }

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
                val commitMessage = routingCtx.queryParam("commitMessage").getOrNull(0)
                val commitTimestamp = getCommitTimestamp(routingCtx, manager.resourceConfig)
                val wtx = manager.beginNodeTrx()

                wtx.use {
                    // REST-204: after writer admission, before any mutation. A supplied precondition
                    // is evaluated first, so a node that a concurrent commit removed answers 412;
                    // without one the absent node keeps its 404 rather than a silent success.
                    checkWritePrecondition(routingCtx.request(), wtx, WriteTarget.subtree(nodeId))
                    wtx.moveToOrNotFound(nodeId)

                    wtx.remove()
                    wtx.commit(commitMessage, commitTimestamp)
                    // REST-205: the delete of a node publishes one surviving resource head.
                    // TXN-307: a close that fails after the commit does not fail the request.
                    routingCtx.response().putHeader(
                        HttpHeaders.ETAG,
                        ConditionalToken.entityTag(manager.resourceConfig, CommittedWriter.close(wtx))
                    )
                }
            }
        }.coAwait()
    }
}