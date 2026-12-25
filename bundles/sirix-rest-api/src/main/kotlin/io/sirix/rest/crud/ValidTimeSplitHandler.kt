package io.sirix.rest.crud

import io.netty.handler.codec.http.HttpResponseStatus
import io.sirix.access.DatabaseType
import io.sirix.access.Databases
import io.sirix.api.Database
import io.sirix.api.NodeCursor
import io.sirix.api.NodeTrx
import io.sirix.api.ResourceSession
import io.sirix.api.json.JsonNodeTrx
import io.sirix.api.xml.XmlNodeTrx
import io.sirix.rest.Auth
import io.sirix.rest.AuthRole
import io.sirix.service.validtime.ValidTimeSplit
import io.sirix.service.validtime.ValidTimeSplitError
import io.sirix.service.validtime.ValidTimeSplitException
import io.sirix.service.validtime.ValidTimeSplitResult
import io.vertx.core.http.HttpHeaders
import io.vertx.ext.auth.authorization.AuthorizationProvider
import io.vertx.ext.auth.oauth2.OAuth2Auth
import io.vertx.ext.web.Route
import io.vertx.ext.web.RoutingContext
import io.vertx.ext.web.handler.HttpException
import io.vertx.kotlin.coroutines.coAwait
import java.nio.file.Path
import java.util.concurrent.Callable

/**
 * Changes or ends the validity of records for a part of their valid time, in one revision (VTP-602).
 * What a split does is decided by [ValidTimeSplit] alone.
 */
class ValidTimeSplitHandler(
    private val location: Path,
    private val keycloak: OAuth2Auth,
    private val authz: AuthorizationProvider
) {

    suspend fun handle(ctx: RoutingContext): Route {
        // An update of a record needs the role of a node update, a delete that of a node delete.
        val role = if (ValidTimeSplitRequest.isDelete(ctx.body().asString())) AuthRole.DELETE else AuthRole.MODIFY
        Auth(keycloak, authz, role).handle(ctx)
        if (ctx.failed()) {
            return ctx.currentRoute()!!
        }
        val databaseName = ctx.pathParam("database")!!
        val resourceName = ctx.pathParam("resource")!!
        PathValidation.validatePathParam(databaseName, "database")
        PathValidation.validatePathParam(resourceName, "resource")
        require(ctx.queryParams().isEmpty) { "A valid-time split takes everything from its JSON body" }
        val databasePath = location.resolve(databaseName)
        val author = SirixDBUser.create(ctx)

        // ordered = false: a split waits for the writer of its resource, not for other requests.
        val (result, entityTag) = ctx.vertx().executeBlocking(Callable {
            try {
                val exists = Databases.existsDatabase(databasePath)
                val xml = exists && Databases.getDatabaseType(databasePath) == DatabaseType.XML
                val request = ValidTimeSplitRequest.parse(ctx.body().asString(), xml)
                if (!exists) throw notFound("Database not found")
                if (xml) {
                    Databases.openXmlDatabase(databasePath, author).use { splitIn(it, resourceName, ctx, request) }
                } else {
                    Databases.openJsonDatabase(databasePath, author).use { splitIn(it, resourceName, ctx, request) }
                }
            } catch (refusal: ValidTimeSplitException) {
                throw HttpException(statusOf(refusal.code), refusal.message, refusal)
            }
        }, false).coAwait()!!
        ctx.response().setStatusCode(HttpResponseStatus.OK.code())
            .putHeader(HttpHeaders.CONTENT_TYPE, "application/json")
            .putHeader(HttpHeaders.ETAG, entityTag)
            .end(result.toJson())
        return ctx.currentRoute()!!
    }

    /** The mapping and the token of the head after the split. */
    private fun <W> splitIn(
        database: Database<out ResourceSession<*, W>>, resourceName: String, ctx: RoutingContext, request: ValidTimeSplitRequest
    ): Pair<ValidTimeSplitResult, String> where W : NodeTrx, W : NodeCursor {
        if (!database.existsResource(resourceName)) throw notFound("Resource not found")
        return database.beginResourceSession(resourceName).use { session ->
            // Closing the writer discards whatever it did not commit.
            session.beginNodeTrx().use { wtx ->
                val result = split(ctx, wtx, request)
                result to ConditionalToken.entityTag(session.resourceConfig, result.revision)
            }
        }
    }

    private fun <W> split(ctx: RoutingContext, wtx: W, request: ValidTimeSplitRequest): ValidTimeSplitResult
        where W : NodeTrx, W : NodeCursor {
        val nodeKeys = request.nodeKeys
        // The lowest node key at fault is the one to name.
        nodeKeys.sort()
        for (nodeKey in nodeKeys) {
            checkWritePrecondition(ctx.request(), wtx, WriteTarget.subtree(nodeKey))
        }
        for (nodeKey in nodeKeys) {
            if (!wtx.hasNode(nodeKey)) throw notFound("Node not found: $nodeKey")
        }
        val result = if (wtx is XmlNodeTrx) split(wtx, request) else split(wtx as JsonNodeTrx, request)
        if (result.records.isEmpty()) {
            return result
        }
        wtx.commit(request.commitMessage)
        return result.asCommitted()
    }

    private fun split(wtx: JsonNodeTrx, request: ValidTimeSplitRequest): ValidTimeSplitResult {
        val nodeKeys = request.nodeKeys
        val patch = request.patch ?: return ValidTimeSplit.delete(wtx, nodeKeys, 0, nodeKeys.size, request.portion)
        return ValidTimeSplit.update(wtx, nodeKeys, 0, nodeKeys.size, request.portion, patch)
    }

    private fun split(wtx: XmlNodeTrx, request: ValidTimeSplitRequest): ValidTimeSplitResult {
        val nodeKeys = request.nodeKeys
        val patch = request.patch ?: return ValidTimeSplit.delete(wtx, nodeKeys, 0, nodeKeys.size, request.portion)
        return ValidTimeSplit.update(wtx, nodeKeys, 0, nodeKeys.size, request.portion, patch)
    }

    companion object {
        /** The statuses of VTP-603. */
        private fun statusOf(code: ValidTimeSplitError): Int = when (code) {
            ValidTimeSplitError.VTP0001, ValidTimeSplitError.VTP0002, ValidTimeSplitError.VTP0006 ->
                HttpResponseStatus.BAD_REQUEST
            ValidTimeSplitError.VTP0008 -> HttpResponseStatus.CONFLICT
            ValidTimeSplitError.VTP0003, ValidTimeSplitError.VTP0004, ValidTimeSplitError.VTP0005,
            ValidTimeSplitError.VTP0007 -> HttpResponseStatus.UNPROCESSABLE_ENTITY
        }.code()

        private fun notFound(message: String) = HttpException(HttpResponseStatus.NOT_FOUND.code(), message)
    }
}
