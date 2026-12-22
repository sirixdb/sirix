package io.sirix.rest.crud

import io.netty.handler.codec.http.HttpResponseStatus
import io.sirix.access.DatabaseConfiguration
import io.sirix.access.ResourceAccessScope
import io.sirix.access.ResourceConfiguration
import io.sirix.api.NodeCursor
import io.sirix.api.NodeTrx
import io.sirix.api.ResourceSession
import io.sirix.index.aggregate.DerivedIndexMaintainer
import io.vertx.core.http.HttpHeaders
import io.vertx.core.http.HttpServerRequest
import io.vertx.ext.web.handler.HttpException
import java.nio.file.Files
import java.nio.file.Path

/**
 * REST-212: what one query request may write, answered at the engine's own write boundary
 * ([ResourceAccessScope]) and therefore the same for an updating expression, a mutating function and
 * a store or collection call, however the query reaches the resource.
 *
 * A request is *conditional* when it carries `If-Match` (or the legacy request `ETag`) on the
 * resource-scoped route, whose path names the [addressed] resource:
 *  - a write to any other resource, the creation, replacement or removal of any resource, and the
 *    creation or removal of a database are refused with 409 naming the target, before they start;
 *  - the token is evaluated as the resource-level check of TXN-311 on the first writer the query is
 *    admitted on the addressed resource, on that writer and before it changes anything, so no other
 *    writer can commit between the check and the change. A failure is 412 with the current token.
 *
 * A request without a precondition is refused with 428 before it writes to a resource that persists
 * `requirePreconditions`, on either query route.
 *
 * Hidden derived-index resources are the engine's own maintenance and carry no token (CONF-109):
 * the write to the source resource that causes them is what is judged.
 *
 * Cost: [checkWrite] runs once per write a query performs and compares two references or reads one
 * field; it allocates nothing unless it refuses. The path-named checks run once per created,
 * replaced or removed resource or database.
 */
internal class QueryWritePolicy(
    private val request: HttpServerRequest,
    /** The open session of the resource the request path names; `null` on the database-wide route. */
    addressed: ResourceSession<*, *>?
) : ResourceAccessScope.Policy {

    // Read once, while the session is open: a replacement or a removal the query attempts releases
    // the sessions of its target before the engine asks this policy.
    private val own: ResourceConfiguration? = addressed?.resourceConfig

    /** The head the addressed resource had when the query started: the token a 428 names. */
    private val ownHead = addressed?.mostRecentRevisionNumber ?: -1

    private val conditional = own != null &&
        (request.getHeader(HttpHeaders.IF_MATCH) != null || request.getHeader(HttpHeaders.ETAG) != null)

    /** The token is evaluated once: after this request's own commit the head is past it. */
    private var evaluated = false

    override fun checkDatabase(database: Path, write: Boolean) {
        if (!write) {
            return
        }
        if (conditional) {
            throw conflict("database '${database.fileName}'")
        }
        // Removing a database removes every resource in it. One that is being created has no
        // resource directory yet, and then there is nothing to list.
        val resources = database.resolve(DatabaseConfiguration.DatabasePaths.DATA.file).toFile().list() ?: return
        for (resource in resources) {
            if (!DerivedIndexMaintainer.isDerivedResourceName(resource)) {
                requireNoPolicy(database, resource)
            }
        }
    }

    override fun checkResource(database: Path, resource: String, write: Boolean) {
        if (!write || DerivedIndexMaintainer.isDerivedResourceName(resource)) {
            return
        }
        if (conditional) {
            throw conflict("resource '$resource' of database '${database.fileName}'")
        }
        requireNoPolicy(database, resource)
    }

    override fun checkWrite() {
        // Asked by callers that hold no session; every write of a query comes with one.
    }

    override fun checkWrite(session: ResourceSession<*, *>) {
        val config = session.resourceConfig
        if (DerivedIndexMaintainer.isDerivedResourceName(config.name)) {
            return
        }
        if (conditional) {
            if (!isAddressed(config)) {
                throw conflict("resource '${config.name}' of database '${databaseOf(config).fileName}'")
            }
        } else if (config.requiresPreconditions()) {
            throw required(config)
        }
    }

    override fun writerAdmitted(writer: NodeTrx) {
        if (conditional && !evaluated && isAddressed(writer.resourceSession.resourceConfig)) {
            checkWritePrecondition(request, writer, writer as NodeCursor, WriteTarget.RESOURCE)
            evaluated = true
        }
    }

    /** Every session of one resource reads its settings from the same resource directory. */
    private fun isAddressed(config: ResourceConfiguration): Boolean =
        own != null && (config === own || config.resource == own.resource)

    /** 428 when the persisted settings of [resource] require a precondition this request does not carry. */
    private fun requireNoPolicy(database: Path, resource: String) {
        val directory = database.resolve(DatabaseConfiguration.DatabasePaths.DATA.file).resolve(resource)
        if (!Files.exists(directory.resolve(ResourceConfiguration.ResourcePaths.CONFIG_BINARY.path))) {
            // Not a resource yet: a name about to be created has no persisted policy.
            return
        }
        val config = ResourceConfiguration.deserialize(directory)
        if (config.requiresPreconditions()) {
            throw required(config)
        }
    }

    private fun required(config: ResourceConfiguration): PreconditionFailureException {
        return PreconditionFailureException(
            HttpResponseStatus.PRECONDITION_REQUIRED.code(),
            "Resource '${config.name}' of database '${databaseOf(config).fileName}' requires a precondition on " +
                "every mutating request, and this query carries none. A query can carry one only for the resource " +
                "its path names: address that resource and send If-Match with the token of the ETag response header.",
            // REST-211: the token only when the request path names this one resource. A request
            // without a precondition cannot have written to it, so its head is the one it started on.
            if (isAddressed(config)) ConditionalToken.entityTag(config, ownHead) else null
        )
    }

    private fun conflict(target: String): HttpException {
        val own = own!!
        return HttpException(
            HttpResponseStatus.CONFLICT.code(),
            "A query sent with If-Match may change only the resource its path names, '${own.name}' of database " +
                "'${databaseOf(own).fileName}', and only its content: it tried to change $target, which was " +
                "refused. Send the query without If-Match, or address the other resource."
        )
    }

    private fun databaseOf(config: ResourceConfiguration): Path = config.resource.parent.parent
}
