package io.sirix.rest.crud

import io.sirix.access.ResourceAccessScope
import io.sirix.access.ResourceConfiguration
import io.sirix.api.NodeCursor
import io.sirix.api.NodeTrx
import io.sirix.api.ResourceSession
import io.vertx.core.http.HttpServerRequest
import java.nio.file.Path

/**
 * REST-204 and TXN-311 for a delete of a whole resource: the resource-level check, evaluated inside
 * the removal's own exclusion on the writer the engine admits there. No session of [addressed] is
 * open at that point and none can be opened, so no commit can land between the check and the
 * removal it guards. A refusal is 412 with the current token, or 428 when the resource persists
 * `requirePreconditions` and the request carries no token; the removal then destroys nothing.
 *
 * The route itself authorizes the delete, so nothing else is judged: the path-named checks pass and
 * the engine's maintenance writers, whose resource is not the addressed one, are never judged.
 *
 * Cost: one reference comparison per admitted writer; the request removes a single resource, so it
 * runs once.
 */
internal class ResourceDeletePolicy(
    private val request: HttpServerRequest,
    resource: String
) : ResourceAccessScope.Policy {

    private val addressed: String = ResourceConfiguration.canonicalResourceName(resource)

    /** The token is evaluated once: a derived index of the resource carries none (CONF-109). */
    private var evaluated = false

    override fun checkDatabase(database: Path, write: Boolean) {
        // The route names one resource of one database, and the delete of it is authorized already.
    }

    override fun checkResource(database: Path, resource: String, write: Boolean) {
        // Decided on the admitted writer instead, where no other writer can commit in between.
    }

    override fun checkWrite() {
        // Asked by callers that hold no session; the only write here is the removal's own writer.
    }

    override fun checkWrite(session: ResourceSession<*, *>) {
        // The default names the resource by its paths; this policy judges the writer, not the path.
    }

    /**
     * The policy is bound around the removal of [addressed] alone. A removal of it cascades to the
     * hidden derived-index resource the engine maintains beside it, which carries no token of its
     * own (CONF-109), so only the addressed removal is decided here; the cascade removes its
     * companion without admitting a writer on it.
     */
    override fun checksRemoval(database: Path, resource: String): Boolean =
        ResourceConfiguration.canonicalResourceName(resource) == addressed

    override fun writerAdmitted(writer: NodeTrx) {
        if (evaluated || writer.resourceSession.resourceConfig.name != addressed) {
            return
        }
        checkWritePrecondition(request, writer, writer as NodeCursor, WriteTarget.RESOURCE)
        evaluated = true
    }
}
