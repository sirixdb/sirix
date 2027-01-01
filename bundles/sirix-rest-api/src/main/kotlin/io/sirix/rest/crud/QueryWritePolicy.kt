package io.sirix.rest.crud

import io.netty.handler.codec.http.HttpResponseStatus
import io.sirix.access.DatabaseConfiguration
import io.sirix.access.Databases
import io.sirix.access.ResourceAccessScope
import io.sirix.access.ResourceConfiguration
import io.sirix.api.NodeCursor
import io.sirix.api.NodeTrx
import io.sirix.api.ResourceSession
import io.sirix.index.aggregate.DerivedIndexMaintainer
import io.sirix.rest.AuthRole
import io.vertx.core.http.HttpServerRequest
import io.vertx.ext.web.handler.HttpException
import java.nio.file.Files
import java.nio.file.Path
import java.util.Collections
import java.util.IdentityHashMap

/**
 * REST-226 and REST-212: what one query request may write, answered at the engine's own write boundary
 * ([ResourceAccessScope]) and therefore the same for an updating expression, a mutating function and
 * a store or collection call, however the query reaches the resource.
 *
 * The caller's right comes first ([rights], 403): MODIFY for a writer on a resource, CREATE to create
 * one, DELETE to remove one, all three to replace one. What this request created is its own, by the
 * persisted id and not by the name: writing and removing it needs no more than CREATE, which is what
 * the first writer of a new resource and the rollback of a creation that failed are. Then a request
 * served as a window of its result is refused (400, REST-219 and REST-404), because the server
 * evaluates it again for every window.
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
 * Cost: a query that only reads reaches none of the decisions. [checkWrite] runs once per write a
 * query performs, looks the settings object of the session up in an identity set and reads one field;
 * it allocates only for the first writer on each session, and when it refuses. The path-named checks
 * run once per created, replaced or removed resource or database.
 */
internal class QueryWritePolicy(
    private val request: HttpServerRequest,
    private val rights: QueryRights,
    /** Whether the request is served as a window of its result, or reads under a snapshot. */
    private val resultWindow: Boolean,
    /** The open session of the resource the request path names; `null` on the database-wide route. */
    private val addressed: ResourceSession<*, *>?
) : ResourceAccessScope.Policy {

    // Read once, while the session is open: a replacement or a removal the query attempts releases
    // the sessions of its target before the engine asks this policy.
    private val own: ResourceConfiguration? = addressed?.resourceConfig

    /** The head the addressed resource had when the query started: the token a 428 names. */
    private val ownHead = addressed?.mostRecentRevisionNumber ?: -1

    private val conditional = own != null && hasPreconditionHeader(request)

    /** The token is evaluated once: after this request's own commit the head is past it. */
    private var evaluated = false

    // The sets below are created with their first element: a query that only reads allocates none.

    /** The settings of sessions this request may write through, by identity: every session has its own. */
    private var writable: MutableSet<ResourceConfiguration>? = null

    /** The incarnation ids of the resources and the ids of the databases this request created. */
    private var ownResources: MutableSet<Long>? = null
    private var ownDatabases: MutableSet<Long>? = null

    /** What the query asked to write to, for the attempt that takes the writers first (REST-228). */
    private var written: MutableList<WrittenResource>? = null

    /**
     * Whether the query has committed, or created, replaced or removed a resource or a database, or has
     * begun to. Such a request is not evaluated again: it would repeat that (REST-228).
     */
    var hasChangedSomething = false
        private set

    /** The directories of what this request created and has not removed again. */
    private var created: MutableSet<Path>? = null

    /** Whether the request committed to, replaced or removed something it had not created. */
    private var savedElsewhere = false

    /**
     * Whether something the request did stays, however the request ends (REST-229). A creation that
     * fails is undone by the function that made it and does not count.
     */
    val hasSavedSomething: Boolean
        get() = savedElsewhere || !created.isNullOrEmpty()

    fun written(): List<WrittenResource> = written ?: emptyList()

    override fun checkDatabase(database: Path, write: Boolean) {
        if (write) {
            requireRight(database, AuthRole.CREATE)
            requireDatabaseMayChange(database)
            hasChangedSomething = true
        }
    }

    override fun checkDatabaseRemoval(database: Path) {
        requireRight(database, if (isOwnDatabase(database)) AuthRole.CREATE else AuthRole.DELETE)
        requireDatabaseMayChange(database)
        hasChangedSomething = true
    }

    override fun databaseCreated(database: DatabaseConfiguration) {
        (ownDatabases ?: HashSet<Long>(2).also { ownDatabases = it }).add(database.databaseId)
        created(database.databaseFile)
    }

    private fun requireDatabaseMayChange(database: Path) {
        if (conditional) {
            throw conflict("database '${database.fileName}'")
        }
        // Removing a database removes every resource in it.
        strictResourceOfDatabase(database)?.let { throw required(it) }
    }

    override fun checkResource(database: Path, resource: String, write: Boolean) {
        if (write && !DerivedIndexMaintainer.isDerivedResourceName(resource)) {
            requireRight(database, AuthRole.CREATE)
            requireResourceMayChange(database, resource)
            hasChangedSomething = true
        }
    }

    override fun checkResourceRemoval(database: Path, resource: String) {
        if (!DerivedIndexMaintainer.isDerivedResourceName(resource)) {
            requireRight(database, if (isOwnResource(database, resource)) AuthRole.CREATE else AuthRole.DELETE)
            requireResourceMayChange(database, resource)
            hasChangedSomething = true
        }
    }

    override fun checkResourceReplacement(database: Path, resource: String) {
        requireRight(database, AuthRole.CREATE, AuthRole.MODIFY, AuthRole.DELETE)
        requireResourceMayChange(database, resource)
        hasChangedSomething = true
    }

    override fun resourceCreated(resource: ResourceConfiguration) {
        (ownResources ?: HashSet<Long>(2).also { ownResources = it }).add(resource.incarnationId)
        if (!DerivedIndexMaintainer.isDerivedResourceName(resource.name)) created(resource.resource)
    }

    private fun created(directory: Path) {
        (created ?: HashSet<Path>(4).also { created = it }).add(directory.toAbsolutePath().normalize())
    }

    private fun requireResourceMayChange(database: Path, resource: String) {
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
        if (writable?.contains(config) != true) {
            val own = ownResources?.contains(config.incarnationId) == true
            requireRight(databaseOf(config), if (own) AuthRole.CREATE else AuthRole.MODIFY)
            (writable ?: Collections.newSetFromMap(IdentityHashMap<ResourceConfiguration, Boolean>(2)).also { writable = it })
                .add(config)
            (written ?: ArrayList<WrittenResource>(1).also { written = it })
                .add(WrittenResource.of(session, session === addressed))
        }
        if (conditional) {
            if (!isAddressed(config)) {
                throw conflict("resource '${config.name}' of database '${databaseOf(config).fileName}'")
            }
        } else if (config.requiresPreconditions()) {
            throw required(config)
        }
    }

    override fun commitBegins() {
        hasChangedSomething = true
    }

    override fun saved(writer: NodeTrx) {
        val resource = writer.resourceSession.resourceConfig
        changed(resource.name, resource.resource)
    }

    override fun replaced(database: Path, resource: String) {
        changed(resource, resourceDirectory(database, resource))
    }

    override fun removed(database: Path, resource: String?) {
        val directory = if (resource == null) database else resourceDirectory(database, resource)
        changed(resource, directory)
        created?.removeIf { it.startsWith(directory.toAbsolutePath().normalize()) }
    }

    /**
     * What this request created stays or goes as a whole. A derived index is part of its source, whose
     * own change counts.
     */
    private fun changed(resource: String?, directory: Path) {
        if (resource != null && DerivedIndexMaintainer.isDerivedResourceName(resource)) return
        if (!savedElsewhere) savedElsewhere = created?.contains(directory.toAbsolutePath().normalize()) != true
    }

    override fun writerAdmitted(writer: NodeTrx) {
        if (conditional && !evaluated && isAddressed(writer.resourceSession.resourceConfig)) {
            checkWritePrecondition(request, writer, writer as NodeCursor, WriteTarget.RESOURCE)
            evaluated = true
        }
    }

    /** No role is a right to a file of the server: the data files of every database are such files. */
    override fun checkServerFile() {
        throw HttpException(
            HttpResponseStatus.FORBIDDEN.code(),
            "The query was refused: a query sent to the server cannot open a file, a directory or a URL there, " +
                "nor a database outside the server's data directory."
        )
    }

    /** The right first, so a caller without it keeps receiving 403; then the window (REST-219, REST-404). */
    private fun requireRight(database: Path, vararg roles: AuthRole) {
        rights.require(database, *roles)
        if (resultWindow) {
            throw HttpException(HttpResponseStatus.BAD_REQUEST.code(), PermissionCheckingQuery.RESULT_WINDOW_MUTATION_MESSAGE)
        }
    }

    private fun isOwnDatabase(database: Path): Boolean {
        val own = ownDatabases ?: return false
        return Databases.existsDatabase(database) && DatabaseConfiguration.deserialize(database).databaseId in own
    }

    private fun isOwnResource(database: Path, resource: String): Boolean {
        val own = ownResources ?: return false
        val directory = resourceDirectory(database, resource)
        return Files.exists(directory.resolve(ResourceConfiguration.ResourcePaths.CONFIG_BINARY.path)) &&
            ResourceConfiguration.deserialize(directory).incarnationId in own
    }

    /** Every session of one resource reads its settings from the same resource directory. */
    private fun isAddressed(config: ResourceConfiguration): Boolean =
        own != null && (config === own || config.resource == own.resource)

    /** 428 when the persisted settings of [resource] require a precondition this request does not carry. */
    private fun requireNoPolicy(database: Path, resource: String) {
        strictResourceConfig(database, resource)?.let { throw required(it) }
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
