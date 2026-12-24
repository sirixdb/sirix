package io.sirix.rest.crud

import io.vertx.core.Context
import io.vertx.core.buffer.Buffer
import io.vertx.ext.auth.User as VertxUser
import io.vertx.ext.web.Route
import io.vertx.ext.web.RoutingContext
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import io.sirix.exception.CommitOutcomeUnknownException
import io.sirix.access.MutationGate
import io.sirix.access.DatabaseConfiguration
import io.sirix.access.ResourceConfiguration
import io.sirix.access.Databases
import io.sirix.access.User
import io.sirix.access.trx.node.HashType
import io.sirix.api.Database
import io.sirix.api.ResourceReplacement
import io.sirix.api.ResourceSession
import io.sirix.rest.Auth
import io.sirix.rest.AuthRole
import java.nio.file.Files
import java.nio.file.Path

abstract class AbstractCreateHandler<T : ResourceSession<*, *>>(
    private val location: Path
) : Handler {
    companion object {
        protected const val MAX_NODES_TO_SERIALIZE = 5000

        /** The repeatable creation parameter naming one field per requested name index (REST-221). */
        const val NAME_INDEX_PARAMETER = "nameIndex"

        /**
         * The `hashType` creation parameter (REST-216, CONF-111): NONE when omitted, otherwise NONE or
         * ROLLING in any letter case. Every other value is a client error naming the parameter, the
         * rejected value and the supported values; it is never replaced by the default.
         */
        internal fun requestedHashKind(ctx: RoutingContext): HashType {
            val value = ctx.request().getParam("hashType") ?: return HashType.NONE
            return when {
                value.equals(HashType.NONE.name, ignoreCase = true) -> HashType.NONE
                value.equals(HashType.ROLLING.name, ignoreCase = true) -> HashType.ROLLING
                else -> throw IllegalArgumentException(
                    "Unsupported hashType '$value': the supported values are NONE and ROLLING"
                )
            }
        }

        /**
         * The `descendantCounts` creation parameter (REST-214, CONF-110): true when omitted, otherwise
         * exactly `true` or `false`. Every other value is a client error naming the parameter, and so
         * is `false` together with `hashType=ROLLING`, because node hashes require descendant counts;
         * neither is replaced by the default. The hash kind is validated first (REST-216).
         */
        internal fun requestedDescendantCounts(ctx: RoutingContext): Boolean {
            val hashKind = requestedHashKind(ctx)
            val descendantCounts = when (val value = ctx.queryParam("descendantCounts").getOrNull(0)) {
                null, "true" -> true
                "false" -> false
                else -> throw IllegalArgumentException(
                    "Unsupported descendantCounts '$value': the supported values are true and false"
                )
            }
            if (hashKind == HashType.ROLLING && !descendantCounts) {
                throw IllegalArgumentException(
                    "descendantCounts=false cannot be combined with hashType=ROLLING: node hashes require descendant counts"
                )
            }
            return descendantCounts
        }

        /**
         * Refuses the `nameIndex` creation parameter of `POST /{database}` (REST-221): that route
         * creates resources from its uploads but builds no name index, so a request that carries
         * the parameter is answered with a client error naming it, never served without the indexes
         * it asked for. Called by the route before its body handler stages an upload file, so a
         * refused request leaves no database, resource or upload behind (REST-210).
         *
         * @throws IllegalArgumentException naming `nameIndex` and the route when the request carries
         *         the parameter
         */
        internal fun requireNoNameIndexes(ctx: RoutingContext) {
            require(ctx.queryParam(NAME_INDEX_PARAMETER).isEmpty()) {
                "$NAME_INDEX_PARAMETER is not supported for POST /{database}: name indexes at " +
                        "creation are built only by PUT /{database}/{resource}"
            }
        }

        /**
         * Create [resPathName], or replace it when it already exists. Creating needs only the CREATE
         * role the route checked. Replacing discards the resource's history, so it also needs MODIFY
         * and DELETE on [databaseName], both checked before anything is removed (REST-210, #1477).
         *
         * A replacement is atomic (TXN-405): the content is written under the staging name
         * [ResourceReplacement.stagedResourceName] that [block] is handed, and only a complete,
         * durable resource is published over the target. Publication failures and crash recovery
         * follow [ResourceReplacement]. [preconditions] are evaluated inside the resource's hold, after authorization and
         * before anything is read from the body, written or removed (REST-217); [onOutcome] is
         * called there too, with `true` for a creation, so the caller can answer 201 or 200. A
         * replacement's MODIFY and DELETE are checked before the precondition is evaluated, so an
         * unauthorized caller is answered 403 rather than 412.
         */
        fun <R> createAndWriteResource(
            database: Database<*>,
            resConfig: (String) -> ResourceConfiguration,
            resPathName: String,
            user: VertxUser,
            databaseName: String,
            preconditions: CreatePreconditions = CreatePreconditions.NONE,
            onOutcome: (Boolean) -> Unit = {},
            block: suspend CoroutineScope.(String) -> R
        ): R {
            MutationGate.acquireResource(database.databaseConfig.databaseFile, resPathName).use {
                val exists = database.existsResource(resPathName)
                if (exists) {
                    // Replacing discards a history, so MODIFY and DELETE are checked before the
                    // precondition decides: an unauthorized caller is answered 403, not 412
                    // (REST-210, REST-217).
                    Auth.checkIfAuthorized(user, databaseName, AuthRole.MODIFY)
                    Auth.checkIfAuthorized(user, databaseName, AuthRole.DELETE)
                }
                preconditions.check(resPathName, exists)
                onOutcome(!exists)
                if (!exists) {
                    check(database.createResource(resConfig(resPathName))) {
                        "Could not create resource '$resPathName'"
                    }
                    try {
                        return runBlocking { block(resPathName) }
                    } catch (failure: Exception) {
                        try {
                            database.removeResource(resPathName)
                        } catch (cleanup: Exception) {
                            failure.addSuppressed(cleanup)
                            throw failure
                        }
                        throw knownAfterRollback(failure, resPathName)
                    }
                }
                val replacement = database.beginResourceReplacement(resPathName)
                try {
                    val staged = replacement.stagedResourceName()
                    check(database.createResource(resConfig(staged))) {
                        "Could not stage the replacement of resource '$resPathName'"
                    }
                    val result = runBlocking { block(staged) }
                    replacement.publish()
                    replacement.close()
                    return result
                } catch (failure: Throwable) {
                    // Closing an unpublished replacement discards the staging resource.
                    try {
                        replacement.close()
                    } catch (cleanup: Exception) {
                        failure.addSuppressed(cleanup)
                        throw failure
                    }
                    throw knownAfterRollback(failure, resPathName)
                }
            }
        }

        /**
         * TXN-705: a commit whose outcome is unknown stops being unknown once the resource it
         * wrote to has been removed: nothing of the request exists, and the target is as it was.
         * The client is then told a plain failure, which it may repeat, instead of an outcome to
         * resolve. Any other failure passes unchanged.
         */
        internal fun knownAfterRollback(failure: Throwable, resource: String): Throwable {
            val unknown = CommitOutcomeUnknownException.findIn(failure) ?: return failure
            val known = IllegalStateException(
                "Could not write resource '$resource': a commit could not be made durable. " +
                    "What the request wrote was removed.",
                unknown.cause
            )
            known.addSuppressed(failure)
            return known
        }
    }

    override suspend fun handle(ctx: RoutingContext): Route {
        val databaseName = ctx.pathParam("database")
        val resource = ctx.pathParam("resource")

        if (databaseName != null) {
            PathValidation.validatePathParam(databaseName, "database")
        }
        if (resource != null) {
            PathValidation.validatePathParam(resource, "resource")
        }

        if (resource != null) {
            // REST-216, REST-214, REST-221: an unsupported hash kind, descendantCounts value or
            // name-index field is refused before the database, the resource or the request body is
            // touched; insertResource reads the validated values again. The hash kind is validated
            // inside requestedDescendantCounts, which the two settings constrain each other through.
            requestedDescendantCounts(ctx)
            requireSupportedNameIndexes(ctx)
        }

        if (resource == null) {
            // A database-only route creates the database without consuming a resource body.
            val dbFile = location.resolve(databaseName)
            val vertxContext = ctx.vertx().orCreateContext
            createDatabaseIfNotExists(dbFile, vertxContext)
            ctx.response().setStatusCode(201).end()
            return ctx.currentRoute()!!
        }

        if (databaseName == null) {
            throw IllegalArgumentException("Database name and resource data to store not given.")
        } else {
            shredder(databaseName, resource, ctx)
            return ctx.currentRoute()!!
        }
    }

    /**
     * `POST /{database}` (REST-101 `createMultipleResources`): creates the database when it is
     * missing and imports every uploaded file of the multipart request as a resource named after
     * that file. The route's body handler has already staged the parts, so the request stream is
     * not read here; that handler also releases the staged files when the response ends, on
     * success and on failure alike (REST-210).
     *
     * An upload name becomes a filesystem path component, so it is validated like a path parameter
     * before accessing the database filesystem (REST-202). The operation declares `hashType`
     * (REST-216), `descendantCounts` (REST-214) and `useDeweyIDs`; all three are read before the
     * database is created. This route builds no name index, so the route refuses a `nameIndex`
     * parameter with [requireNoNameIndexes] before the body handler stages anything, rather than
     * ignoring it (REST-221). A request refused for an unsupported value creates nothing, and all
     * three apply to every resource of the request. Files are imported in order under the
     * create-or-replace policy of [createAndWriteResource], which removes a file's own half-built
     * resource when its import fails. The route is therefore ordered rather than atomic across
     * files: a file that replaced an existing resource has already discarded that resource's
     * history, which no compensation can restore.
     */
    suspend fun handleUploads(ctx: RoutingContext): Route {
        // The route binds `:database`, so the parameter is always present.
        val databaseName = ctx.pathParam("database")!!
        PathValidation.validatePathParam(databaseName, "database")

        val uploads = ctx.fileUploads()
        // One pass validates every resource name before accessing the database (REST-202) and keeps
        // it for the import below. Indexed loops: no iterator or lambda per upload.
        val resourceNames = ArrayList<String>(uploads.size)
        for (index in uploads.indices) {
            // A part without a file name cannot name a resource; the blank rejection names it.
            val fileName = uploads[index].fileName() ?: ""
            PathValidation.validatePathParam(fileName, "resource")
            resourceNames.add(fileName)
        }

        val hashKind = requestedHashKind(ctx)
        val descendantCounts = requestedDescendantCounts(ctx)
        val useDeweyIDs = ctx.queryParam("useDeweyIDs").getOrNull(0)?.toBoolean() ?: false

        val dbFile = location.resolve(databaseName)
        createDatabaseIfNotExists(dbFile, ctx.vertx().orCreateContext)

        val user = ctx.get<VertxUser>("user")!!
        withContext(Dispatchers.IO) {
            openDatabase(dbFile, SirixDBUser.create(ctx)).use { database ->
                for (index in uploads.indices) {
                    val upload = uploads[index]
                    val resPathName = resourceNames[index]
                    val resConfigOf: (String) -> ResourceConfiguration = { name ->
                        ResourceConfiguration.Builder(name)
                            .hashType(hashKind)
                            .descendantCounts(descendantCounts)
                            .useDeweyIDs(useDeweyIDs)
                            .build()
                    }
                    createAndWriteResource(database, resConfigOf, resPathName, user, databaseName) { target ->
                        database.beginResourceSession(target).use { manager ->
                            insertUploadedResource(manager, Path.of(upload.uploadedFileName()))
                        }
                    }
                }
            }
        }
        ctx.response().setStatusCode(201).end()
        return ctx.currentRoute()!!
    }

    suspend fun prepareDatabasePath(dbFile: Path, context: Context): DatabaseConfiguration? {

        return context.executeBlocking {
            val dbExists = Files.exists(dbFile)

            if (!dbExists) {
                Files.createDirectories(dbFile.parent)
            }

            DatabaseConfiguration(dbFile)
        }.coAwait()
    }

    private suspend fun shredder(
        databaseName: String, resPathName: String = databaseName,
        ctx: RoutingContext
    ) {
        val dbFile = location.resolve(databaseName)
        ctx.request().pause()
        withContext(Dispatchers.IO) {
            if (!Databases.existsDatabase(dbFile)) {
                MutationGate.acquireDatabase(dbFile).use {
                    if (!Databases.existsDatabase(dbFile)) {
                        CreatePreconditions.of(ctx).check(resPathName, false)
                        createDatabase(DatabaseConfiguration(dbFile))
                    }
                }
            }
        }
        // DON'T resume here - let insertResource/shredder handle resume AFTER setting up handlers
        insertResource(dbFile, resPathName, ctx)
    }

    private suspend fun createDatabaseIfNotExists(
        dbFile: Path,
        context: Context
    ): DatabaseConfiguration? {
        val dbConfig = prepareDatabasePath(dbFile, context)
        return context.executeBlocking {
            if (dbConfig != null && !Databases.existsDatabase(dbFile)) {
                createDatabase(dbConfig)
            }
            dbConfig
        }.coAwait()
    }

    /**
     * Refuses a `nameIndex` creation parameter of `PUT /{database}/{resource}` (REST-221) that this
     * handler cannot serve. This handler's resources take no name index at creation: a request that
     * carries the parameter is refused, never served without the index it asked for. A handler whose
     * resources take name indexes overrides this with its own validation.
     *
     * @throws IllegalArgumentException naming `nameIndex` when the request carries it
     */
    protected open fun requireSupportedNameIndexes(ctx: RoutingContext) {
        require(ctx.queryParam(NAME_INDEX_PARAMETER).isEmpty()) {
            "$NAME_INDEX_PARAMETER is not supported for XML resources: name indexes at creation are JSON only"
        }
    }

    abstract suspend fun insertResource(dbFile: Path?, resPathName: String, ctx: RoutingContext)
    abstract fun serializeResource(manager: T, routingContext: RoutingContext): Buffer
    abstract fun createDatabase(dbConfig: DatabaseConfiguration?)

    /** Opens the database of this handler's type for [user]; the caller closes it. */
    protected abstract fun openDatabase(dbFile: Path, user: User): Database<T>

    /** Imports one file staged by the route's body handler into [manager] as its first child. */
    protected abstract fun insertUploadedResource(manager: T, file: Path)
}
