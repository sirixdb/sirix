package io.sirix.rest.crud

import io.vertx.core.Context
import io.vertx.core.buffer.Buffer
import io.vertx.core.http.HttpHeaders
import io.vertx.ext.auth.User as VertxUser
import io.vertx.ext.web.Route
import io.vertx.ext.web.RoutingContext
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import io.netty.handler.codec.http.HttpResponseStatus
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
import io.sirix.exception.SirixPreconditionFailedException
import io.sirix.rest.Auth
import io.sirix.rest.AuthRole
import io.sirix.service.xml.shredder.XmlLoadOptions
import java.nio.file.Files
import java.nio.file.Path

/**
 * What one import of a create or a staged replacement published: the revision its commit created,
 * and the largest node key it wrote, which decides whether the resource is echoed back.
 */
internal class ImportedResource(val revision: Int, val maxNodeKey: Long)

abstract class AbstractCreateHandler<T : ResourceSession<*, *>>(
    private val location: Path
) : Handler {
    /**
     * REST-205: a successful create or replace published exactly one surviving resource head, so the
     * response carries that head's token, whether or not the resource is echoed back.
     *
     * @param publishedRevision the revision the import committed
     */
    protected fun putPublishedToken(
        ctx: RoutingContext,
        resourceConfig: ResourceConfiguration,
        publishedRevision: Int
    ) {
        ctx.response().putHeader(HttpHeaders.ETAG, ConditionalToken.entityTag(resourceConfig, publishedRevision))
    }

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
         * How a request asks for its XML document to be read: the parameters `dropWhitespaceOnlyText`
         * and `ignoreExternalDefinitions` (REST-227). Each is false when omitted, otherwise exactly
         * `true` or `false`. Every other value is a client error naming the parameter.
         */
        internal fun xmlLoadOptions(ctx: RoutingContext): XmlLoadOptions = XmlLoadOptions(
            strictBoolean(ctx, XmlLoadOptions.DROP_WHITESPACE_ONLY_TEXT),
            strictBoolean(ctx, XmlLoadOptions.IGNORE_EXTERNAL_DEFINITIONS)
        )

        private fun strictBoolean(ctx: RoutingContext, parameter: String): Boolean =
            when (val value = ctx.queryParam(parameter).getOrNull(0)) {
                null, "false" -> false
                "true" -> true
                else -> throw IllegalArgumentException(
                    "Unsupported $parameter '$value': the supported values are true and false"
                )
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
         *
         * The hold spans the check and the replacement it guards, as it already spans the
         * authorization check, so no concurrent store, replacement or removal of the same name can
         * come between them. The hold does not order writers inside the resource, so a request that
         * stated a token also requires the state it was decided against at the publish itself: a
         * commit that lands while [block] imports the body is answered 412 and survives, instead of
         * being discarded by the publish. A replacement keeps the `requirePreconditions` policy of
         * the resource it replaces (CONF-109): the setting protects a history, and the request that
         * discards that history does not drop the protection of the next one.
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
                // CONF-109: the persisted policy of the resource about to be replaced, read inside
                // the hold, decides both the refusal below and what the replacement carries over.
                val strict = exists && strictResourceConfig(database.databaseConfig.databaseFile, resPathName) != null
                val replaced = if (exists) {
                    preconditions.checkAgainstTheReplacedResource(database, resPathName, strict)
                } else {
                    null
                }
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
                    if (strict) {
                        ResourceConfiguration.publishRequirePreconditions(
                            resourceDirectory(database.databaseConfig.databaseFile, staged), true
                        )
                    }
                    val result = runBlocking { block(staged) }
                    publish(replacement, replaced)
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

        /**
         * Publish the staged content over the resource the request addressed. A request whose token
         * was decided against [replaced] requires that resource to be at that state still, so a
         * commit that landed on it while the body was imported is answered 412 with the head's
         * current token, and that commit survives (REST-217). A request that stated no token, or
         * stated `If-Match: *`, publishes as TXN-405 always did.
         */
        private fun publish(replacement: ResourceReplacement, replaced: ReplacedResourceState?) {
            if (replaced == null) {
                replacement.publish()
                return
            }
            try {
                replacement.publish(replaced.incarnationId, replaced.headRevision)
            } catch (refused: SirixPreconditionFailedException) {
                throw PreconditionFailureException(
                    HttpResponseStatus.PRECONDITION_FAILED.code(),
                    // The engine's constructor builds the message, so it is never absent.
                    refused.message!!,
                    ConditionalToken.entityTag(refused.currentIncarnationId, refused.headRevision)
                )
            }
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
            // REST-223: an instant that no commit can record is refused here for the same reason.
            requestedCommitTimestamp(ctx)
            // REST-227: an unsupported value is refused here too.
            xmlLoadOptions(ctx)
        }

        if (resource == null) {
            // A database-only route creates the database without consuming a resource body.
            // REST-212: it names no resource a token could be about, so a supplied one is refused.
            requireNoPreconditionHeader(ctx.request(), "a creation of a whole database")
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
     * (REST-216), `descendantCounts` (REST-214), `useDeweyIDs`, and
     * `dropWhitespaceOnlyText` and `ignoreExternalDefinitions` (REST-227); all of them are read before
     * the database is created. This route builds no name index, so the route refuses a `nameIndex`
     * parameter with [requireNoNameIndexes] before the body handler stages anything, rather than
     * ignoring it (REST-221). A request refused for an unsupported value creates nothing, and all
     * of them apply to every resource of the request. Files are imported in order under the
     * create-or-replace policy of [createAndWriteResource], which removes a file's own half-built
     * resource when its import fails. The route is therefore ordered rather than atomic across
     * files: a file that replaced an existing resource has already discarded that resource's
     * history, which no compensation can restore. An upload states no precondition, so a request
     * naming a resource that requires one is refused with 428 before the first file is imported
     * (CONF-109), rather than discarding the history the setting protects partway through.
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
        val xmlOptions = xmlLoadOptions(ctx)

        val dbFile = location.resolve(databaseName)
        // CONF-109: an upload that would replace a resource requiring a precondition states none,
        // so the whole request is refused before the database or the first resource is touched.
        for (index in resourceNames.indices) {
            requireNoStrictReplacement(dbFile, resourceNames[index])
        }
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
                            insertUploadedResource(manager, Path.of(upload.uploadedFileName()), xmlOptions)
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

    abstract suspend fun insertResource(dbFile: Path, resPathName: String, ctx: RoutingContext)
    abstract fun serializeResource(manager: T, revision: Int, routingContext: RoutingContext): Buffer
    abstract fun createDatabase(dbConfig: DatabaseConfiguration?)

    /** Opens the database of this handler's type for [user]; the caller closes it. */
    protected abstract fun openDatabase(dbFile: Path, user: User): Database<T>

    /**
     * Imports one file staged by the route's body handler into [manager] as its first child.
     *
     * @param xmlOptions how the file is read if it is an XML document
     */
    protected abstract fun insertUploadedResource(manager: T, file: Path, xmlOptions: XmlLoadOptions)
}
