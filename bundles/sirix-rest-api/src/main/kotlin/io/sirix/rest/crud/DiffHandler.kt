package io.sirix.rest.crud

import com.google.gson.JsonArray
import com.google.gson.JsonObject
import com.google.gson.JsonParser
import com.google.gson.Strictness
import com.google.gson.stream.JsonReader
import com.google.gson.stream.JsonToken
import io.vertx.core.http.HttpHeaders
import io.vertx.ext.auth.User
import io.vertx.ext.auth.authorization.AuthorizationProvider
import io.vertx.ext.web.Route
import io.vertx.ext.web.RoutingContext
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import io.sirix.access.DatabaseType
import io.sirix.access.Databases.getDatabaseType
import io.sirix.access.Databases.openJsonDatabase
import io.sirix.access.Databases.openXmlDatabase
import io.sirix.access.DatabasesInternals
import io.sirix.access.ResourceConfiguration
import io.sirix.api.Database
import io.sirix.api.json.JsonNodeReadOnlyTrx
import io.sirix.api.json.JsonResourceSession
import io.sirix.diff.JsonDiffIntegrity
import io.sirix.diff.JsonDiffSidecar
import io.sirix.node.SirixDeweyID
import io.sirix.rest.Auth
import io.sirix.rest.AuthRole
import io.sirix.service.json.BasicJsonDiff
import io.sirix.service.json.serialize.DiffReadCancelledException
import io.sirix.service.json.serialize.DiffReadWork
import io.sirix.service.json.serialize.JsonSerializer
import io.sirix.utils.LogWrapper
import org.slf4j.LoggerFactory
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.nio.file.Path
import kotlin.concurrent.withLock
import java.io.IOException
import java.io.StringWriter
import io.sirix.access.trx.node.InternalResourceSession
import io.vertx.kotlin.coroutines.coAwait
import java.util.concurrent.Callable

/**
 * [LogWrapper] reference.
 */
private val logger =
    LogWrapper(LoggerFactory.getLogger(DiffHandler::class.java))

/**
 * REST-208 and REST-312: `first-revision` and `second-revision`, both required, with
 * `1 <= first-revision < second-revision`. A malformed or reversed pair is a client error; a reversed
 * one must not produce a diff in the wrong direction.
 */
internal fun requireRevisionPair(ctx: RoutingContext): Pair<Int, Int> {
    val firstRevision = ctx.queryParam("first-revision").firstOrNull()
    val secondRevision = ctx.queryParam("second-revision").firstOrNull()
    require(firstRevision != null && secondRevision != null) {
        "first-revision and second-revision must be specified."
    }
    val first = requireIntParam("first-revision", firstRevision)
    val second = requireIntParam("second-revision", secondRevision)
    // second-revision >= 2 follows from this bound and the ordering check below.
    require(first >= 1) { "first-revision ($first) must be >= 1." }
    require(first < second) { "first-revision ($first) must be less than second-revision ($second)." }
    return first to second
}

class DiffHandler(
    private val location: Path,
    private val authz: AuthorizationProvider,
    private val diffAccumulationMaxOperations: Long = 0
) {

    suspend fun handle(ctx: RoutingContext): Route {
        val databaseName = ctx.pathParam("database")
        val resourceName = ctx.pathParam("resource")

        if (databaseName == null || resourceName == null) {
            throw IllegalArgumentException("Database name and resource name must be in the URL path.")
        }

        PathValidation.validatePathParam(databaseName, "database")
        PathValidation.validatePathParam(resourceName, "resource")

        val user = ctx.get<User>("user")!!
        Auth.checkIfAuthorized(user, databaseName, AuthRole.VIEW, authz)

        logger.debug("Open databases before: ${DatabasesInternals.getOpenDatabases()}")

        val observer = DiffReadObservers.lookup(ctx)
        // REST-312: an unknown form is refused, never answered with the flat diff.
        val format = ctx.queryParam("format").firstOrNull()
        if (format != null) {
            try {
                require(format == "tree") { "format must be tree" }
                DiffReadHandler(location, diffAccumulationMaxOperations)
                    .handleTree(ctx, databaseName, resourceName, observer)
            } finally {
                observer?.requestFinished()
            }
            return ctx.currentRoute()!!
        }
        val cancelled = DiffReadHandler.cancelledOnClose(ctx, observer)
        val work = DiffReadWork(cancelled::get, observer)
        try {
            var pendingCache: PendingCache? = null
            val diff = ctx.vertx().orCreateContext.executeBlocking(Callable {
                observer?.workerStarted()
                try {
                    work.check()
                    compute(ctx, databaseName, resourceName, work) { pendingCache = it }
                } finally {
                    observer?.workerFinished()
                }
            }, false).coAwait()!!
            if (!cancelled.get()) {
                val res = ctx.response().setStatusCode(200)
                    .putHeader(HttpHeaders.CONTENT_TYPE, "application/json")
                    .putHeader(HttpHeaders.CONTENT_LENGTH, diff.toByteArray(StandardCharsets.UTF_8).size.toString())
                res.write(diff)
                val completion = res.end()
                pendingCache?.let { cache ->
                    completion.coAwait()
                    withContext(Dispatchers.IO) { publishCache(databaseName, resourceName, cache, work) }
                }
            }
        } catch (_: DiffReadCancelledException) {
            // Only this request's work throws it, and only after its close handler set the flag,
            // which is never reset: the connection is gone, so there is no response to write.
        } finally {
            observer?.requestFinished()
        }
        return ctx.currentRoute()!!
    }

    private fun compute(ctx: RoutingContext, databaseName: String, resourceName: String, work: DiffReadWork, deferCache: (PendingCache) -> Unit): String {
        var diffString: String? = null
        openDatabase(databaseName).use { database ->
            val resourceSession = database.beginResourceSession(resourceName)

            resourceSession.use {
                if (resourceSession is JsonResourceSession) {
                    val (firstRevisionNumber, secondRevisionNumber) = requireRevisionPair(ctx)

                    val startNodeKey: String? = ctx.queryParam("startNodeKey").getOrNull(0)
                    val maxDepth: String? = ctx.queryParam("maxDepth").getOrNull(0)
                    // include-data controls whether full subtree data is included for inserts
                    // Default is false (compact mode) for scalability with large resources
                    val includeData: Boolean = ctx.queryParam("include-data").getOrNull(0)?.toBoolean() ?: false

                    val startNodeKeyAsLong = startNodeKey?.let { startNodeKey.toLong() } ?: 0
                    val maxDepthAsLong = maxDepth?.let { maxDepth.toLong() } ?: Long.MAX_VALUE

                    val isConsecutive = secondRevisionNumber - 1 == firstRevisionNumber
                    val isFiltered = startNodeKey != null || maxDepth != null

                    // The per-revision diff file written at commit time (if the resource
                    // stores diffs and no crash got in between).
                    val diffPath = resourceSession.getResourceConfig()
                        .resource
                        .resolve(ResourceConfiguration.ResourcePaths.UPDATE_OPERATIONS.path)
                        .resolve("diffFromRev${firstRevisionNumber}toRev${secondRevisionNumber}.json")

                    diffString = diffForCurrentIncarnation(
                        resourceSession, databaseName, resourceName, firstRevisionNumber, secondRevisionNumber,
                        includeData, isConsecutive && !isFiltered, work,
                        { path, content, incarnation -> deferCache(PendingCache(path, content, incarnation)) }
                    ) {
                        computeFlatDiff(resourceSession, databaseName, resourceName, firstRevisionNumber,
                            secondRevisionNumber, diffPath, startNodeKeyAsLong, maxDepthAsLong, includeData,
                            isConsecutive && (isFiltered || includeData), work)
                    }
                } else {
                    // Diff is only implemented for JSON resources. Without this the XML branch
                    // left diffString null and the response path dereferenced diff!!, producing
                    // an opaque 500. Fail with a clear 400 instead.
                    throw IllegalArgumentException("Diffing is only supported for JSON resources.")
                }
            }
        }

        logger.debug("Open databases after: ${DatabasesInternals.getOpenDatabases()}")
        return requireNotNull(diffString)
    }

    private data class PendingCache(val target: Path, val content: String, val incarnation: Long)

    /** Publish only after HTTP completion; a cancelled response must leave no files. */
    private fun publishCache(database: String, resource: String, cache: PendingCache, work: DiffReadWork) {
        if (work.isCancelled) return
        try {
            openJsonDatabase(location.resolve(database)).use { db ->
                db.beginResourceSession(resource).use { session ->
                    (session as InternalResourceSession<*, *>).commitLock.withLock {
                        if (session.resourceConfig.incarnationId == cache.incarnation && !work.isCancelled) {
                            writeDiffFileAtomically(cache.target, cache.content, cache.incarnation, work)
                        }
                    }
                }
            }
        } catch (e: Exception) {
            logger.warn("Could not publish completed diff cache", e)
        }
    }

    internal fun diffForCurrentIncarnation(
        resourceSession: JsonResourceSession,
        databaseName: String,
        resourceName: String,
        firstRevision: Int,
        secondRevision: Int,
        includeData: Boolean,
        cacheable: Boolean,
        work: DiffReadWork? = null,
        deferCache: ((Path, String, Long) -> Unit)? = null,
        compute: () -> String
    ): String {
        val session = resourceSession as InternalResourceSession<*, *>
        val commitLock = session.commitLock
        val diffPath = resourceSession.resourceConfig.resource
            .resolve(ResourceConfiguration.ResourcePaths.UPDATE_OPERATIONS.path)
            .resolve("diffFromRev${firstRevision}toRev${secondRevision}.json")
        val enrichedPath = diffPath.resolveSibling("diffFromRev${firstRevision}toRev${secondRevision}-enriched.json")
        for (attempt in 0..1) {
            val incarnationId = commitLock.withLock {
                session.assertAccess(firstRevision)
                session.assertAccess(secondRevision)
                resourceSession.resourceConfig.incarnationId
            }
            val result = run {
                val cached = if (!cacheable) null else if (includeData) {
                    readValidPublicDiffFile(enrichedPath, databaseName, resourceName, incarnationId,
                        firstRevision, secondRevision, work)
                } else {
                    readPublicCompactSidecar(diffPath, resourceSession, databaseName, resourceName,
                        firstRevision, secondRevision, work)
                }
                val result = cached ?: compute()
                commitLock.withLock {
                    if (resourceSession.resourceConfig.incarnationId != incarnationId) {
                        null
                    } else {
                        if (cacheable && includeData && cached == null) {
                            if (deferCache == null) writeDiffFileAtomically(enrichedPath, result, incarnationId)
                            else deferCache(enrichedPath, result, incarnationId)
                        }
                        result
                    }
                }
            }
            if (result != null) {
                return result
            }
        }
        throw IllegalStateException("Resource history changed repeatedly while computing the diff")
    }

    /** Filter or enrich one validated sidecar without reopening it or owning an untracked reader. */
    private fun computeFlatDiff(
        resourceSession: JsonResourceSession,
        databaseName: String,
        resourceName: String,
        firstRevision: Int,
        secondRevision: Int,
        diffPath: Path,
        startNode: Long,
        maxDepth: Long,
        includeData: Boolean,
        sidecarEligible: Boolean,
        work: DiffReadWork
    ): String {
        if (sidecarEligible && resourceSession.resourceConfig.areDeweyIDsStored) {
            val document = readValidSidecar(diffPath, resourceSession, databaseName, resourceName,
                firstRevision, secondRevision, work)
            if (document != null) {
                try {
                    work.track(resourceSession.beginNodeReadOnlyTrx(secondRevision)).use { reader ->
                        return useUpdateOperations(reader, resourceSession, startNode, databaseName, resourceName,
                            firstRevision, secondRevision, maxDepth, includeData, document, work)
                    }
                } catch (e: DiffReadCancelledException) {
                    throw e
                } catch (e: RuntimeException) {
                    logger.warn("Could not use internal diff sidecar $diffPath — recomputing.", e)
                }
            }
        }
        return BasicJsonDiff(databaseName, work).generateDiff(
            resourceSession, firstRevision, secondRevision, startNode, maxDepth, includeData
        )
    }

    /**
     * Reads the internal commit sidecar with its full storage contract. Besides strict JSON, this
     * verifies resource/revision/incarnation identity, operation schema, optional Dewey metadata,
     * operation count, and the semantic SHA-256 digest. A syntactically valid truncated sidecar therefore
     * cannot be served or used as the basis for filtering/enrichment.
     */
    private fun readValidSidecar(
        diffFilePath: Path,
        resourceSession: JsonResourceSession,
        expectedDatabase: String,
        resourceName: String,
        firstRevisionNumber: Int,
        secondRevisionNumber: Int,
        work: DiffReadWork? = null
    ): JsonObject? {
        work?.check()
        if (!Files.exists(diffFilePath)) {
            return null
        }

        return try {
            val document = JsonDiffSidecar.read(
                diffFilePath,
                resourceName,
                resourceSession.resourceConfig.incarnationId,
                firstRevisionNumber,
                secondRevisionNumber,
                resourceSession.resourceConfig.areDeweyIDsStored
            )
            if (!hasStringValue(document, "database", expectedDatabase)) {
                throw IllegalStateException("Internal diff sidecar database identity does not match its path")
            }
            document
        } catch (e: Exception) {
            logger.warn("Internal diff sidecar $diffFilePath is invalid — recomputing the public diff.", e)
            null
        } finally {
            work?.fileRead(diffFilePath.fileName.toString())
        }
    }

    /**
     * Converts a validated internal sidecar into the public compact representation. Integrity
     * metadata is deliberately removed from the in-memory tree only; the immutable sidecar on
     * disk remains untouched.
     */
    private fun readPublicCompactSidecar(
        diffFilePath: Path,
        resourceSession: JsonResourceSession,
        databaseName: String,
        resourceName: String,
        firstRevisionNumber: Int,
        secondRevisionNumber: Int,
        work: DiffReadWork?
    ): String? {
        val document = readValidSidecar(
            diffFilePath,
            resourceSession,
            databaseName,
            resourceName,
            firstRevisionNumber,
            secondRevisionNumber,
            work
        ) ?: return null

        document.remove(JsonDiffSidecar.INCARNATION_ID_FIELD)
        document.remove(JsonDiffIntegrity.FORMAT_VERSION_FIELD)
        document.remove(JsonDiffIntegrity.OPERATION_COUNT_FIELD)
        document.remove(JsonDiffIntegrity.OPERATIONS_DIGEST_FIELD)
        return document.toString()
    }

    /**
     * Reads the REST-owned enriched cache: a public diff plus internal incarnation identity, without
     * the compact sidecar's integrity envelope. Require exactly one strict JSON object, matching
     * identity, and a diffs array. Strip the incarnation id and reject integrity fields before serving.
     */
    private fun readValidPublicDiffFile(
        diffFilePath: Path,
        expectedDatabase: String,
        expectedResource: String,
        expectedIncarnationId: Long,
        expectedOldRevision: Int,
        expectedNewRevision: Int,
        work: DiffReadWork?
    ): String? {
        work?.check()
        if (!Files.exists(diffFilePath)) {
            return null
        }

        return try {
            val document = Files.newBufferedReader(diffFilePath, StandardCharsets.UTF_8).use { bufferedReader ->
                JsonReader(bufferedReader).use { reader ->
                    reader.strictness = Strictness.STRICT
                    if (reader.peek() == JsonToken.END_DOCUMENT) {
                        throw IllegalStateException("Public diff cache is empty")
                    }
                    val root = JsonParser.parseReader(reader)
                    if (reader.peek() != JsonToken.END_DOCUMENT || !root.isJsonObject) {
                        throw IllegalStateException("Public diff cache is not one JSON object")
                    }
                    root.asJsonObject
                }
            }

            if (!hasStringValue(document, "database", expectedDatabase)
                || !hasStringValue(document, "resource", expectedResource)
                || !JsonDiffSidecar.hasIncarnationId(document, expectedIncarnationId)
                || !hasIntValue(document, "old-revision", expectedOldRevision)
                || !hasIntValue(document, "new-revision", expectedNewRevision)
                || document.get("diffs")?.isJsonArray != true
                || document.has(JsonDiffIntegrity.FORMAT_VERSION_FIELD)
                || document.has(JsonDiffIntegrity.OPERATION_COUNT_FIELD)
                || document.has(JsonDiffIntegrity.OPERATIONS_DIGEST_FIELD)
            ) {
                throw IllegalStateException("Public diff cache has invalid identity or shape")
            }

            document.remove(JsonDiffSidecar.INCARNATION_ID_FIELD)
            document.toString()
        } catch (e: Exception) {
            logger.warn("Public diff cache $diffFilePath is invalid — recomputing.", e)
            null
        } finally {
            work?.fileRead(diffFilePath.fileName.toString())
        }
    }

    private fun hasStringValue(document: JsonObject, name: String, expected: String): Boolean {
        val value = document.get(name)
        return value != null && value.isJsonPrimitive && value.asJsonPrimitive.isString
                && value.asString == expected
    }

    private fun hasIntValue(document: JsonObject, name: String, expected: Int): Boolean {
        val value = document.get(name)
        if (value == null || !value.isJsonPrimitive || !value.asJsonPrimitive.isNumber) {
            return false
        }
        return value.asString.toIntOrNull() == expected
    }

    /**
     * Persists a computed diff next to the regular pre-computed diff files: write to a temp file
     * in the same directory, then move it into place atomically, so concurrent readers never see
     * a partially written file. Failures are logged and swallowed — persisting is best-effort and
     * must not fail the request being served.
     */
    private fun writeDiffFileAtomically(target: Path, content: String, incarnationId: Long, work: DiffReadWork? = null) {
        try {
            JsonDiffSidecar.writeAtomically(target, content, incarnationId)
            work?.fileWritten()
        } catch (e: IOException) {
            logger.warn("Could not persist diff file $target — serving the computed diff anyway.", e)
        }
    }

    private fun useUpdateOperations(
        rtx: JsonNodeReadOnlyTrx,
        resourceSession: JsonResourceSession,
        startNodeKeyAsLong: Long,
        databaseName: String,
        resourceName: String,
        firstRevisionNumber: Int,
        secondRevisionNumber: Int,
        maxDepthAsLong: Long,
        includeData: Boolean,
        document: JsonObject,
        work: DiffReadWork
    ): String {
        val rootDeweyId = if (rtx.moveTo(startNodeKeyAsLong)) {
            rtx.deweyID
        } else {
            // A requested subtree root can itself be deleted or replaced, so its key may be
            // absent from the new revision used to hydrate inserts/replacements. Resolve the
            // filtering anchor in the old revision instead of silently filtering from the
            // document root left behind by a failed move.
            work.track(resourceSession.beginNodeReadOnlyTrx(firstRevisionNumber)).use { oldRtx ->
                if (!oldRtx.moveTo(startNodeKeyAsLong)) {
                    throw IllegalStateException(
                        "Diff start node $startNodeKeyAsLong exists in neither requested revision"
                    )
                }
                oldRtx.deweyID
            }
        }
        val metaInfo = createMetaInfo(
            databaseName,
            resourceName,
            firstRevisionNumber,
            secondRevisionNumber
        )

        val diffs = metaInfo.getAsJsonArray("diffs")
        val selected = ArrayList<Pair<SirixDeweyID, JsonObject>>()
        for (element in document.getAsJsonArray("diffs")) {
            work.check()
            val operation = element.asJsonObject
            // The sidecar validator guarantees exactly one supported operation.
            val payload = operation.entrySet().iterator().next().value.asJsonObject
            val id = SirixDeweyID(payload.get("deweyID").asString)
            if (payload.get("type")?.asString == "jsonFragment" &&
                (operation.has("insert") || operation.has("replace"))) {
                // A schema-valid cache can still reference a missing fragment. Validate every
                // fragment even when excluded by the range, matching the flat API's fallback.
                val nodeKey = (payload.get("newNodeKey") ?: payload.get("nodeKey")).asLong
                if (!rtx.moveTo(nodeKey)) {
                    throw IllegalStateException("Cached diff references missing node $nodeKey")
                }
                if (includeData && id.isDescendantOrSelfOf(rootDeweyId) &&
                    id.level - rootDeweyId.level <= maxDepthAsLong) {
                    // Closing a StringWriter has no effect, so it needs no scope.
                    val writer = StringWriter()
                    JsonSerializer.Builder(rtx, writer).startNodeKey(nodeKey).build().call()
                    payload.addProperty("data", writer.toString())
                } else if (!includeData) {
                    payload.remove("data")
                }
            }
            if (id.isDescendantOrSelfOf(rootDeweyId) && id.level - rootDeweyId.level <= maxDepthAsLong) {
                selected.add(id to operation)
            }
        }
        selected.sortBy { it.first }
        for ((_, operation) in selected) {
            work.check()
            diffs.add(operation)
        }
        return metaInfo.toString()
    }

    private fun openDatabase(databaseName: String): Database<*> {
        @Suppress("WHEN_ENUM_CAN_BE_NULL_IN_JAVA")
        return when (getDatabaseType(location.resolve(databaseName).toAbsolutePath())) {
            DatabaseType.JSON -> openJsonDatabase(location.resolve(databaseName))
            DatabaseType.XML -> openXmlDatabase(location.resolve(databaseName))
        }
    }

    private fun createMetaInfo(
        databaseName: String, resourceName: String, oldRevision: Int,
        newRevision: Int
    ): JsonObject {
        val json = JsonObject()
        json.addProperty("database", databaseName)
        json.addProperty("resource", resourceName)
        json.addProperty("old-revision", oldRevision)
        json.addProperty("new-revision", newRevision)
        val diffsArray = JsonArray()
        json.add("diffs", diffsArray)
        return json
    }
}
