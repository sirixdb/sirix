package io.sirix.rest.crud.json

import com.google.gson.Strictness
import com.google.gson.stream.JsonReader
import com.google.gson.stream.JsonToken
import io.netty.handler.codec.http.HttpResponseStatus
import io.sirix.access.DatabaseType
import io.sirix.rest.crud.malformedBody
import io.sirix.rest.crud.openDatabaseOrRefuse
import io.sirix.rest.crud.readingBody
import io.vertx.core.buffer.Buffer
import io.vertx.core.parsetools.JsonParser
import io.vertx.ext.auth.User as VertxUser
import io.vertx.ext.web.RoutingContext
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.kotlin.coroutines.dispatcher
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import io.sirix.access.DatabaseConfiguration
import io.sirix.access.Databases
import io.sirix.access.ResourceConfiguration
import io.sirix.access.ReplacementNames
import io.sirix.access.ValidTimeConfig
import io.sirix.access.User
import io.sirix.api.Database
import io.sirix.api.json.JsonNodeTrx
import io.sirix.api.json.JsonResourceSession
import io.sirix.query.json.CreationIndexes
import io.sirix.query.json.NameIndexes
import io.sirix.rest.KotlinJsonStreamingShredder
import io.sirix.rest.crud.AbstractCreateHandler
import io.sirix.rest.crud.AbstractCreateHandler.Companion.requestedDescendantCounts
import io.sirix.rest.crud.AbstractCreateHandler.Companion.requestedHashKind
import io.sirix.rest.crud.CreatePreconditions
import io.sirix.rest.crud.ImportedResource
import io.sirix.rest.crud.requestedCommitTimestamp
import io.sirix.rest.crud.SirixDBUser
import io.sirix.service.json.JsonNumber
import io.sirix.service.json.serialize.JsonSerializer
import java.io.ByteArrayOutputStream
import java.io.File
import java.nio.file.Files
import java.nio.file.Path



class JsonCreate(
    location: Path
) : AbstractCreateHandler<JsonResourceSession>(location) {
    
    companion object {
        /**
         * Enable debug tracing via system property: -Dsirix.shredder.debug=true
         * Or environment variable: SIRIX_SHREDDER_DEBUG=true
         */
        private val DEBUG_ENABLED: Boolean = System.getProperty("sirix.shredder.debug")?.toBoolean()
            ?: System.getenv("SIRIX_SHREDDER_DEBUG")?.toBoolean()
            ?: false
        
        private val DEBUG_LOG_PATH: String = System.getProperty("sirix.shredder.debug.logfile")
            ?: System.getenv("SIRIX_SHREDDER_DEBUG_LOGFILE")
            ?: "sirix-shredder-debug.log"
        
        private val logFile by lazy { if (DEBUG_ENABLED) File(DEBUG_LOG_PATH) else null }
        
        private inline fun debugLog(msg: String, data: () -> Map<String, Any?> = { emptyMap() }) {
            if (!DEBUG_ENABLED) return
            try {
                val dataMap = data()
                val json = """{"message":"$msg","data":${dataMap.entries.joinToString(",", "{", "}") { "\"${it.key}\":${when(val v = it.value) { is String -> "\"$v\""; null -> "null"; else -> v.toString() }}"}}, "timestamp":${System.currentTimeMillis()}}"""
                logFile?.appendText(json + "\n")
                System.err.println("DEBUG: $msg $dataMap")
            } catch (e: Exception) { System.err.println("DEBUG LOG FAILED: ${e.message}") }
        }
    }
    
    override suspend fun insertResource(
        dbFile: Path, resPathName: String,
        ctx: RoutingContext
    ) {
        // #region debug trace
        debugLog("insertResource_entry") { mapOf("dbFile" to dbFile.toString(), "resPathName" to resPathName) }
        // #endregion
        // Request is already paused by AbstractCreateHandler.shredder

        withContext(Dispatchers.IO) {
            var body: Buffer? = null
            var created = false
            val sirixDBUser = SirixDBUser.create(ctx)
            val database = openDatabaseOrRefuse(dbFile, DatabaseType.JSON, HttpResponseStatus.UNSUPPORTED_MEDIA_TYPE) {
                Databases.openJsonDatabase(dbFile, sirixDBUser)
            }

            database.use {
                val commitTimestampAsString = ctx.queryParam("commitTimestamp").getOrNull(0)
                val hashKind = requestedHashKind(ctx)
                val descendantCounts = requestedDescendantCounts(ctx)
                val useDeweyIDs = ctx.queryParam("useDeweyIDs").getOrNull(0)?.toBoolean() ?: false

                // Valid time configuration for bitemporal queries
                val validFromPath = ctx.queryParam("validFromPath").getOrNull(0)
                val validToPath = ctx.queryParam("validToPath").getOrNull(0)
                val useConventionalValidTime = ctx.queryParam("useConventionalValidTime").getOrNull(0)?.toBoolean() ?: false

                val validTimeConfig = when {
                    useConventionalValidTime -> ValidTimeConfig.withConventionalPaths()
                    validFromPath != null && validToPath != null -> ValidTimeConfig.withPaths(validFromPath, validToPath)
                    else -> null
                }

                // One configuration per target name: a replacement writes under its staging name
                // and is published over the target atomically (TXN-405).
                val resConfigOf: (String) -> ResourceConfiguration = { name ->
                    val resConfigBuilder = ResourceConfiguration.Builder(name)
                        .useDeweyIDs(useDeweyIDs)
                        .hashType(hashKind)
                        .descendantCounts(descendantCounts)
                        .customCommitTimestamps(commitTimestampAsString != null)

                    if (validTimeConfig != null) {
                        resConfigBuilder.validTimeConfig(validTimeConfig)
                    }
                    resConfigBuilder.build()
                }

                val preconditions = CreatePreconditions.of(ctx)
                createAndWriteResource(
                    database,
                    resConfigOf,
                    resPathName,
                    ctx.get<VertxUser>("user")!!,
                    ctx.pathParam("database")!!,
                    preconditions,
                    { isCreation -> created = isCreation }
                ) { target ->
                    val manager = database.beginResourceSession(target)

                    manager.use {
                        val imported = insertJsonSubtreeAsFirstChild(manager, ctx, dbFile.fileName.toString())

                        if (imported.maxNodeKey <= MAX_NODES_TO_SERIALIZE) {
                            body = serializeResource(manager, imported.revision, ctx)
                        }
                        putPublishedToken(ctx, manager.resourceConfig, imported.revision)
                    }
                }
            }

            // RFC 9110: a PUT that creates answers 201, one that replaces 200 (REST-217). The
            // status is set here because the serializer sets 200 for the body it writes.
            ctx.response().setStatusCode(if (created) 201 else 200)
            if (body != null) {
                ctx.response().end(body)
            } else {
                ctx.response().end()
            }
        }
    }

    /**
     * REST-221: every `nameIndex` value names one field that gets a name index; an empty value and
     * a value given twice are refused naming the parameter and the value.
     */
    override fun requireSupportedNameIndexes(ctx: RoutingContext) {
        requestedNameIndexFields(ctx)
    }

    private fun requestedNameIndexFields(ctx: RoutingContext): List<String> =
        NameIndexes.requireValidFields(ctx.queryParam(NAME_INDEX_PARAMETER), NAME_INDEX_PARAMETER)

    override fun openDatabase(dbFile: Path, user: User): Database<JsonResourceSession> =
        Databases.openJsonDatabase(dbFile, user)

    /**
     * Imports one staged upload of `POST /{database}`. The reader streams the file, so an upload is
     * never held in memory as a whole.
     */
    override fun insertUploadedResource(manager: JsonResourceSession, file: Path) {
        manager.beginNodeTrx().use { wtx ->
            readingBody {
                JsonReader(Files.newBufferedReader(file)).use { reader ->
                    reader.setStrictness(Strictness.STRICT)
                    when (reader.peek()) {
                        JsonToken.BEGIN_OBJECT, JsonToken.BEGIN_ARRAY ->
                            wtx.insertSubtreeAsFirstChild(reader, JsonNodeTrx.Commit.NO)
                        JsonToken.STRING -> wtx.insertStringValueAsFirstChild(reader.nextString())
                        JsonToken.NUMBER -> wtx.insertNumberValueAsFirstChild(JsonNumber.stringToNumber(reader.nextString()))
                        JsonToken.BOOLEAN -> wtx.insertBooleanValueAsFirstChild(reader.nextBoolean())
                        JsonToken.NULL -> {
                            reader.nextNull()
                            wtx.insertNullValueAsFirstChild()
                        }
                        else -> throw IllegalArgumentException("Upload must contain one complete JSON document")
                    }
                    require(reader.peek() == JsonToken.END_DOCUMENT) { "Upload must contain one complete JSON document" }
                }
            }
            wtx.commit()
        }
    }

    override fun serializeResource(
        manager: JsonResourceSession,
        revision: Int,
        routingContext: RoutingContext
    ): Buffer {
        val out = ByteArrayOutputStream()
        val serializerBuilder = JsonSerializer.newBuilder(manager, out, revision)
        val serializer = serializerBuilder.build()

        return JsonSerializeHelper().serialize(
            serializer,
            out,
            routingContext,
            manager,
            intArrayOf(revision)
        )
    }


    private suspend fun insertJsonSubtreeAsFirstChild(
        manager: JsonResourceSession,
        ctx: RoutingContext,
        databaseName: String
    ): ImportedResource {
        val commitMessage = ctx.queryParam("commitMessage").getOrNull(0)
        // Validated by handle before anything was touched (REST-221).
        val nameIndexFields = requestedNameIndexFields(ctx)
        val commitTimestamp = requestedCommitTimestamp(ctx)
        
        // Auto-commit every N nodes to keep memory bounded during large imports
        // Default: ~4.5M nodes - same as JsonShredderTest for Chicago dataset
        // Smaller values cause frequent commits which trigger cache eviction blocking
        val maxNodes = ctx.queryParam("maxNodes").getOrNull(0)?.toIntOrNull() ?: ((262_144 shl 4) + 262_144)

        val wtx = if (ReplacementNames.isStagedName(manager.resourceConfig.name)) {
            manager.beginNodeTrx()
        } else {
            manager.beginNodeTrx(maxNodes)
        }
        return wtx.use {
            // #region debug trace
            debugLog("insertJsonSubtreeAsFirstChild_entry") { mapOf("maxNodes" to maxNodes) }
            // #endregion
            
            // Switch to Vert.x event loop to set up parser handlers synchronously
            // This is critical: handlers MUST be attached BEFORE request.resume()
            withContext(ctx.vertx().dispatcher()) {
                val jsonParser = JsonParser.newParser(ctx.request())
                val shredder = KotlinJsonStreamingShredder(wtx, jsonParser, ctx.vertx(), ctx.request())
                // call() sets up handlers synchronously and returns a Future
                val future = shredder.call()
                // Resume request AFTER handlers are attached
                ctx.request().resume()
                // Await the future (suspends until processing is complete)
                try {
                    future.coAwait()
                } catch (e: Exception) {
                    throw malformedBody(e) ?: e
                }
            }
            // #region debug trace
            debugLog("shredder_completed")
            // #endregion
            // Auto-create the valid-time interval index and the requested name indexes (REST-221)
            // in the SAME transaction as the shred, so the commit below stores
            // the document and its indexes in one revision — as the JSONiq jn:store path does. The
            // valid-time part is a no-op when the resource has no valid-time configuration or the
            // index already exists; opt out with ?autoCreateValidTimeIndex=false.
            val autoCreateValidTimeIndex =
                ctx.queryParam("autoCreateValidTimeIndex").getOrNull(0)?.toBoolean() ?: true
            CreationIndexes.createBeforeCommit(manager, wtx, databaseName, autoCreateValidTimeIndex, nameIndexFields)
            wtx.commit(commitMessage, commitTimestamp)
            return@use ImportedResource(wtx.revisionNumber - 1, wtx.maxNodeKey)
        }
    }

    override fun createDatabase(dbConfig: DatabaseConfiguration?) {
        Databases.createJsonDatabase(dbConfig)
    }
}
