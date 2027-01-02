package io.sirix.rest.crud.json

import com.google.gson.Strictness
import com.google.gson.stream.JsonReader
import com.google.gson.stream.JsonToken
import io.netty.handler.codec.http.HttpResponseStatus
import io.vertx.core.buffer.Buffer
import io.vertx.ext.web.RoutingContext
import io.vertx.kotlin.coroutines.coAwait
import io.sirix.access.DatabaseType
import io.sirix.access.Databases
import io.sirix.access.trx.node.CommittedWriter
import io.sirix.api.json.JsonNodeTrx
import io.sirix.rest.crud.AbstractUpdateHandler
import io.sirix.rest.crud.SirixDBUser
import io.sirix.rest.crud.beginSessionOrNotFound
import io.sirix.rest.crud.openDatabaseOrRefuse
import io.sirix.rest.crud.readingBody
import io.sirix.rest.crud.checkWritePrecondition
import io.sirix.rest.crud.getCommitTimestamp
import io.sirix.rest.crud.json.JsonInsertionMode.Companion.getInsertionModeByName
import io.sirix.service.json.JsonNumber
import io.sirix.service.json.serialize.JsonSerializer
import io.sirix.service.json.shredder.JsonShredder
import java.io.ByteArrayOutputStream
import java.io.IOException
import java.nio.file.Path
import java.util.Locale
import io.sirix.rest.crud.moveToOrNotFound


/**
 * The insertion modes of a JSON update. A mode only stages its change; [stage] reads the whole body, so
 * nothing is staged for good before the body is known to be one complete document (REST-231).
 */
@Suppress("unused")
enum class JsonInsertionMode {
    ASFIRSTCHILD {
        override fun insertSubtree(wtx: JsonNodeTrx, jsonReader: JsonReader) {
            wtx.insertSubtreeAsFirstChild(jsonReader, JsonNodeTrx.Commit.NO)
        }

        override fun insertString(wtx: JsonNodeTrx, value: String) {
            wtx.insertStringValueAsFirstChild(value)
        }

        override fun insertNumber(wtx: JsonNodeTrx, value: Number) {
            wtx.insertNumberValueAsFirstChild(value)
        }

        override fun insertNull(wtx: JsonNodeTrx) {
            wtx.insertNullValueAsFirstChild()
        }

        override fun insertBoolean(wtx: JsonNodeTrx, value: Boolean) {
            wtx.insertBooleanValueAsFirstChild(value)
        }
    },
    ASRIGHTSIBLING {
        override fun insertSubtree(wtx: JsonNodeTrx, jsonReader: JsonReader) {
            wtx.insertSubtreeAsRightSibling(jsonReader, JsonNodeTrx.Commit.NO)
        }

        override fun insertString(wtx: JsonNodeTrx, value: String) {
            wtx.insertStringValueAsRightSibling(value)
        }

        override fun insertNumber(wtx: JsonNodeTrx, value: Number) {
            wtx.insertNumberValueAsRightSibling(value)
        }

        override fun insertNull(wtx: JsonNodeTrx) {
            wtx.insertNullValueAsRightSibling()
        }

        override fun insertBoolean(wtx: JsonNodeTrx, value: Boolean) {
            wtx.insertBooleanValueAsRightSibling(value)
        }
    },
    ASLEFTSIBLING {
        override fun insertSubtree(wtx: JsonNodeTrx, jsonReader: JsonReader) {
            wtx.insertSubtreeAsLeftSibling(jsonReader, JsonNodeTrx.Commit.NO)
        }

        override fun insertString(wtx: JsonNodeTrx, value: String) {
            wtx.insertStringValueAsLeftSibling(value)
        }

        override fun insertNumber(wtx: JsonNodeTrx, value: Number) {
            wtx.insertNumberValueAsLeftSibling(value)
        }

        override fun insertNull(wtx: JsonNodeTrx) {
            wtx.insertNullValueAsLeftSibling()
        }

        override fun insertBoolean(wtx: JsonNodeTrx, value: Boolean) {
            wtx.insertBooleanValueAsLeftSibling(value)
        }
    };

    /**
     * Applies the one document [jsonReader] holds at the cursor and commits nothing.
     *
     * @throws IOException if the input is not exactly one JSON document
     */
    fun stage(wtx: JsonNodeTrx, jsonReader: JsonReader) {
        when (jsonReader.peek()) {
            JsonToken.BEGIN_ARRAY, JsonToken.BEGIN_OBJECT -> insertSubtree(wtx, jsonReader)
            JsonToken.STRING -> insertString(wtx, jsonReader.nextString())
            JsonToken.NUMBER -> insertNumber(wtx, JsonNumber.stringToNumber(jsonReader.nextString()))
            JsonToken.BOOLEAN -> insertBoolean(wtx, jsonReader.nextBoolean())
            else -> {
                // A document starts with nothing else but null; the strict reader refuses the rest.
                jsonReader.nextNull()
                insertNull(wtx)
            }
        }
        jsonReader.peek()
    }

    protected abstract fun insertSubtree(wtx: JsonNodeTrx, jsonReader: JsonReader)

    protected abstract fun insertString(wtx: JsonNodeTrx, value: String)

    protected abstract fun insertNumber(wtx: JsonNodeTrx, value: Number)

    protected abstract fun insertNull(wtx: JsonNodeTrx)

    protected abstract fun insertBoolean(wtx: JsonNodeTrx, value: Boolean)

    companion object {
        fun getInsertionModeByName(name: String) = valueOf(name.uppercase(Locale.getDefault()))
    }
}

class JsonUpdate(location: Path) :
    AbstractUpdateHandler(location) {

    override suspend fun update(
        databaseName: String, resPathName: String, nodeId: Long?, insertionMode: String?,
        document: Buffer, ctx: RoutingContext
    ) {
        val vertxContext = ctx.vertx().orCreateContext

        vertxContext.executeBlocking {
            val sirixDBUser = SirixDBUser.create(ctx)
            val dbFile = location.resolve(databaseName)

            var body: Buffer? = null
            val database = openDatabaseOrRefuse(dbFile, DatabaseType.JSON, HttpResponseStatus.UNSUPPORTED_MEDIA_TYPE) {
                Databases.openJsonDatabase(dbFile, sirixDBUser)
            }

            database.use {
                val manager = database.beginSessionOrNotFound(resPathName)

                manager.use {
                    val commitMessage = ctx.queryParam("commitMessage").getOrNull(0)
                    val commitTimestamp = getCommitTimestamp(ctx, manager.resourceConfig)
                    // The insertion mode is part of the request's shape: an absent or unknown one is
                    // refused before the writer is admitted and before the precondition is read.
                    if (insertionMode == null) {
                        throw IllegalArgumentException("Insertion mode must be given.")
                    }
                    val insertionModeByName = getInsertionModeByName(insertionMode)
                    val wtx = manager.beginNodeTrx()
                    // The head this writer published.
                    var revision = -1
                    val maxNodeKey = wtx.use {
                        // REST-204: after writer admission, before any mutation. A supplied
                        // precondition is evaluated first, so a node that no longer exists answers
                        // 412; without one the absent node keeps its 404.
                        checkWritePrecondition(ctx.request(), wtx, writeTarget(wtx, nodeId, insertionModeByName.name))
                        if (nodeId != null) {
                            wtx.moveToOrNotFound(nodeId)
                        }

                        if (wtx.isDocumentRoot && wtx.hasFirstChild()) {
                            wtx.moveToFirstChild()
                        }

                        readingBody {
                            val jsonReader = JsonShredder.createStringReader(document.toString(Charsets.UTF_8))
                            jsonReader.strictness = Strictness.STRICT
                            insertionModeByName.stage(wtx, jsonReader)
                        }
                        wtx.commit(commitMessage, commitTimestamp)

                        val maxNodeKey = wtx.maxNodeKey
                        // TXN-307: the insertion is committed, so a close that fails does not fail the request.
                        revision = CommittedWriter.close(wtx)
                        maxNodeKey
                    }

                    if (maxNodeKey <= MAX_ECHOED_NODE_KEY) {
                        val out = ByteArrayOutputStream()
                        val serializerBuilder = JsonSerializer.newBuilder(manager, out, revision)
                        val serializer = serializerBuilder.build()

                        body = JsonSerializeHelper().serialize(
                            serializer,
                            out,
                            ctx,
                            manager,
                            intArrayOf(revision)
                        )
                    }
                    putPublishedToken(ctx, manager.resourceConfig, revision)
                }
            }

            if (body != null) {
                ctx.response().end(body)
            } else {
                ctx.response().end()
            }
        }.coAwait()
    }
}
