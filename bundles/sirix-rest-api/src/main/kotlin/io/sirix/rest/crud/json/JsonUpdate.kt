package io.sirix.rest.crud.json

import com.google.gson.stream.JsonReader
import com.google.gson.stream.JsonToken
import io.vertx.core.buffer.Buffer
import io.vertx.ext.web.RoutingContext
import io.sirix.access.Databases
import io.sirix.access.trx.node.CommittedWriter
import io.sirix.api.json.JsonNodeTrx
import io.sirix.rest.crud.AbstractUpdateHandler
import io.sirix.rest.crud.SirixDBUser
import io.sirix.rest.crud.beginSessionOrNotFound
import io.sirix.rest.crud.openDatabaseOrNotFound
import io.sirix.rest.crud.WriteTurns
import io.sirix.rest.crud.stageAt
import io.sirix.rest.crud.checkWritePrecondition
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
 * The insertion modes of a JSON update. A mode only stages its change; [JsonUpdate] commits it, with the
 * commit metadata of the request (REST-223).
 *
 * @property parameter the value of the parameter `insert`, as the description of the API writes it
 */
@Suppress("unused")
enum class JsonInsertionMode(val parameter: String) {
    ASFIRSTCHILD("asFirstChild") {
        override fun insertSubtree(wtx: JsonNodeTrx, jsonReader: JsonReader) {
            wtx.insertSubtreeAsFirstChild(jsonReader, JsonNodeTrx.Commit.NO)
        }

        override fun insertString(wtx: JsonNodeTrx, jsonReader: JsonReader) {
            wtx.insertStringValueAsFirstChild(jsonReader.nextString())
        }

        override fun insertNumber(wtx: JsonNodeTrx, jsonReader: JsonReader) {
            wtx.insertNumberValueAsFirstChild(JsonNumber.stringToNumber(jsonReader.nextString()))
        }

        override fun insertNull(wtx: JsonNodeTrx, jsonReader: JsonReader) {
            jsonReader.nextNull()
            wtx.insertNullValueAsFirstChild()
        }

        override fun insertBoolean(wtx: JsonNodeTrx, jsonReader: JsonReader) {
            wtx.insertBooleanValueAsFirstChild(jsonReader.nextBoolean())
        }
    },
    ASRIGHTSIBLING("asRightSibling") {
        override fun insertSubtree(wtx: JsonNodeTrx, jsonReader: JsonReader) {
            wtx.insertSubtreeAsRightSibling(jsonReader, JsonNodeTrx.Commit.NO)
        }

        override fun insertString(wtx: JsonNodeTrx, jsonReader: JsonReader) {
            wtx.insertStringValueAsRightSibling(jsonReader.nextString())
        }

        override fun insertNumber(wtx: JsonNodeTrx, jsonReader: JsonReader) {
            wtx.insertNumberValueAsRightSibling(JsonNumber.stringToNumber(jsonReader.nextString()))
        }

        override fun insertNull(wtx: JsonNodeTrx, jsonReader: JsonReader) {
            jsonReader.nextNull()
            wtx.insertNullValueAsRightSibling()
        }

        override fun insertBoolean(wtx: JsonNodeTrx, jsonReader: JsonReader) {
            wtx.insertBooleanValueAsRightSibling(jsonReader.nextBoolean())
        }
    },
    ASLEFTSIBLING("asLeftSibling") {
        override fun insertSubtree(wtx: JsonNodeTrx, jsonReader: JsonReader) {
            wtx.insertSubtreeAsLeftSibling(jsonReader, JsonNodeTrx.Commit.NO)
        }

        override fun insertString(wtx: JsonNodeTrx, jsonReader: JsonReader) {
            wtx.insertStringValueAsLeftSibling(jsonReader.nextString())
        }

        override fun insertNumber(wtx: JsonNodeTrx, jsonReader: JsonReader) {
            wtx.insertNumberValueAsLeftSibling(JsonNumber.stringToNumber(jsonReader.nextString()))
        }

        override fun insertNull(wtx: JsonNodeTrx, jsonReader: JsonReader) {
            jsonReader.nextNull()
            wtx.insertNullValueAsLeftSibling()
        }

        override fun insertBoolean(wtx: JsonNodeTrx, jsonReader: JsonReader) {
            wtx.insertBooleanValueAsLeftSibling(jsonReader.nextBoolean())
        }
    };

    abstract fun insertSubtree(wtx: JsonNodeTrx, jsonReader: JsonReader)

    abstract fun insertString(wtx: JsonNodeTrx, jsonReader: JsonReader)

    abstract fun insertNumber(wtx: JsonNodeTrx, jsonReader: JsonReader)

    abstract fun insertNull(wtx: JsonNodeTrx, jsonReader: JsonReader)

    abstract fun insertBoolean(wtx: JsonNodeTrx, jsonReader: JsonReader)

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
        val json = textOf(document)

        WriteTurns.inTurn(location.resolve(databaseName).resolve(resPathName)) {
            val sirixDBUser = SirixDBUser.create(ctx)
            val dbFile = location.resolve(databaseName)

            var body: Buffer? = null
            val database = openDatabaseOrNotFound(dbFile) { Databases.openJsonDatabase(dbFile, sirixDBUser) }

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

                        stageAt(wtx, insertionModeByName.parameter) { insert(insertionModeByName, wtx, json) }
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
        }
    }

    /**
     * Inserts the one JSON document that [body] holds at the cursor, without a commit.
     *
     * @throws IllegalArgumentException (400) if the body is anything else than one JSON document (TXN-921)
     */
    private fun insert(insertionMode: JsonInsertionMode, wtx: JsonNodeTrx, body: String) {
        try {
            val jsonReader = JsonShredder.createStringReader(body)
            when (jsonReader.peek()) {
                JsonToken.BEGIN_ARRAY, JsonToken.BEGIN_OBJECT -> insertionMode.insertSubtree(wtx, jsonReader)
                else -> {
                    insertScalar(insertionMode, wtx, jsonReader)
                    // Refuses what follows the scalar; the insert of a subtree does so itself.
                    jsonReader.peek()
                }
            }
        } catch (failure: Exception) {
            // The store can fail with an IOException, too, so the text decides whose fault it is.
            val syntaxError = syntaxErrorOf(body) ?: throw failure
            throw IllegalArgumentException("The request body is not JSON: ${syntaxError.message}", failure)
        }
    }

    private fun syntaxErrorOf(body: String): IOException? =
        try {
            val jsonReader = JsonShredder.createStringReader(body)
            jsonReader.skipValue()
            jsonReader.peek()
            null
        } catch (error: IOException) {
            error
        }

    /** Inserts a single scalar payload (string/number/boolean/null) at the cursor. */
    private fun insertScalar(insertionMode: JsonInsertionMode, wtx: JsonNodeTrx, jsonReader: JsonReader) {
        when (jsonReader.peek()) {
            JsonToken.STRING -> insertionMode.insertString(wtx, jsonReader)
            JsonToken.NULL -> insertionMode.insertNull(wtx, jsonReader)
            JsonToken.NUMBER -> insertionMode.insertNumber(wtx, jsonReader)
            JsonToken.BOOLEAN -> insertionMode.insertBoolean(wtx, jsonReader)
            else -> throw IllegalStateException("Unsupported JSON token for scalar insertion: ${jsonReader.peek()}")
        }
    }
}
