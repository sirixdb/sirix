package io.sirix.rest.crud.json

import com.google.gson.stream.JsonReader
import com.google.gson.stream.JsonToken
import io.vertx.core.buffer.Buffer
import io.vertx.ext.web.RoutingContext
import io.vertx.kotlin.coroutines.coAwait
import io.sirix.access.Databases
import io.sirix.access.trx.node.CommittedWriter
import io.sirix.access.trx.node.json.objectvalue.ArrayValue
import io.sirix.access.trx.node.json.objectvalue.BooleanValue
import io.sirix.access.trx.node.json.objectvalue.NullValue
import io.sirix.access.trx.node.json.objectvalue.NumberValue
import io.sirix.access.trx.node.json.objectvalue.ObjectRecordValue
import io.sirix.access.trx.node.json.objectvalue.ObjectValue
import io.sirix.access.trx.node.json.objectvalue.StringValue
import io.sirix.api.json.JsonNodeTrx
import io.sirix.rest.crud.AbstractUpdateHandler
import io.sirix.rest.crud.SirixDBUser
import io.sirix.rest.crud.beginSessionOrNotFound
import io.sirix.rest.crud.openDatabaseOrNotFound
import io.sirix.rest.crud.checkWritePrecondition
import io.sirix.rest.crud.json.JsonInsertionMode.Companion.getInsertionModeByName
import io.sirix.service.json.JsonNumber
import io.sirix.service.json.serialize.JsonSerializer
import io.sirix.service.json.shredder.JsonShredder
import java.io.ByteArrayOutputStream
import java.io.IOException
import java.nio.file.Path
import java.time.Instant
import java.util.Locale
import io.sirix.rest.crud.moveToOrNotFound


@Suppress("unused")
enum class JsonInsertionMode {
    ASFIRSTCHILD {
        override fun insertSubtree(
            wtx: JsonNodeTrx,
            jsonReader: JsonReader,
            commitMessage: String?,
            commitTimestamp: Instant?
        ) {
            wtx.insertSubtreeAsFirstChild(jsonReader, JsonNodeTrx.Commit.NO)
            wtx.commit(commitMessage, commitTimestamp)
        }

        override fun insertString(
            wtx: JsonNodeTrx,
            jsonReader: JsonReader,
            commitMessage: String?,
            commitTimestamp: Instant?
        ) {
            wtx.insertStringValueAsFirstChild(jsonReader.nextString())
            wtx.commit(commitMessage, commitTimestamp)
        }

        override fun insertNumber(
            wtx: JsonNodeTrx,
            jsonReader: JsonReader,
            commitMessage: String?,
            commitTimestamp: Instant?
        ) {
            wtx.insertNumberValueAsFirstChild(JsonNumber.stringToNumber(jsonReader.nextString()))
            wtx.commit(commitMessage, commitTimestamp)
        }

        override fun insertNull(
            wtx: JsonNodeTrx,
            jsonReader: JsonReader,
            commitMessage: String?,
            commitTimestamp: Instant?
        ) {
            jsonReader.nextNull()
            wtx.insertNullValueAsFirstChild()
            wtx.commit(commitMessage, commitTimestamp)
        }

        override fun insertBoolean(
            wtx: JsonNodeTrx,
            jsonReader: JsonReader,
            commitMessage: String?,
            commitTimestamp: Instant?
        ) {
            wtx.insertBooleanValueAsFirstChild(jsonReader.nextBoolean())
            wtx.commit(commitMessage, commitTimestamp)
        }

        override fun insertObjectRecord(
            wtx: JsonNodeTrx,
            jsonReader: JsonReader,
            commitMessage: String?,
            commitTimestamp: Instant?
        ) {
            wtx.insertObjectRecordAsFirstChild(jsonReader.nextName(), getObjectRecordValue(jsonReader))
            wtx.commit(commitMessage, commitTimestamp)
        }
    },
    ASRIGHTSIBLING {
        override fun insertSubtree(
            wtx: JsonNodeTrx,
            jsonReader: JsonReader,
            commitMessage: String?,
            commitTimestamp: Instant?
        ) {
            wtx.insertSubtreeAsRightSibling(jsonReader, JsonNodeTrx.Commit.NO)
            wtx.commit(commitMessage, commitTimestamp)
        }

        override fun insertString(
            wtx: JsonNodeTrx,
            jsonReader: JsonReader,
            commitMessage: String?,
            commitTimestamp: Instant?
        ) {
            wtx.insertStringValueAsRightSibling(jsonReader.nextString())
            wtx.commit(commitMessage, commitTimestamp)
        }

        override fun insertNumber(
            wtx: JsonNodeTrx,
            jsonReader: JsonReader,
            commitMessage: String?,
            commitTimestamp: Instant?
        ) {
            wtx.insertNumberValueAsRightSibling(JsonNumber.stringToNumber(jsonReader.nextString()))
            wtx.commit(commitMessage, commitTimestamp)
        }

        override fun insertNull(
            wtx: JsonNodeTrx,
            jsonReader: JsonReader,
            commitMessage: String?,
            commitTimestamp: Instant?
        ) {
            jsonReader.nextNull()
            wtx.insertNullValueAsRightSibling()
            wtx.commit(commitMessage, commitTimestamp)
        }

        override fun insertBoolean(
            wtx: JsonNodeTrx,
            jsonReader: JsonReader,
            commitMessage: String?,
            commitTimestamp: Instant?
        ) {
            wtx.insertBooleanValueAsRightSibling(jsonReader.nextBoolean())
            wtx.commit(commitMessage, commitTimestamp)
        }

        override fun insertObjectRecord(
            wtx: JsonNodeTrx,
            jsonReader: JsonReader,
            commitMessage: String?,
            commitTimestamp: Instant?
        ) {
            wtx.insertObjectRecordAsRightSibling(jsonReader.nextName(), getObjectRecordValue(jsonReader))
            wtx.commit(commitMessage, commitTimestamp)
        }
    },
    ASLEFTSIBLING {
        override fun insertSubtree(
            wtx: JsonNodeTrx,
            jsonReader: JsonReader,
            commitMessage: String?,
            commitTimestamp: Instant?
        ) {
            wtx.insertSubtreeAsLeftSibling(jsonReader, JsonNodeTrx.Commit.NO)
            wtx.commit(commitMessage, commitTimestamp)
        }

        override fun insertString(
            wtx: JsonNodeTrx,
            jsonReader: JsonReader,
            commitMessage: String?,
            commitTimestamp: Instant?
        ) {
            wtx.insertStringValueAsLeftSibling(jsonReader.nextString())
            wtx.commit(commitMessage, commitTimestamp)
        }

        override fun insertNumber(
            wtx: JsonNodeTrx,
            jsonReader: JsonReader,
            commitMessage: String?,
            commitTimestamp: Instant?
        ) {
            wtx.insertNumberValueAsLeftSibling(JsonNumber.stringToNumber(jsonReader.nextString()))
            wtx.commit(commitMessage, commitTimestamp)
        }

        override fun insertNull(
            wtx: JsonNodeTrx,
            jsonReader: JsonReader,
            commitMessage: String?,
            commitTimestamp: Instant?
        ) {
            jsonReader.nextNull()
            wtx.insertNullValueAsLeftSibling()
            wtx.commit(commitMessage, commitTimestamp)
        }

        override fun insertBoolean(
            wtx: JsonNodeTrx,
            jsonReader: JsonReader,
            commitMessage: String?,
            commitTimestamp: Instant?
        ) {
            wtx.insertBooleanValueAsLeftSibling(jsonReader.nextBoolean())
            wtx.commit(commitMessage, commitTimestamp)
        }

        override fun insertObjectRecord(
            wtx: JsonNodeTrx,
            jsonReader: JsonReader,
            commitMessage: String?,
            commitTimestamp: Instant?
        ) {
            wtx.insertObjectRecordAsLeftSibling(jsonReader.nextName(), getObjectRecordValue(jsonReader))
            wtx.commit(commitMessage, commitTimestamp)
        }
    };

    @Throws(IOException::class)
    fun getObjectRecordValue(jsonReader: JsonReader): ObjectRecordValue<*> {
        val value: ObjectRecordValue<*> = when (jsonReader.peek()) {
            JsonToken.BEGIN_OBJECT -> {
                jsonReader.beginObject()
                ObjectValue()
            }

            JsonToken.BEGIN_ARRAY -> {
                jsonReader.beginArray()
                ArrayValue()
            }

            JsonToken.BOOLEAN -> {
                val booleanVal: Boolean = jsonReader.nextBoolean()
                BooleanValue(booleanVal)
            }

            JsonToken.STRING -> {
                val stringVal: String = jsonReader.nextString()
                StringValue(stringVal)
            }

            JsonToken.NULL -> {
                jsonReader.nextNull()
                NullValue()
            }

            JsonToken.NUMBER -> {
                val numberVal: Number = JsonNumber.stringToNumber(jsonReader.nextString())
                NumberValue(numberVal)
            }

            JsonToken.END_ARRAY, JsonToken.END_DOCUMENT, JsonToken.END_OBJECT, JsonToken.NAME -> throw AssertionError()
            else -> throw AssertionError()
        }
        return value
    }

    abstract fun insertSubtree(
        wtx: JsonNodeTrx,
        jsonReader: JsonReader,
        commitMessage: String?,
        commitTimestamp: Instant?
    )

    abstract fun insertString(
        wtx: JsonNodeTrx,
        jsonReader: JsonReader,
        commitMessage: String?,
        commitTimestamp: Instant?
    )

    abstract fun insertNumber(
        wtx: JsonNodeTrx,
        jsonReader: JsonReader,
        commitMessage: String?,
        commitTimestamp: Instant?
    )

    abstract fun insertNull(wtx: JsonNodeTrx, jsonReader: JsonReader, commitMessage: String?, commitTimestamp: Instant?)

    abstract fun insertBoolean(
        wtx: JsonNodeTrx,
        jsonReader: JsonReader,
        commitMessage: String?,
        commitTimestamp: Instant?
    )

    abstract fun insertObjectRecord(
        wtx: JsonNodeTrx,
        jsonReader: JsonReader,
        commitMessage: String?,
        commitTimestamp: Instant?
    )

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
        val vertxContext = ctx.vertx().orCreateContext

        vertxContext.executeBlocking {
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

                        val jsonReader = JsonShredder.createStringReader(json)

                        if (jsonReader.peek() != JsonToken.BEGIN_ARRAY && jsonReader.peek() != JsonToken.BEGIN_OBJECT) {
                            insertScalar(insertionModeByName, wtx, jsonReader, commitMessage, commitTimestamp)
                        } else {
                            insertionModeByName.insertSubtree(wtx, jsonReader, commitMessage, commitTimestamp)
                        }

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

    /** Inserts a single scalar payload (string/number/boolean/null/object record) at the cursor. */
    private fun insertScalar(
        insertionMode: JsonInsertionMode, wtx: JsonNodeTrx, jsonReader: JsonReader,
        commitMessage: String?, commitTimestamp: Instant?
    ) {
        when (jsonReader.peek()) {
            JsonToken.STRING -> insertionMode.insertString(wtx, jsonReader, commitMessage, commitTimestamp)
            JsonToken.NULL -> insertionMode.insertNull(wtx, jsonReader, commitMessage, commitTimestamp)
            JsonToken.NUMBER -> insertionMode.insertNumber(wtx, jsonReader, commitMessage, commitTimestamp)
            JsonToken.BOOLEAN -> insertionMode.insertBoolean(wtx, jsonReader, commitMessage, commitTimestamp)
            JsonToken.NAME -> insertionMode.insertObjectRecord(wtx, jsonReader, commitMessage, commitTimestamp)
            else -> throw IllegalStateException("Unsupported JSON token for scalar insertion: ${jsonReader.peek()}")
        }
    }
}
