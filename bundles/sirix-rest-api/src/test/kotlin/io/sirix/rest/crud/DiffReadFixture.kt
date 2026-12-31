package io.sirix.rest.crud

import io.sirix.access.DatabaseConfiguration
import io.sirix.access.Databases
import io.sirix.access.ResourceConfiguration
import io.sirix.access.trx.node.HashType
import io.sirix.api.json.JsonNodeTrx
import io.sirix.counts.CountSeam
import io.sirix.io.StorageType
import io.sirix.service.json.shredder.JsonShredder
import io.vertx.core.buffer.Buffer
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import io.vertx.ext.web.client.HttpResponse
import io.vertx.ext.web.client.WebClient
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.condition.EnabledIf
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Files
import java.nio.file.Path

/** The diff read is available. Cases requiring CONF-110 or the revised range/observation suite remain separately gated. */
internal object DiffReadFeature {
    @JvmStatic
    fun implemented(): Boolean = true
}

@Target(AnnotationTarget.CLASS, AnnotationTarget.FUNCTION)
@Retention(AnnotationRetention.RUNTIME)
@EnabledIf("io.sirix.rest.crud.DiffReadFeature#implemented", disabledReason = "Planned diff-annotated read")
internal annotation class PlannedDiffRead

@Tag("offline")
internal abstract class DiffReadFixture {
    @TempDir
    lateinit var directory: Path
    val databasePath: Path get() = DescendantCountRestSupport.database(directory, "db")
    val steps: Path get() = databasePath.resolve("resources/res/update-operations")

    fun history(
        initial: String,
        hash: HashType = HashType.ROLLING,
        stored: Boolean = true,
        resource: String = "res",
        storage: StorageType = StorageType.FILE_CHANNEL,
        withCounts: Boolean = hash != HashType.NONE,
        storeChildCount: Boolean = true,
        edits: JsonNodeTrx.() -> Unit
    ) {
        if (!Files.exists(databasePath)) Databases.createJsonDatabase(DatabaseConfiguration(databasePath))
        Databases.openJsonDatabase(databasePath).use { database ->
            val builder = ResourceConfiguration.newBuilder(resource).hashType(hash).storeDiffs(stored).storageType(storage)
                .storeChildCount(storeChildCount)
            if (CountSeam.builderOptionExists()) CountSeam.descendantCounts(builder, withCounts)
            else check(withCounts == (hash != HashType.NONE)) { "Independent counts require CONF-110" }
            database.createResource(builder.build())
            database.beginResourceSession(resource).use { session ->
                session.beginNodeTrx().use { writer ->
                    writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(initial), JsonNodeTrx.Commit.NO)
                    writer.commit()
                    writer.edits()
                }
            }
        }
    }

    /** Follow physical child links in the fixture, independent of the REST encoding and key assignment. */
    fun JsonNodeTrx.at(vararg path: Int): Long {
        moveToDocumentRoot()
        check(moveToFirstChild())
        for (index in path) {
            check(moveToFirstChild())
            repeat(index) { check(moveToRightSibling()) }
        }
        return nodeKey
    }

    fun http(config: JsonObject = JsonObject(), block: suspend Requests.() -> Unit) = runBlocking {
        OfflineRestServer.withHttp(directory, config) { client, port -> Requests(client, port).block() }
    }

    class Requests(val client: WebClient, val port: Int) {
        suspend fun get(path: String): HttpResponse<Buffer> =
            client.get(port, "127.0.0.1", path).send().coAwait()

        suspend fun read(extra: String = "", old: Int = 1, new: Int = 2, resource: String = "res"): JsonObject {
            val response = get(tree(resource, old, new) + extra)
            assertEquals(200, response.statusCode(), response.bodyAsString())
            assertEquals("application/json", response.getHeader("Content-Type")?.substringBefore(';'))
            assertNull(response.getHeader("ETag"))
            return rooted(response)
        }
    }

    /** The scope root's record of a tree answer, with the other members of the answer under `diff`. */
    fun rooted(response: HttpResponse<Buffer>): JsonObject = Companion.rooted(response)

    companion object {
        /** REST-301: the tree of the changes of [resource] between two revisions. */
        fun tree(resource: String, old: Any, new: Any): String =
            "/db/$resource/diff?format=tree&first-revision=$old&second-revision=$new"

        fun rooted(response: HttpResponse<Buffer>): JsonObject = rooted(response.bodyAsBuffer()!!.bytes)

        fun rooted(body: ByteArray): JsonObject {
            val answer = JsonObject(Buffer.buffer(body))
            val root = answer.remove("root") as JsonObject
            return root.put("diff", answer)
        }
    }

    val JsonObject.meta: JsonObject get() = getJsonObject("metadata")
    val JsonObject.diff: JsonObject get() = getJsonObject("diff")
    val JsonObject.key: Long get() = meta.getLong("nodeKey")
    val JsonObject.children: List<JsonObject>
        get() = (getValue("value") as? JsonArray)?.map { it as JsonObject }.orEmpty()

    fun counts(i: Int = 0, u: Int = 0, d: Int = 0, r: Int = 0): JsonObject =
        JsonObject().put("inserted", i).put("updated", u).put("deleted", d).put("replaced", r)

    /**
     * REST-307: both child-range bounds are side-qualified pairs. A ghost is on the `old` side and
     * every record read from the new revision on the `new` side, so a moved key names two records
     * and neither bound may be given by key alone.
     */
    fun drill(first: Long, firstSide: String, last: Long, lastSide: String): String =
        "&firstChildKey=$first&firstChildSide=$firstSide&lastChildKey=$last&lastChildSide=$lastSide"

    fun childRange(first: Long, firstSide: String, last: Long, lastSide: String): JsonObject =
        JsonObject().put("firstChildKey", first).put("firstChildSide", firstSide)
            .put("lastChildKey", last).put("lastChildSide", lastSide)

    fun JsonObject.assertFields(vararg fields: Pair<String, Any?>) {
        for ((key, expected) in fields) {
            assertTrue(containsKey(key), "missing $key in $this")
            val actual = getValue(key)
            if (expected is Number && actual is Number) {
                assertTrue(actual is Int || actual is Long, "$key must be an integer: $actual")
                assertEquals(expected.toLong(), actual.toLong(), key)
            }
            else assertEquals(expected, actual, key)
        }
    }
}
