package io.sirix.rest

import io.sirix.rest.crud.OfflineRestServer
import io.sirix.service.json.serialize.JsonReadModel
import io.sirix.service.json.serialize.JsonReadModel.Metadata
import io.sirix.service.json.serialize.JsonReadModel.Read
import io.sirix.spec.Verifies
import io.vertx.core.buffer.Buffer
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Path

/** REST-224 through `GET /{database}/{resource}`: small documents, every kind of parameter combined. */
@Tag("offline")
@Verifies("REST-224")
class JsonReadHttpTest {

    @TempDir
    lateinit var directory: Path

    @Test
    fun everyReadAnswersTheStoredDocument() = runBlocking {
        val wrong = mutableListOf<String>()
        OfflineRestServer.withHttp(directory) { client, port ->
            for (document in JsonReadModel.DOCUMENTS) {
                val stored = client.put(port, "127.0.0.1", "/db/res").putHeader("Content-Type", "application/json")
                    .sendBuffer(Buffer.buffer(document)).coAwait()
                assertEquals(2, stored.statusCode() / 100, "$document: ${stored.bodyAsString()}")
                val model = JsonReadModel(document)
                for (read in reads(model)) {
                    val query = read.queryString()
                    val response = client.get(port, "127.0.0.1", "/db/res?$query").send().coAwait()
                    assertEquals(200, response.statusCode(), "$document, $query: ${response.bodyAsString()}")
                    runCatching { model.check(read, response.bodyAsString()) }.onFailure { wrong += it.message!! }
                }
            }
        }
        assertEquals(emptyList<String>(), wrong)
    }

    private fun reads(model: JsonReadModel): List<Read> = buildList {
        for (metadata in Metadata.entries) for (pretty in listOf(false, true)) {
            // A limit beyond 32 bits limits nothing.
            add(Read.of(metadata, 0, (1L shl 32) + 1, null, null, pretty))
            add(Read.of(metadata, 0, null, (1L shl 32) + 1, null, pretty))
            for (level in listOf(null, 2L)) for (children in listOf(null, 1L)) for (nodes in listOf(null, 1L, 2L, 3L, 4L)) {
                val whole = Read.of(metadata, 0, level, children, nodes, pretty)
                add(whole)
                add(whole.page(2, null))
                model.childrenOf(1).firstOrNull()?.let {
                    add(whole.page(2, it))
                    add(Read.of(metadata, it, level, children, nodes, pretty))
                }
            }
        }
    }
}
