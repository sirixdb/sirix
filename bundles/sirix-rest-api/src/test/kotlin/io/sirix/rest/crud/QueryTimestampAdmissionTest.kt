package io.sirix.rest.crud

import io.sirix.rest.crud.CommitMetadataSupport.Format
import io.sirix.spec.Verifies
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Timeout
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.EnumSource
import java.net.URLEncoder
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.nio.file.Path

@Tag("offline")
@Timeout(120)
class QueryTimestampAdmissionTest {
    @TempDir
    lateinit var directory: Path

    @ParameterizedTest
    @EnumSource(Format::class)
    @Verifies("REST-223")
    fun queryTimestampAdmissionPrecedesEveryEffect(format: Format) = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            val created = "2000-01-01T00:00:00Z"
            assertEquals(201, CommitMetadataSupport.create(client, port, format, "/db/target", "commitTimestamp=$created").statusCode())
            val original = CommitMetadataSupport.history(client, port, "/db/target")
            val update = if (format == Format.JSON) "delete json jn:doc('db','target')[1]"
                         else "delete node xn:doc('db','target')/r/b"
            var row = 0
            for (route in listOf("/", "/db/target")) {
                for (transport in listOf("get", "post-parameter", "post-body")) {
                    suspend fun query(text: String, timestamp: String) = run {
                        val params = "commitTimestamp=" + URLEncoder.encode(timestamp, StandardCharsets.UTF_8)
                        val response = if (transport == "get") {
                            client.get(port, CommitMetadataSupport.HOST,
                                "$route?$params&query=" + URLEncoder.encode(text, StandardCharsets.UTF_8))
                                .putHeader("Accept", format.contentType).send().coAwait()
                        } else {
                            val body = JsonObject().put("query", text)
                            if (transport == "post-body") body.put("commitTimestamp", timestamp)
                            val uri = route + if (transport == "post-body") "" else "?$params"
                            client.post(port, CommitMetadataSupport.HOST, uri)
                                .putHeader("Accept", format.contentType)
                                .putHeader("Content-Type", if (route == "/") "application/json" else "text/plain")
                                .sendBuffer(body.toBuffer()).coAwait()
                        }
                        response
                    }
                    fun store(database: String, resource: String) = if (format == Format.JSON)
                        "jn:store('$database','$resource','[1]')" else "xn:store('$database','$resource',<r/>)"
                    for (timestamp in listOf("2999-01-01T00:00:00Z", "-999999999-01-01T00:00:00Z")) {
                        for (pending in listOf(false, true)) {
                            for (newDatabase in listOf(false, true)) {
                                val name = "fresh${row++}"
                                val database = if (newDatabase) name else "db"
                                val call = store(database, name)
                                val text = if (pending) "let \$stored := $call return $update" else call
                                val response = query(text, timestamp)
                                val case = "$route $transport $text $timestamp: ${response.bodyAsString()}"
                                assertEquals(400, response.statusCode(), case)
                                assertTrue(response.bodyAsString()!!.contains("commitTimestamp"), case)
                                val absent = if (newDatabase) directory.resolve("sirix-data/$database")
                                             else directory.resolve("sirix-data/db/resources/$name")
                                assertFalse(Files.exists(absent), case)
                                assertEquals(404, client.get(port, CommitMetadataSupport.HOST, "/$database/$name")
                                    .putHeader("Accept", format.contentType).send().coAwait().statusCode(), case)
                                assertEquals(original, CommitMetadataSupport.history(client, port, "/db/target"), case)
                            }
                        }
                        assertEquals(400, query("1", timestamp).statusCode(), "$route $transport $timestamp")
                    }
                    assertEquals(200, query("1", created).statusCode(), "$route $transport valid read")
                    val name = "accepted${row++}"
                    val accepted = query(store(name, "r"), created)
                    assertEquals(200, accepted.statusCode(), accepted.bodyAsString())
                    assertEquals(1, CommitMetadataSupport.history(client, port, "/$name/r").size)
                }
            }
        }
    }
}
