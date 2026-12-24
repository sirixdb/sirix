package io.sirix.rest

import io.sirix.rest.crud.OfflineRestServer
import io.sirix.spec.Verifies
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import java.nio.file.Path

/** REST-209 for a request the router cannot decode and therefore refuses before it selects a route. */
@Verifies("REST-209")
@Tag("offline")
class UndecodableRequestTest {
    @TempDir
    lateinit var directory: Path

    @ParameterizedTest
    @ValueSource(strings = [
        "/db/res?revision=%zz", "/db/res/history?revisions=%", "/db/res/diff?first-revision=%zz",
        "/db/res/pathSummary?other=%zz", "/db?query=%zz", "/db/%zz/history", "/%zz/res"
    ])
    fun isRefusedInTheErrorEnvelope(uri: String) = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            val response = client.get(port, "127.0.0.1", uri).send().coAwait()

            assertEquals(400, response.statusCode())
            assertTrue(response.getHeader("Content-Type")!!.startsWith("application/json"))
            val body = response.bodyAsJsonObject()!!
            assertEquals(setOf("statusCode", "message"), body.fieldNames())
            assertEquals(400, body.getInteger("statusCode"))
            assertEquals("The request path or query string is not valid percent-encoding", body.getString("message"))
        }
    }
}
