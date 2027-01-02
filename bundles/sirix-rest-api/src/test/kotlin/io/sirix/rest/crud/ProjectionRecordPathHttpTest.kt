package io.sirix.rest.crud

import io.sirix.rest.OfflineIdentityProvider
import io.sirix.spec.Verifies
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Files
import java.nio.file.Path
import java.util.HexFormat

/** TXN-914 over live requests: a record path that does not end in an array is the client's error. */
@Tag("offline")
@Verifies("TXN-914")
class ProjectionRecordPathHttpTest {

    @TempDir
    lateinit var directory: Path

    /** Every file below the storage root; the lock file names the process that opened a database last. */
    private fun stored(): Map<String, String> {
        val storage = directory.resolve("sirix-data")
        return Files.walk(storage).use { entries ->
            entries.toList().filter { it.fileName.toString() != ".lock" }.associate { entry ->
                storage.relativize(entry).toString() to
                    if (Files.isDirectory(entry)) "directory" else HexFormat.of().formatHex(Files.readAllBytes(entry))
            }
        }
    }

    @Test
    fun aRefusedRecordPathIsABadRequestThatChangesNothing(): Unit = runBlocking {
        OfflineIdentityProvider.running { identity ->
            OfflineRestServer.withHttp(directory, identity.configuration()) { client, port ->
                val token = "Bearer ${identity.accessToken(OfflineIdentityProvider.ALL_ROLES)}"
                val created = client.put(port, "127.0.0.1", "/db/r").putHeader("Authorization", token)
                    .putHeader("Content-Type", "application/json")
                    .sendJsonObject(JsonObject("""{"a":{"v":1},"b":[{"v":2}]}""")).coAwait()
                assertTrue(created.statusCode() in 200..201, created.bodyAsString())
                val before = stored()

                fun index(path: String, commit: String) =
                    "let \$d := jn:doc('db','r') let \$i := jn:create-projection-index(\$d,'$path',('$path/v')," +
                        "('long')) return $commit"
                for (path in listOf("/a", "/b/[]/v", "//a")) {
                    for (commit in listOf("\$i", "sdb:commit(\$d)")) {
                        val query = index(path, commit)
                        val answers = listOf(
                            client.post(port, "127.0.0.1", "/").putHeader("Authorization", token)
                                .sendJsonObject(JsonObject().put("query", query)).coAwait(),
                            client.get(port, "127.0.0.1", "/db/r").addQueryParam("query", query)
                                .putHeader("Authorization", token).putHeader("Accept", "application/json").send()
                                .coAwait()
                        )
                        for (answer in answers) {
                            assertEquals(400, answer.statusCode(), answer.bodyAsString())
                            assertEquals("application/json", answer.getHeader("Content-Type"))
                            val body = answer.bodyAsJsonObject()!!
                            assertEquals(setOf("statusCode", "message"), body.fieldNames())
                            assertEquals(400, body.getInteger("statusCode"))
                            assertTrue(body.getString("message").contains(refusal(path)), body.encode())
                            assertEquals(before, stored(), query)
                        }
                    }
                }

                val accepted = client.post(port, "127.0.0.1", "/").putHeader("Authorization", token)
                    .sendJsonObject(JsonObject().put("query", index("/b/[]", "sdb:commit(\$d)"))).coAwait()
                assertEquals(200, accepted.statusCode(), accepted.bodyAsString())
            }
        }
    }

    private fun refusal(path: String) =
        "The record path '$path' of a JSON projection index must end in an array, because the rows are the " +
            "elements of an array, for example '/[]' or '/records/[]'."
}
