package io.sirix.rest.crud

import io.sirix.access.DatabaseConfiguration
import io.sirix.access.Databases
import io.sirix.access.DatabasesInternals
import io.sirix.access.ResourceConfiguration
import io.sirix.api.xml.XmlNodeTrx
import io.sirix.api.xml.XmlResourceSession
import io.sirix.service.xml.serialize.XmlSerializer
import io.sirix.service.xml.shredder.XmlShredder
import io.sirix.spec.Verifies
import io.vertx.core.buffer.Buffer
import io.vertx.ext.web.client.HttpResponse
import io.vertx.ext.web.client.WebClient
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import java.io.ByteArrayOutputStream
import java.nio.file.Files
import java.nio.file.Path

/**
 * `POST /{database}/{resource}/valid-time/split` (VTP-602) for the elements of an XML resource,
 * through the server's own routes. `'Jan'` stands for the first instant of that month in 2026, UTC.
 */
@Tag("offline")
@Timeout(300)
class RestXmlValidTimeSplitTest {
    @TempDir
    lateinit var directory: Path

    private val location get() = directory.resolve("sirix-data")

    /** The records have the node keys 2 and 8, and the first new one is 14. */
    @BeforeEach
    fun createDatabase() {
        Files.createDirectories(location)
        Databases.createXmlDatabase(DatabaseConfiguration(location.resolve(DB)))
        create(RESOURCE, true)
    }

    @Test
    @Verifies("VTP-602")
    @Verifies("VTP-305")
    fun anUpdateAnswersWithTheMappingAndTheTokenOfItsRevision() = runBlocking {
        serve { client, port ->
            val response = split(client, port, UPDATE)
            assertEquals(200, response.statusCode(), response.bodyAsString())
            assertEquals("application/json", response.getHeader("Content-Type"))
            assertEquals(
                text(
                    "{'operation':'update','baseRevision':1,'revision':2,'committed':true,'selected':1,'affected':1," +
                        "'created':2,'deleted':0,'records':[{'nodeKey':2,'from':'Jan','to':'Jul'," +
                        "'portion':{'from':'Mar','to':'Jun'},'pieces':[" +
                        "{'role':'leading','nodeKey':14,'from':'Jan','to':'Mar'}," +
                        "{'role':'changed','nodeKey':2,'from':'Mar','to':'Jun'}," +
                        "{'role':'trailing','nodeKey':20,'from':'Jun','to':'Jul'}]}]}"
                ), response.bodyAsString()
            )
            assertEquals(token(2), response.getHeader("ETag"))
        }
        assertStored(2, R1_IN_THREE + R2)
        withSession { session ->
            session.beginNodeReadOnlyTrx(2).use { assertEquals("late report of a move", it.commitCredentials.message) }
        }
    }

    @Test
    @Verifies("VTP-602")
    fun aDeleteOfSeveralRecordsIsOneRevision() = runBlocking {
        serve { client, port ->
            val response = split(client, port, "{'operation':'delete','nodeKeys':[8,2],'from':'Mar','to':null}")
            assertEquals(200, response.statusCode(), response.bodyAsString())
            assertEquals(2, response.bodyAsJsonObject()!!.getInteger("affected"))
        }
        assertStored(2, row("r1", "Jan", "Mar", "Berlin"))
    }

    @Test
    @Verifies("VTP-602")
    fun nothingAffectedAnswersWithTheTokenOfTheHead() = runBlocking {
        serve { client, port ->
            val response = split(client, port, "{'operation':'delete','nodeKeys':[2],'from':'Jul','to':null}")
            assertEquals(200, response.statusCode(), response.bodyAsString())
            assertEquals(false, response.bodyAsJsonObject()!!.getBoolean("committed"))
            assertEquals(token(1), response.getHeader("ETag"))
        }
        assertUnchanged()
    }

    @Test
    @Verifies("VTP-602")
    fun textOfThePatchIsStoredAsText() = runBlocking {
        serve { client, port ->
            val patch = "[{'op':'replace','path':'city','value':'<b>&amp; \\u00e4'},{'op':'add','path':'@was','value':'x'}]"
            assertEquals(200, split(client, port, updateOf(patch)).statusCode())
        }
        withSession { session ->
            session.beginNodeReadOnlyTrx(2).use { rtx ->
                rtx.moveTo(7)
                assertEquals("<b>&amp; \u00e4", rtx.value)
            }
        }
    }

    @ParameterizedTest
    @CsvSource(
        delimiter = '|', quoteCharacter = '`', value = [
            "400 | {'operation':'delete','nodeKeys':[2],'from':'Mar'} | to is required",
            "400 | {'operation':'delete','nodeKeys':[2],'from':'Mar','to':'Mar'} | VTP0001",
            "400 | {'operation':'delete','nodeKeys':[99],'from':'soon','to':'Mar'} | VTP0002",
            "400 | {'operation':'update','nodeKeys':[2],'from':'Mar','to':'Jun','patch':[{'op':'remove','path':'@validTo'}]} | VTP0006",
            "400 | {'operation':'update','nodeKeys':[99],'from':'Mar','to':'Jun','patch':[{'op':'remove','path':'/city'}]} | VTP0006",
            "400 | {'operation':'update','nodeKeys':[2],'from':'Mar','to':'Jun','patch':[{'op':'add','path':'zip','value':7}]} | VTP0006",
            "404 | {'operation':'delete','nodeKeys':[2,99,98],'from':'Mar','to':'Jun'} | 98",
            "422 | {'operation':'delete','nodeKeys':[1],'from':'Mar','to':'Jun'} | VTP0004",
            "422 | {'operation':'delete','nodeKeys':[3],'from':'Mar','to':'Jun'} | VTP0004",
            "422 | {'operation':'delete','nodeKeys':[6],'from':'Mar','to':'Jun'} | VTP0003",
            "422 | {'operation':'update','nodeKeys':[2],'from':'Mar','to':'Jun','patch':[{'op':'remove','path':'zip'}]} | VTP0007"
        ]
    )
    @Verifies("VTP-602")
    @Verifies("VTP-603")
    fun aRefusalHasItsStatusAndChangesNothing(status: Int, body: String, named: String) = runBlocking {
        serve { client, port -> assertRefused(split(client, port, body), status, named) }
        assertUnchanged()
    }

    @Test
    @Verifies("VTP-603")
    fun aResourceWithoutValidTimeIsUnprocessable() = runBlocking {
        create("plain", false)
        serve { client, port ->
            assertRefused(split(client, port, UPDATE, resource = "plain"), 422, "VTP0005")
            assertRefused(split(client, port, UPDATE, resource = "nothing"), 404, "Resource not found")
        }
    }

    /** One token covers all named records, and none that was not named. */
    @Test
    @Verifies("VTP-602")
    @Verifies("VTP-402")
    fun aTokenIsCheckedForEveryNamedRecord() = runBlocking {
        val both = "{'operation':'delete','nodeKeys':[2,8],'from':'Mar','to':'Jun'}"
        change { wtx -> wtx.moveTo(13); wtx.setValue("Bonn") }
        serve { client, port ->
            val stale = split(client, port, both, token(1))
            assertRefused(stale, 412, "")
            assertEquals(token(2), stale.getHeader("ETag"))
            assertRefused(split(client, port, both.replace("8", "99"), token(2)), 412, "")
            assertStored(2, R1 + R2.replace("Berlin", "Bonn"))

            val accepted = split(client, port, UPDATE, token(1))
            assertEquals(200, accepted.statusCode(), accepted.bodyAsString())
            assertEquals(token(3), accepted.getHeader("ETag"))
        }
        assertStored(3, R1_IN_THREE + R2.replace("Berlin", "Bonn"))
    }

    @Test
    @Verifies("VTP-602")
    fun aResourceThatRequiresAPreconditionRefusesASplitWithoutOne() = runBlocking {
        create("strict", true, strict = true)
        serve { client, port ->
            val refused = split(client, port, UPDATE, resource = "strict")
            assertRefused(refused, 428, "")
            assertEquals(200, split(client, port, UPDATE, refused.getHeader("ETag"), "strict").statusCode())
        }
    }

    /** What stays open would keep the database from being replaced or removed. */
    @Test
    @Verifies("VTP-602")
    fun neitherASplitNorARefusalLeavesTheDatabaseOpen() = runBlocking {
        val path = location.resolve(DB).toRealPath()
        serve { client, port ->
            assertEquals(200, split(client, port, UPDATE).statusCode())
            assertTrue(DatabasesInternals.getOpenDatabases()[path].isNullOrEmpty())
            assertRefused(split(client, port, UPDATE.replace("'city'", "'zip'")), 422, "VTP0007")
            assertTrue(DatabasesInternals.getOpenDatabases()[path].isNullOrEmpty())
        }
    }

    private fun assertRefused(response: HttpResponse<Buffer>, status: Int, named: String) {
        assertEquals(status, response.statusCode(), response.bodyAsString())
        val message = response.bodyAsJsonObject()!!.getString("message")
        assertTrue(message.contains(named), message)
    }

    private suspend fun split(
        client: WebClient, port: Int, body: String, ifMatch: String? = null, resource: String = RESOURCE
    ): HttpResponse<Buffer> {
        val request = client.post(port, "127.0.0.1", "/$DB/$resource/valid-time/split")
            .putHeader("Content-Type", "application/json").putHeader("Authorization", "Bearer synthetic-test-token")
        if (ifMatch != null) request.putHeader("If-Match", ifMatch)
        return request.sendBuffer(Buffer.buffer(text(body))).coAwait()
    }

    private suspend fun serve(block: suspend (WebClient, Int) -> Unit) = OfflineRestServer.withHttp(directory, block)

    private fun create(resource: String, validTime: Boolean, strict: Boolean = false) =
        Databases.openXmlDatabase(location.resolve(DB)).use { database ->
            val configuration = ResourceConfiguration.newBuilder(resource).requirePreconditions(strict)
            if (validTime) configuration.validTimePaths("@validFrom", "@validTo")
            database.createResource(configuration.build())
            database.beginResourceSession(resource).use { session ->
                session.beginNodeTrx().use {
                    it.insertSubtreeAsFirstChild(XmlShredder.createStringReader(text("<crm>$R1$R2</crm>")))
                }
            }
        }

    private fun change(block: (XmlNodeTrx) -> Unit) = withSession { session ->
        session.beginNodeTrx().use { wtx ->
            block(wtx)
            wtx.commit()
        }
    }

    private fun assertUnchanged() = assertStored(1, R1 + R2)

    private fun assertStored(head: Int, records: String) = withSession { session ->
        assertEquals(head, session.mostRecentRevisionNumber)
        val stored = ByteArrayOutputStream()
        XmlSerializer.newBuilder(session, stored, head).build().call()
        assertEquals(text("<crm>$records</crm>"), stored.toString(Charsets.UTF_8))
    }

    private fun token(revision: Int): String {
        var token = ""
        withSession { token = ConditionalToken.entityTag(it.resourceConfig, revision) }
        return token
    }

    private fun withSession(block: (XmlResourceSession) -> Unit) =
        Databases.openXmlDatabase(location.resolve(DB)).use { database ->
            database.beginResourceSession(RESOURCE).use(block)
        }

    companion object {
        private const val DB = "split"
        private const val RESOURCE = "customers"
        private val R1 = row("r1", "Jan", "Jul", "Berlin")
        private val R2 = row("r2", "May", "Jul", "Berlin")
        private val R1_IN_THREE =
            row("r1", "Jan", "Mar", "Berlin") + row("r1", "Mar", "Jun", "Munich") + row("r1", "Jun", "Jul", "Berlin")
        private val UPDATE = updateOf("[{'op':'replace','path':'city','value':'Munich'}]")

        private fun updateOf(patch: String) = "{'operation':'update','nodeKeys':[2],'from':'Mar','to':'Jun'," +
            "'patch':$patch,'commitMessage':'late report of a move'}"

        private fun row(id: String, from: String, to: String, city: String) =
            "<c id='$id' validFrom='$from' validTo='$to'><city>$city</city></c>"

        /** Double quotes for single ones, and the instants for the names of the months. */
        private fun text(shorthand: String): String {
            var text = shorthand
            for ((month, number) in listOf("Jan" to 1, "Mar" to 3, "May" to 5, "Jun" to 6, "Jul" to 7)) {
                text = text.replace("'$month'", "'2026-0$number-01T00:00:00Z'")
            }
            return text.replace('\'', '"')
        }
    }
}
