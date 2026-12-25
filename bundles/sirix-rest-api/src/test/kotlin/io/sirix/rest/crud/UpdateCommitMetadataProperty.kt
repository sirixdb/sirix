package io.sirix.rest.crud

import io.sirix.rest.crud.CommitMetadataSupport.Format
import io.sirix.spec.Verifies
import kotlinx.coroutines.runBlocking
import net.jqwik.api.Arbitraries
import net.jqwik.api.Arbitrary
import net.jqwik.api.Combinators
import net.jqwik.api.ForAll
import net.jqwik.api.Property
import net.jqwik.api.Provide
import net.jqwik.api.Tag
import net.jqwik.api.constraints.Size
import net.jqwik.api.lifecycle.AfterContainer
import net.jqwik.api.lifecycle.BeforeContainer
import org.junit.jupiter.api.Assertions.assertEquals
import java.nio.file.Files
import java.nio.file.Path
import java.time.Instant
import java.time.temporal.ChronoUnit

/**
 * REST-223: a sequence of updates, each in a random insertion mode with a random message and instant,
 * leaves one revision per update that records both. The expected instants follow from TXN-310 alone:
 * the instant given in whole microseconds, or one microsecond after the predecessor if that is later.
 */
@Tag("offline")
class UpdateCommitMetadataProperty {

    data class Update(val mode: Int, val payload: Int, val message: String, val instant: Instant)

    @Property(tries = 60)
    @Verifies("REST-223")
    fun everyUpdateRecordsItsMessageAndInstant(
        @ForAll format: Format, @ForAll("updates") @Size(min = 1, max = 4) updates: List<Update>
    ) = runBlocking {
        val (client, port) = server.endpoint()
        val path = "/${format.name.lowercase()}/r${resources++}"
        val created = CommitMetadataSupport.create(client, port, format, path, "commitTimestamp=$CREATED")
        assertEquals(201, created.statusCode(), created.bodyAsString())
        val expected = ArrayList<CommitMetadataSupport.Revision>()
        var predecessor = CREATED
        for ((index, update) in updates.withIndex()) {
            // A replacement removes the node the next update addresses, so only the last one replaces.
            val modes = if (index == updates.lastIndex) format.modes else format.modes.filter { it != null && it != "replace" }
            val response = CommitMetadataSupport.update(
                client, port, format, path, modes[update.mode % modes.size],
                CommitMetadataSupport.metadata(update.message, update.instant.toString()),
                format.payloads[update.payload % format.payloads.size]
            )
            assertEquals(200, response.statusCode(), response.bodyAsString())
            predecessor = maxOf(update.instant.truncatedTo(ChronoUnit.MICROS), predecessor.plus(1, ChronoUnit.MICROS))
            expected.add(0, CommitMetadataSupport.Revision(index + 2, predecessor, update.message))
        }
        assertEquals(expected, CommitMetadataSupport.history(client, port, path).filter { it.revision > 1 })
    }

    @Provide
    fun updates(): Arbitrary<List<Update>> = Combinators.combine(
        Arbitraries.integers().between(0, 59),
        Arbitraries.integers().between(0, 59),
        Arbitraries.strings().withCharRange(' ', '~').withCharRange('\u00a1', '\u024f').withCharRange('\u4e00', '\u4e20')
            .withChars('\n', '\t', '"', '\\').ofMaxLength(12),
        // Close to the creation, so that instants before, at and after the predecessor all occur.
        Arbitraries.longs().between(-3_000, 9_000).map { CREATED.plusNanos(it) }
    ).`as`(::Update).list()

    private companion object {
        val CREATED: Instant = Instant.parse("2020-01-01T00:00:00.000100Z")
        var resources = 0
        lateinit var directory: Path
        lateinit var server: SharedOfflineServer

        @JvmStatic
        @BeforeContainer
        fun startServer() {
            directory = Files.createTempDirectory("update-commit-metadata")
            server = SharedOfflineServer(directory)
        }

        @JvmStatic
        @AfterContainer
        fun stopServer() {
            server.stop()
            directory.toFile().deleteRecursively()
        }
    }
}
