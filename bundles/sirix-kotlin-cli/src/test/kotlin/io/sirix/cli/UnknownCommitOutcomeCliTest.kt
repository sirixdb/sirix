package io.sirix.cli

import io.sirix.access.Databases
import io.sirix.api.CommitOutcome
import io.sirix.cli.commands.CliCommand
import io.sirix.cli.commands.CliCommandTestConstants
import io.sirix.cli.commands.JsonInsertionMode
import io.sirix.cli.commands.Update
import io.sirix.cli.commands.createJsonDatabase
import io.sirix.cli.commands.createSirixTestFileName
import io.sirix.cli.commands.setupTestDbJsonFromString
import io.sirix.exception.CommitOutcomeUnknownException
import io.sirix.io.fault.ForceFaults
import io.sirix.io.fault.ForceFaults.Loss
import io.sirix.spec.Verifies
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotEquals
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.parallel.Isolated
import java.io.ByteArrayOutputStream
import java.io.File
import java.io.IOException
import java.io.PrintStream
import java.nio.file.Paths
import java.time.Instant
import java.util.Locale

/**
 * TXN-705 at the command line: a command whose commit has an unknown outcome does not end like a
 * failed command. It names the revision and the commit timestamp on standard error and ends with
 * its own exit status; every other failure still propagates unchanged.
 */
@Isolated
@Verifies("TXN-705")
internal class UnknownCommitOutcomeCliTest {

    private lateinit var databaseFile: String

    private lateinit var faults: ForceFaults

    @BeforeEach
    fun setUp() {
        databaseFile = createSirixTestFileName()
        createJsonDatabase(databaseFile)
        setupTestDbJsonFromString(databaseFile, CliCommandTestConstants.TEST_JSON_DATA)
        faults = ForceFaults.install(Paths.get(databaseFile).toRealPath())
    }

    @AfterEach
    fun tearDown() {
        faults.close()
        File(databaseFile).deleteRecursively()
    }

    @Test
    fun anUpdateWhoseForceFailsEndsWithTheUnknownOutcomeStatusAndNamesTheRevision() {
        val head = newestRevision()
        faults.arm(1, Loss.LOST)
        val err = ByteArrayOutputStream()

        val status = run(update(), PrintStream(err, true))

        assertTrue(faults.fired(), "the armed barrier was never reached")
        assertEquals(EXIT_COMMIT_OUTCOME_UNKNOWN, status)
        assertNotEquals(1, EXIT_COMMIT_OUTCOME_UNKNOWN, "a failed command ends with 1")
        val report = err.toString()
        assertTrue(report.contains("revision ${head + 1} "), report)
        assertTrue(report.contains("is unknown"), report)
        assertTrue(report.contains("resource-history"), report)
        assertTrue(report.contains("Cause: ") && report.contains("injected failure of durability barrier 1"), report)
        assertEquals(0, faults.barriersAfterFailure(), "a barrier followed the failed one: ${faults.trace()}")

        // The command closed the database, so the resource now knows the outcome it reported.
        faults.arm(0, Loss.KEPT)
        val timestamp = Instant.parse(report.substringAfter("commit timestamp ").substringBefore(")"))
        val resolved = Databases.openJsonDatabase(Paths.get(databaseFile)).use { database ->
            database.beginResourceSession(CliCommandTestConstants.TEST_RESOURCE).use { session ->
                val outcome = session.resolveCommitOutcome(head + 1, timestamp)
                assertNotEquals(CommitOutcome.UNKNOWN, outcome)
                assertEquals(if (outcome == CommitOutcome.COMMITTED) head + 1 else head, session.mostRecentRevisionNumber)
                session.mostRecentRevisionNumber
            }
        }

        // The command can then be run again, on top of the resolved history.
        assertEquals(0, run(update(), PrintStream(ByteArrayOutputStream())))
        assertEquals(resolved + 1, newestRevision())
    }

    @Test
    fun aWrappedUnknownOutcomeIsFoundAndEveryOtherFailurePropagatesUnchanged() {
        val unknown = CommitOutcomeUnknownException(
            "shop", "orders", 7, Instant.parse("2026-12-24T08:00:00.123456Z"), false, IOException("fsync")
        )
        val err = ByteArrayOutputStream()

        assertEquals(EXIT_COMMIT_OUTCOME_UNKNOWN, run(failing(IllegalStateException("wrapped", unknown)), PrintStream(err)))
        assertTrue(err.toString().contains("revision 7 (commit timestamp 2026-12-24T08:00:00.123456Z)"), err.toString())
        assertTrue(err.toString().contains("resource 'orders' in database 'shop'"), err.toString())
        assertTrue(err.toString().contains("Do not run the command again"), err.toString())
        assertTrue(err.toString().contains("Cause: java.io.IOException: fsync"), err.toString())

        val plain = IllegalStateException("resource is missing")
        val quiet = ByteArrayOutputStream()
        assertSame(plain, assertThrows(IllegalStateException::class.java) { run(failing(plain), PrintStream(quiet)) })
        assertEquals("", quiet.toString(), "an ordinary failure is not reported as an unknown outcome")
    }

    @Test
    fun aRefusalIdentifiesTheOtherCommitAndSaysTheCommandWroteNothing() {
        val refusal = CommitOutcomeUnknownException(
            "shop", "orders", 7, Instant.parse("2026-12-24T08:00:00.123456Z"), true, IOException("fsync")
        )
        val err = ByteArrayOutputStream()

        assertEquals(EXIT_COMMIT_OUTCOME_UNKNOWN, run(failing(IllegalStateException("wrapped", refusal)), PrintStream(err)))
        val report = err.toString()
        assertTrue(report.contains("was refused and wrote nothing"), report)
        assertTrue(report.contains("revision 7 (commit timestamp 2026-12-24T08:00:00.123456Z)"), report)
        assertTrue(report.contains("resource 'orders' in database 'shop'"), report)
        assertTrue(report.contains("Repeat the operation after the database has been closed and reopened"), report)
        assertTrue(report.contains("Cause: java.io.IOException: fsync"), report)
    }

    @Test
    fun theProgramEndsWithTheUnknownOutcomeStatusAndWithNoStatusAfterASuccess() {
        val args = updateArguments()
        val exits = ArrayList<Int>()
        val head = newestRevision()

        main(args, PrintStream(ByteArrayOutputStream())) { exits.add(it) }

        assertEquals(emptyList<Int>(), exits, "a command that succeeded sets no exit status")
        assertEquals(head + 1, newestRevision())

        faults.arm(1, Loss.LOST)
        val err = ByteArrayOutputStream()

        main(args, PrintStream(err, true)) { exits.add(it) }

        assertTrue(faults.fired(), "the armed barrier was never reached")
        assertEquals(listOf(EXIT_COMMIT_OUTCOME_UNKNOWN), exits)
        assertTrue(err.toString().contains("revision ${head + 2} "), err.toString())
    }

    /**
     * The program itself, in its own process: `main` runs the command, and the process ends with the
     * exit status of the unknown outcome and the report on standard error.
     */
    @Test
    fun theProcessEndsWithTheUnknownOutcomeStatus() {
        faults.close()
        val head = newestRevision()
        val java = Paths.get(System.getProperty("java.home"), "bin", "java").toString()
        val process = ProcessBuilder(
            java, "-Xmx256m", "--enable-preview", "--enable-native-access=ALL-UNNAMED",
            "--add-modules=jdk.incubator.vector", "-Dsirix.allocator.maxSize=256M",
            "-cp", System.getProperty("java.class.path"), ProgramWithAFailingForce::class.java.name, *updateOptions()
        ).redirectErrorStream(true).start()
        val output = process.inputStream.readAllBytes().toString(Charsets.UTF_8)

        assertEquals(EXIT_COMMIT_OUTCOME_UNKNOWN, process.waitFor(), output)
        assertTrue(output.contains("revision ${head + 1} ") && output.contains("is unknown"), output)
    }

    /** After a command that succeeded, `main` returns and sets no exit status. */
    @Test
    fun theProgramReturnsAfterACommandThatSucceeded() {
        val head = newestRevision()

        main(updateArguments())

        assertEquals(head + 1, newestRevision())
    }

    private fun updateArguments(): Array<String> = arrayOf(*updateOptions(), CliCommandTestConstants.TEST_JSON_DATA_MODIFIED)

    private fun updateOptions(): Array<String> = arrayOf(
        "-l", databaseFile, "update", "-r", CliCommandTestConstants.TEST_RESOURCE, "-im", "as-first-child", "-nid", "1"
    )

    private fun failing(failure: RuntimeException): CliCommand = object : CliCommand(CliOptions(databaseFile, false)) {
        override fun execute() {
            throw failure
        }
    }

    private fun update(): Update = Update(
        CliOptions(databaseFile, false),
        CliCommandTestConstants.TEST_JSON_DATA_MODIFIED,
        CliCommandTestConstants.TEST_RESOURCE,
        JsonInsertionMode.AS_FIRST_CHILD.name.replace('_', '-').lowercase(Locale.getDefault()),
        1,
        CliCommandTestConstants.TEST_USER
    )

    private fun newestRevision(): Int = Databases.openJsonDatabase(Paths.get(databaseFile)).use { database ->
        database.beginResourceSession(CliCommandTestConstants.TEST_RESOURCE).use { it.mostRecentRevisionNumber }
    }
}

/**
 * The program with the first durability barrier of its database failing; run in its own process.
 * It takes the options of the update and adds the document itself: a document holds quotation
 * marks, which the command line of a Windows process does not pass on unchanged.
 */
internal object ProgramWithAFailingForce {
    @JvmStatic
    fun main(options: Array<String>) {
        ForceFaults.install(Paths.get(options[1]).toRealPath()).arm(1, Loss.LOST)
        io.sirix.cli.main(arrayOf(*options, CliCommandTestConstants.TEST_JSON_DATA_MODIFIED))
    }
}
