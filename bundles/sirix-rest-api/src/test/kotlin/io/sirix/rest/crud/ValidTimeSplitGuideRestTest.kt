package io.sirix.rest.crud

import io.sirix.spec.Verifies
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import org.junit.jupiter.api.condition.DisabledOnOs
import org.junit.jupiter.api.condition.OS
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Files
import java.nio.file.Path
import java.util.concurrent.TimeUnit

/** Runs the `curl` examples of `docs/VALID_TIME_SPLIT.md` as they stand there, against the server's own routes. */
@Tag("offline")
@Timeout(300)
class ValidTimeSplitGuideRestTest {
    @TempDir
    lateinit var directory: Path

    /** The examples are for a POSIX shell. */
    @Test
    @DisabledOnOs(OS.WINDOWS)
    @Verifies("VTP-602")
    fun everyCallOfTheGuideGivesTheAnswerThatFollowsIt() = runBlocking {
        val guide = Files.readString(Path.of("..", "..", "docs", "VALID_TIME_SPLIT.md"))
        val blocks = BLOCK.findAll(guide).map { it.groupValues[1] to it.groupValues[2] }.toList()
        var answers = 0
        OfflineRestServer.withHttp(directory) { _, port ->
            for ((index, block) in blocks.withIndex()) {
                if (block.first != "bash") continue
                val (language, expected) = blocks[index + 1]
                assertEquals("json", language, block.second)
                val answer = withContext(Dispatchers.IO) { run(block.second.replace("localhost:9443", "127.0.0.1:$port")) }
                assertEquals(withoutSpace(expected), withoutSpace(answer), block.second)
                answers++
            }
        }
        assertTrue(answers > 0, "The guide has no REST call")
    }

    private fun run(script: String): String {
        val output = Files.createTempFile(directory, "answer", ".txt")
        val builder = ProcessBuilder("bash", "-c", script).redirectErrorStream(true).redirectOutput(output.toFile())
        // The server is on this machine, whatever proxy the machine uses for others.
        builder.environment()["no_proxy"] = "127.0.0.1"
        val process = builder.start()
        assertTrue(process.waitFor(60, TimeUnit.SECONDS), script)
        assertEquals(0, process.exitValue(), Files.readString(output))
        return Files.readString(output)
    }

    private fun withoutSpace(text: String) = text.replace(Regex("\\s"), "")

    companion object {
        private val BLOCK = Regex("^```(\\w+)\\n(.*?)^```$", setOf(RegexOption.MULTILINE, RegexOption.DOT_MATCHES_ALL))
    }
}
