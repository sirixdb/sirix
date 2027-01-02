package io.sirix.rest.crud

import io.sirix.spec.Verifies
import io.vertx.core.buffer.Buffer
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Timeout
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.api.parallel.Isolated
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import org.junit.jupiter.params.provider.ValueSource
import java.net.Socket
import java.net.SocketTimeoutException
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardWatchEventKinds.ENTRY_CREATE
import java.util.concurrent.TimeUnit

@Tag("offline")
@Timeout(60)
@Isolated
class MultipartHashKindValidationTest {
    @TempDir
    lateinit var directory: Path

    @ParameterizedTest
    @CsvSource("true, POSTORDER", "false, POSTORDER", "true, invented", "false, invented")
    fun unsupportedHashKindRejectsAnUnfinishedUploadWithoutStaging(xml: Boolean, kind: String) = runBlocking {
        val uploads = Path.of("file-uploads")
        Files.createDirectories(uploads)
        uploads.fileSystem.newWatchService().use { watcher ->
            uploads.register(watcher, ENTRY_CREATE)
            DescendantCountRestSupport.withHttp(directory) { client, port ->
                val put = client.put(port, "127.0.0.1", "/uploads/doc?hashType=$kind")
                    .putHeader("content-type", DescendantCountRestSupport.contentType(xml))
                    .sendBuffer(Buffer.buffer(content(xml))).coAwait()
                assertEquals(400, put.statusCode())
                withContext(Dispatchers.IO) {
                    Socket("127.0.0.1", port).use { socket ->
                        beginUpload(socket, xml, if (kind.isEmpty()) "" else "?hashType=$kind")
                        val response = try {
                            readResponse(socket)
                        } catch (_: SocketTimeoutException) {
                            null
                        }
                        assertNull(watcher.poll(1, TimeUnit.SECONDS), "REST-216: no upload file may be created, even temporarily")
                        assertNotNull(response, "REST-216: rejection must arrive while the multipart body is unfinished")
                        assertEquals(400, response!!.first)
                        val expected = JsonObject().put("statusCode", 400).put("message",
                            "Unsupported hashType '$kind': the supported values are NONE and ROLLING")
                        assertEquals(expected, JsonObject(response.second))
                        assertEquals(put.bodyAsJsonObject(), JsonObject(response.second))
                        assertFalse(Files.exists(DescendantCountRestSupport.database(directory, "uploads")))
                    }
                }
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = ["useDeweyIDs", "descendantCounts"])
    @Verifies("REST-230")
    fun aValueNoSwitchHasRejectsAnUnfinishedUploadWithoutStaging(switch: String) = runBlocking {
        val uploads = Path.of("file-uploads")
        Files.createDirectories(uploads)
        uploads.fileSystem.newWatchService().use { watcher ->
            uploads.register(watcher, ENTRY_CREATE)
            DescendantCountRestSupport.withHttp(directory) { _, port ->
                withContext(Dispatchers.IO) {
                    Socket("127.0.0.1", port).use { socket ->
                        beginUpload(socket, false, "?$switch=yes")
                        val (status, body) = readResponse(socket)
                        assertEquals(400, status, body)
                        assertTrue(switch in JsonObject(body).getString("message"), body)
                        assertNull(watcher.poll(1, TimeUnit.SECONDS), "no upload file may be created, even temporarily")
                        assertFalse(Files.exists(DescendantCountRestSupport.database(directory, "uploads")))
                    }
                }
            }
        }
    }

    @ParameterizedTest
    @CsvSource("true, ''", "false, ''", "true, NONE", "false, NONE", "true, ROLLING", "false, ROLLING")
    fun supportedHashKindStillStagesAndImportsTheUpload(xml: Boolean, kind: String) = runBlocking {
        val uploads = Path.of("file-uploads")
        Files.createDirectories(uploads)
        uploads.fileSystem.newWatchService().use { watcher ->
            uploads.register(watcher, ENTRY_CREATE)
            DescendantCountRestSupport.withHttp(directory) { _, port ->
                withContext(Dispatchers.IO) {
                    Socket("127.0.0.1", port).use { socket ->
                        beginUpload(socket, xml, if (kind.isEmpty()) "" else "?hashType=$kind")
                        val staged = watcher.poll(10, TimeUnit.SECONDS)
                        assertNotNull(staged, "positive control: an accepted unfinished upload must stage a file")
                        val events = staged!!.pollEvents()
                        assertTrue(events.any { it.kind() == ENTRY_CREATE && Files.exists(uploads.resolve(it.context() as Path)) },
                            "positive control: the upload file exists while the body is unfinished")
                        socket.getOutputStream().write(ENDING.toByteArray(Charsets.UTF_8))
                        socket.getOutputStream().flush()
                        assertEquals(201, readResponse(socket).first)
                    }
                }
            }
        }
        assertEquals(1 to content(xml), DescendantCountRestSupport.snapshot(directory, xml, "uploads", "doc"))
        assertEquals(if (kind.isEmpty()) "NONE" else kind,
            DescendantCountRestSupport.configuration(directory, xml, "uploads", "doc").hashType.name)
    }

    private fun beginUpload(socket: Socket, xml: Boolean, query: String) {
        socket.soTimeout = 10000
        val prefix = "--$BOUNDARY\r\nContent-Disposition: form-data; name=\"file\"; filename=\"doc\"\r\n" +
            "Content-Type: ${DescendantCountRestSupport.contentType(xml)}\r\n\r\n${content(xml)}"
        val headers = "POST /uploads$query HTTP/1.1\r\nHost: localhost\r\n" +
            "Content-Type: multipart/form-data; boundary=$BOUNDARY\r\n" +
            "Content-Length: ${prefix.toByteArray(Charsets.UTF_8).size + ENDING.toByteArray(Charsets.UTF_8).size}\r\n" +
            "Connection: close\r\n\r\n"
        socket.getOutputStream().write((headers + prefix).toByteArray(Charsets.UTF_8))
        socket.getOutputStream().flush()
    }

    private fun readResponse(socket: Socket): Pair<Int, String> {
        val reader = socket.getInputStream().bufferedReader(Charsets.UTF_8)
        val status = requireNotNull(reader.readLine()).split(' ')[1].toInt()
        var length = 0
        while (true) {
            val header = requireNotNull(reader.readLine())
            if (header.isEmpty()) break
            if (header.startsWith("content-length:", ignoreCase = true)) {
                length = header.substringAfter(':').trim().toInt()
            }
        }
        val body = CharArray(length)
        var read = 0
        while (read < length) {
            val count = reader.read(body, read, length - read)
            check(count > 0) { "Incomplete HTTP response body" }
            read += count
        }
        return status to String(body)
    }

    private fun content(xml: Boolean) = if (xml) "<doc/>" else "{\"doc\":true}"

    private companion object {
        const val BOUNDARY = "sirix-hash-kind-validation"
        const val ENDING = "\r\n--$BOUNDARY--\r\n"
    }
}
