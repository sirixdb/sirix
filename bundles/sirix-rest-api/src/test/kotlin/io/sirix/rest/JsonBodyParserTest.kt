package io.sirix.rest

import io.sirix.access.trx.node.json.JsonImportRoutesPropertyTest
import io.sirix.access.trx.node.json.Rfc8259
import io.sirix.spec.Verifies
import io.vertx.core.Handler
import io.vertx.core.buffer.Buffer
import io.vertx.core.parsetools.JsonEventType
import io.vertx.core.parsetools.JsonParser
import io.vertx.core.streams.ReadStream
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertInstanceOf
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import java.io.IOException
import java.math.BigDecimal
import java.math.BigInteger

/** A JSON body is read exactly, wherever the network cuts it (TXN-921). */
@Tag("offline")
class JsonBodyParserTest {
    private companion object {
        const val WHOLE = "{\"\":1,\"a\":[-0,\"é日😀\\u0000\",{\"b\":{},\"c\":[]},true,false,null,[[7]]],\"d\":\"\"," +
            "\"é\":9223372036854775807,\"e\":null}"
        const val NUMBERS = "[0.10,-0.0,1e400,1E-400,12345678901234567.25,2.5e3,-1e-7,9223372036854775808,2147483648,1]"
        const val END = "end"
    }

    private fun describe(type: Any?, name: String?, value: Any?) = "$type $name ${value?.javaClass?.simpleName} $value"

    /** What the parser delivers for [text] in pieces of [size] bytes, and at the end [END] or the failure. */
    private fun events(text: ByteArray, size: Int = text.size, pauseAfter: Int = Int.MAX_VALUE): List<Any> {
        val seen = ArrayList<Any>()
        val parser = JsonBodyParser()
        parser.handler { event ->
            seen.add(describe(event.type(), event.fieldName(), event.value()))
            if (seen.size % pauseAfter == 0) parser.pause()
        }
        parser.exceptionHandler { seen.add(it) }
        parser.endHandler { seen.add(END) }
        var from = 0
        while (from < text.size) {
            val to = minOf(from + size, text.size)
            parser.handle(Buffer.buffer(text.copyOfRange(from, to)))
            from = to
        }
        parser.end()
        while (seen.lastOrNull().let { it !== END && it !is Throwable }) {
            val before = seen.size
            parser.resume()
            assertTrue(seen.size > before, "nothing follows $seen")
        }
        return seen
    }

    @Test
    @Verifies("TXN-921")
    fun aBodyWithoutFractionsReadsAsVertxReadsIt() {
        val expected = ArrayList<Any>()
        val reference = JsonParser.newParser()
        reference.handler { expected.add(describe(it.type(), it.fieldName(), it.value())) }
        reference.endHandler { expected.add(END) }
        reference.handle(Buffer.buffer(WHOLE))
        reference.end()
        // Vert.x widens every integer; a store keeps the narrowest type (FMT-305).
        val actual = events(WHOLE.toByteArray()).map { (it as String).replace(" Integer ", " Long ") }
        assertEquals(expected, actual)
    }

    @Test
    @Verifies("TXN-921")
    fun everyNumberIsReadExactly() {
        val numbers = ArrayList<Any?>()
        val parser = JsonBodyParser()
        parser.handler { if (it.type() == JsonEventType.VALUE) numbers.add(it.value()) }
        parser.handle(Buffer.buffer(NUMBERS))
        parser.end()
        assertEquals(
            listOf(
                BigDecimal("0.10"), BigDecimal("0.0"), BigDecimal("1e400"), BigDecimal("1E-400"),
                BigDecimal("12345678901234567.25"), 2500.0, -1e-7, BigInteger("9223372036854775808"), 2147483648L, 1
            ).map { it.toString() }, numbers.map { it.toString() }
        )
    }

    @ParameterizedTest
    @ValueSource(strings = [WHOLE, NUMBERS, " [1] ", "{}\n", "12.50", "\"é\"", "null"])
    @Verifies("TXN-921")
    fun theCutsAndThePausesDoNotMatter(text: String) {
        val bytes = text.toByteArray()
        val expected = events(bytes)
        assertEquals(END, expected.last())
        for (size in 1..bytes.size) {
            assertEquals(expected, events(bytes, size), "$size")
            assertEquals(expected, events(bytes, size, 1), "$size")
            assertEquals(expected, events(bytes, size, 3), "$size")
        }
    }

    @ParameterizedTest
    @ValueSource(strings = ["[1", "{\"a\"", "[1}", "\"a", "tru", "[1.]", "[NaN]", "[\u0001]", "{a:1}", " ", "1 2", "1,", "null[]", "\"a\"1", "01", "[1][2]", "{}1", "[1]]",
        "[{\"a\":}]", "{\"a\":1,}", "[1, ]", "{\"a\": }", "{\"a\":1,\n}", "[1e99999999999]"])
    @Verifies("TXN-921")
    fun aDamagedBodyFailsOnceAndDoesNotEnd(text: String) {
        val bytes = text.toByteArray()
        for (size in 1..bytes.size) {
            val seen = events(bytes, size)
            assertInstanceOf(IllegalArgumentException::class.java, seen.last())
            assertEquals(1, seen.count { it is Throwable })
            assertTrue(END !in seen)
        }
    }

    /** Every text that another import refuses is refused here as well, and every other one is taken. */
    @Test
    @Verifies("TXN-922")
    fun aBodyIsTakenAsEveryOtherImportTakesIt() {
        for (text in JsonImportRoutesPropertyTest.texts()) {
            val bytes = text.toByteArray()
            if (text.contains("\\uD800")) continue // half a pair is JSON; the store refuses it
            val isJson = Rfc8259.read(bytes) != null
            val sizes = if (bytes.size < 60) 1..maxOf(1, bytes.size) else listOf(7, 4096, bytes.size)
            for (size in sizes) {
                assertEquals(isJson, events(bytes, size).last() == END, "$size: ${text.take(80)}")
            }
        }
    }

    /** A long body is not held back until its end. */
    @Test
    @Verifies("TXN-921")
    fun whatHasArrivedIsDelivered() {
        val seen = ArrayList<Any?>()
        val parser = JsonBodyParser()
        parser.handler { if (it.type() == JsonEventType.VALUE) seen.add(it.value()) }
        parser.handle(Buffer.buffer("[1,\"a\",2"))
        assertEquals(listOf<Any?>(1, "a"), seen)
        parser.handle(Buffer.buffer(",3]"))
        assertEquals(listOf<Any?>(1, "a", 2, 3), seen)
        parser.end()
    }

    /** A connection that breaks is a failure of the body, not its end. */
    @Test
    @Verifies("TXN-921")
    fun aStreamThatFailsFailsTheBody() {
        val stream = BrokenStream()
        val seen = ArrayList<Any?>()
        val parser = JsonBodyParser(stream)
        parser.handler { if (it.type() == JsonEventType.VALUE) seen.add(it.value()) }
        parser.exceptionHandler { seen.add(it) }
        parser.endHandler { seen.add(END) }
        stream.data!!.handle(Buffer.buffer("[1,"))
        val failure = IOException("connection reset")
        stream.failure!!.handle(failure)
        stream.data!!.handle(Buffer.buffer("2]"))
        stream.end!!.handle(null)
        assertEquals(listOf<Any?>(1, failure), seen)
    }

    private class BrokenStream : ReadStream<Buffer> {
        var data: Handler<Buffer>? = null
        var failure: Handler<Throwable>? = null
        var end: Handler<Void?>? = null

        override fun handler(handler: Handler<Buffer>?) = apply { data = handler }

        override fun exceptionHandler(handler: Handler<Throwable>?) = apply { failure = handler }

        override fun endHandler(handler: Handler<Void?>?) = apply { end = handler }

        override fun pause() = this

        override fun resume() = this

        override fun fetch(amount: Long) = this
    }
}
