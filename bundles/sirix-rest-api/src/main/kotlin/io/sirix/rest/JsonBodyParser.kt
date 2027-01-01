package io.sirix.rest

import com.fasterxml.jackson.core.JsonParser
import com.fasterxml.jackson.core.JsonToken
import com.fasterxml.jackson.core.async.ByteArrayFeeder
import io.sirix.service.json.JsonNumber
import io.sirix.service.json.JsonText
import io.vertx.core.buffer.Buffer
import io.vertx.core.parsetools.JsonEventType
import io.vertx.core.streams.ReadStream
import java.io.IOException

/**
 * Parses a JSON body while it arrives, without holding it as a whole.
 *
 * The parser of Vert.x hands every number with a fraction or an exponent out as a `double`, so `0.10` arrives as `0.1`
 * and `1e400` as infinity. This one reads a number as every other import of SirixDB does ([JsonNumber]), which keeps
 * the number exactly (TXN-921). The body has to be one array or one object, by the rules of every other import (TXN-922).
 *
 * Not thread-safe: all calls have to come from the event loop of [stream]. After [pause] no event is delivered until
 * [resume]; bytes that arrive in between are kept.
 *
 * @param stream the body, or `null` if the caller passes the bytes to [handle] and [end] itself
 */
class JsonBodyParser(stream: ReadStream<Buffer>? = null) {
    /** One token, read as Vert.x' `JsonEvent`; the field name is that of the member it belongs to. */
    class Event(private val type: JsonEventType, private val fieldName: String?, private val value: Any?) {
        fun type() = type

        fun fieldName() = fieldName

        fun value() = value
    }

    private companion object {
        val FACTORY = JsonText.jacksonFactory()
    }

    private val parser: JsonParser = FACTORY.createNonBlockingByteArrayParser()
    private val feeder = parser.nonBlockingInputFeeder as ByteArrayFeeder
    private val waiting = ArrayDeque<ByteArray>()
    private var eventHandler: (Event) -> Unit = {}
    private var failureHandler: (Throwable) -> Unit = { throw it }
    private var endHandler: () -> Unit = {}
    private var paused = false
    private var emitting = false
    private var ended = false
    private var done = false
    private var hasDocument = false
    private var inString = false
    private var isEscaped = false
    private var lastSign = 0

    init {
        stream?.exceptionHandler(::fail)
        stream?.handler(::handle)
        stream?.endHandler { end() }
    }

    fun handler(handler: (Event) -> Unit) {
        eventHandler = handler
    }

    /** Receives the first failure of the body or of [handler]; no event and no end follows it. */
    fun exceptionHandler(handler: (Throwable) -> Unit) {
        failureHandler = handler
    }

    fun endHandler(handler: () -> Unit) {
        endHandler = handler
    }

    fun pause() {
        paused = true
    }

    fun resume() {
        paused = false
        emit()
    }

    /** Takes the next bytes of the body. */
    fun handle(bytes: Buffer) {
        if (done || bytes.length() == 0) return
        waiting.addLast(bytes.bytes)
        emit()
    }

    /** The body is complete. */
    fun end() {
        ended = true
        emit()
    }

    private fun emit() {
        // A handler may call resume while an event is delivered; the loop below goes on then.
        if (emitting) return
        emitting = true
        try {
            while (!paused && !done) {
                val token = parser.nextToken()
                when {
                    token != null && token != JsonToken.NOT_AVAILABLE -> deliver(token)
                    waiting.isNotEmpty() -> {
                        val bytes = waiting.removeFirst()
                        checkEnds(bytes)
                        feeder.feedInput(bytes, 0, bytes.size)
                    }
                    !ended -> return
                    token == null -> {
                        if (!hasDocument) throw IOException("There is no array and no object")
                        done = true
                        endHandler()
                    }
                    else -> feeder.endOfInput()
                }
            }
        } catch (failure: IOException) {
            fail(notJson(failure))
        } catch (failure: NumberFormatException) {
            // An exponent that no number in a store has.
            fail(notJson(failure))
        } finally {
            emitting = false
        }
    }

    /** An IllegalArgumentException is answered with 400. */
    private fun notJson(failure: Exception) =
        IllegalArgumentException("The request body is not JSON: ${failure.message}", failure)

    /**
     * Refuses a comma or a colon in front of a closing bracket. The non-blocking parser of Jackson takes `{"a":}` for
     * `{}`, and `{"a":1,}` if the bytes of the body are cut behind the comma.
     */
    private fun checkEnds(bytes: ByteArray) {
        for (byte in bytes) {
            val sign = byte.toInt()
            if (inString) {
                if (isEscaped) isEscaped = false
                else if (sign == '\\'.code) isEscaped = true
                else if (sign == '"'.code) inString = false
            } else if (sign > ' '.code) {
                if ((sign == '}'.code || sign == ']'.code) && (lastSign == ','.code || lastSign == ':'.code)) {
                    throw IOException("A value or a member is missing in front of '${sign.toChar()}'")
                }
                lastSign = sign
                inString = sign == '"'.code
            }
        }
    }

    private fun fail(failure: Throwable) {
        if (done) return
        done = true
        failureHandler(failure)
    }

    /** The body is one array or one object; the parser itself would go on with the next value. */
    private fun checkDocument(token: JsonToken) {
        val context = parser.parsingContext
        val isOuter = if (token.isStructStart) context.parent.inRoot() else token.isScalarValue && context.inRoot()
        if (!isOuter) return
        if (hasDocument) throw IOException("A value follows the document")
        if (!token.isStructStart) throw IOException("The document is a single value")
        hasDocument = true
    }

    private fun deliver(token: JsonToken) {
        checkDocument(token)
        val event = when (token) {
            JsonToken.FIELD_NAME -> return
            JsonToken.START_OBJECT -> Event(JsonEventType.START_OBJECT, containerName(), null)
            JsonToken.START_ARRAY -> Event(JsonEventType.START_ARRAY, containerName(), null)
            JsonToken.END_OBJECT -> Event(JsonEventType.END_OBJECT, null, null)
            JsonToken.END_ARRAY -> Event(JsonEventType.END_ARRAY, null, null)
            JsonToken.VALUE_STRING -> value(parser.text)
            JsonToken.VALUE_NUMBER_INT, JsonToken.VALUE_NUMBER_FLOAT -> value(JsonNumber.fromJsonParser(parser))
            JsonToken.VALUE_TRUE -> value(true)
            JsonToken.VALUE_FALSE -> value(false)
            JsonToken.VALUE_NULL -> value(null)
            else -> throw IOException("Unexpected token $token")
        }
        eventHandler(event)
    }

    private fun value(value: Any?) = Event(JsonEventType.VALUE, nameIn(parser.parsingContext.inObject()), value)

    /** The context of a start token is the container itself; the member it belongs to is one level up. */
    private fun containerName(): String? = nameIn(parser.parsingContext.parent.inObject())

    private fun nameIn(inObject: Boolean): String? = if (inObject) parser.currentName() else null
}
