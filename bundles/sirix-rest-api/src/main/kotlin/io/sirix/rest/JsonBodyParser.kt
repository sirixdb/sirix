package io.sirix.rest

import com.fasterxml.jackson.core.JsonFactory
import com.fasterxml.jackson.core.JsonParser
import com.fasterxml.jackson.core.JsonToken
import com.fasterxml.jackson.core.async.ByteArrayFeeder
import io.sirix.service.json.JsonNumber
import io.vertx.core.buffer.Buffer
import io.vertx.core.parsetools.JsonEventType
import io.vertx.core.streams.ReadStream
import java.io.IOException

/**
 * Parses a JSON body while it arrives, without holding it as a whole.
 *
 * The parser of Vert.x hands every number with a fraction or an exponent out as a `double`, so `0.10` arrives as `0.1`
 * and `1e400` as infinity. This one reads a number as every other import of SirixDB does ([JsonNumber]), which keeps
 * the number exactly (TXN-921).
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
        val FACTORY = JsonFactory()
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
                        feeder.feedInput(bytes, 0, bytes.size)
                    }
                    !ended -> return
                    token == null -> {
                        done = true
                        endHandler()
                    }
                    else -> feeder.endOfInput()
                }
            }
        } catch (failure: IOException) {
            // An IllegalArgumentException is answered with 400.
            fail(IllegalArgumentException("The request body is not JSON: ${failure.message}", failure))
        } finally {
            emitting = false
        }
    }

    private fun fail(failure: Throwable) {
        if (done) return
        done = true
        failureHandler(failure)
    }

    private fun deliver(token: JsonToken) {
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
