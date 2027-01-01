package io.sirix.rest.crud

import com.fasterxml.jackson.core.JsonProcessingException
import com.fasterxml.jackson.core.json.JsonReadFeature
import com.google.gson.stream.JsonReader
import com.google.gson.stream.MalformedJsonException
import io.netty.handler.codec.http.HttpResponseStatus
import io.vertx.core.json.DecodeException
import io.vertx.core.json.JsonObject
import io.vertx.core.json.jackson.JacksonCodec
import io.vertx.ext.web.RoutingContext
import io.vertx.ext.web.handler.HttpException
import java.io.EOFException
import javax.xml.stream.XMLEventReader
import javax.xml.stream.XMLStreamException

/**
 * REST-231: runs [read], which parses the body of the request, and refuses a body its parser cannot read
 * with 400 and the parser's own message. Every other failure passes unchanged.
 */
internal fun <T> readingBody(read: () -> T): T = try {
    read()
} catch (e: Exception) {
    throw malformedBody(e) ?: e
}

/** The refusal of a body whose parser failed with [failure], or null when something else failed. */
internal fun malformedBody(failure: Throwable): HttpException? {
    val syntax = generateSequence(failure) { it.cause }.firstOrNull(::isSyntaxError) ?: return null
    return HttpException(
        HttpResponseStatus.BAD_REQUEST.code(), "The request body cannot be parsed: ${syntax.message}", failure
    )
}

/** The end of the input is a plain [EOFException] in Gson, as it is for a damaged file: the thrower decides. */
private fun isSyntaxError(failure: Throwable): Boolean =
    failure is DecodeException || failure is JsonProcessingException || failure is MalformedJsonException ||
        failure is XMLStreamException ||
        failure is EOFException && failure.stackTrace.firstOrNull()?.className == JsonReader::class.java.name

/**
 * Reads any [events] still left by the import, which may already have consumed END_DOCUMENT.
 * A second root or other illegal trailing content must be reported by the parser.
 */
internal fun requireDocumentEnd(events: XMLEventReader) {
    while (events.peek() != null && !events.nextEvent().isEndDocument) {
        // Comments, processing instructions and white space may follow the root element.
    }
}

private const val REQUEST_JSON_OBJECT = "sirix.requestJsonObject"

/** The strict JSON object in a request body, or null without a body. REST-231. */
internal fun requestJsonObject(ctx: RoutingContext): JsonObject? {
    val buffer = ctx.body().buffer() ?: return null
    ctx.get<JsonObject>(REQUEST_JSON_OBJECT)?.let { return it }
    val body = readingBody {
        // Vert.x's default JSON codec admits Java comments. Disable them on this parser alone.
        val parser = JacksonCodec.createParser(buffer).disable(JsonReadFeature.ALLOW_JAVA_COMMENTS.mappedFeature())
        JacksonCodec.fromParser(parser, Any::class.java) as? JsonObject
            ?: throw DecodeException("A JSON object body is required")
    }
    // The query routing and serialization stages share one decoded body, as with RequestBody.asJsonObject.
    ctx.put(REQUEST_JSON_OBJECT, body)
    return body
}
