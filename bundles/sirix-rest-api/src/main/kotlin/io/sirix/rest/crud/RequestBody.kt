package io.sirix.rest.crud

import com.fasterxml.jackson.core.JsonProcessingException
import com.google.gson.stream.JsonReader
import com.google.gson.stream.MalformedJsonException
import io.netty.handler.codec.http.HttpResponseStatus
import io.vertx.core.json.DecodeException
import io.vertx.core.json.JsonObject
import io.vertx.ext.web.RoutingContext
import io.vertx.ext.web.handler.HttpException
import java.io.EOFException
import javax.xml.stream.XMLEventReader
import javax.xml.stream.XMLStreamException

/**
 * REST-227: runs [read], which parses the body of the request, and refuses a body its parser cannot read
 * with 400 and the parser's own message. Every other failure passes unchanged.
 */
internal inline fun <T> readingBody(read: () -> T): T = try {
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
 * Reads [events] behind the root element the import took: a second one, or any other content an XML
 * document cannot hold there, is a syntax error the parser reports only when it is asked for it.
 */
internal fun requireDocumentEnd(events: XMLEventReader) {
    while (!events.nextEvent().isEndDocument) {
        // Comments, processing instructions and white space may follow the root element.
    }
}

/** The JSON object in the body of a query request, or null without a body. */
internal fun queryBody(ctx: RoutingContext): JsonObject? = readingBody { ctx.body().asJsonObject() }
