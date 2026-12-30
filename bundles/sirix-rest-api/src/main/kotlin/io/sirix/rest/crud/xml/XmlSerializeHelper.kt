package io.sirix.rest.crud.xml

import io.sirix.rest.crud.ConditionalToken
import io.vertx.core.buffer.Buffer
import io.vertx.core.http.HttpHeaders
import io.vertx.ext.web.RoutingContext
import io.sirix.api.xml.XmlResourceSession
import io.sirix.service.xml.serialize.XmlSerializer
import java.io.ByteArrayOutputStream

/**
 * Whether the answer is indented: only with the `prettyPrint` parameter, whatever its value, as for
 * JSON. Without it the answer holds the stored content exactly (REST-226).
 */
internal fun prettyPrints(ctx: RoutingContext): Boolean = ctx.queryParam("prettyPrint").isNotEmpty()

/** The serializer of an XML answer: the item envelope with node keys, indented only on request. */
internal fun XmlSerializer.XmlSerializerBuilder.buildAnswer(ctx: RoutingContext): XmlSerializer {
    emitIDs().emitRESTful().emitRESTSequence()
    if (prettyPrints(ctx)) prettyPrint()
    return build()
}

class XmlSerializeHelper {
    /**
     * Runs [serializer] and sets the response headers. REST-205: a response serializing exactly one
     * revision carries that revision's token, whatever the resource's hash configuration; one
     * serializing several carries none, because no single revision identifies it.
     *
     * @param revisions the revisions the serializer was built for
     */
    fun serializeXml(
        serializer: XmlSerializer,
        out: ByteArrayOutputStream,
        ctx: RoutingContext,
        manager: XmlResourceSession,
        revisions: IntArray
    ): Buffer {
        serializer.call()
        // The serializer already wrote UTF-8 bytes — wrap them wire-ready instead of
        // decoding to a String only for Vert.x to re-encode on end().
        val body = Buffer.buffer(out.toByteArray())

        val response = ctx.response()
        response.setStatusCode(200)
        response.putHeader(HttpHeaders.CONTENT_TYPE, "application/xml")
        if (revisions.size == 1) {
            response.putHeader(HttpHeaders.ETAG, ConditionalToken.entityTag(manager.resourceConfig, revisions[0]))
        }

        return body
    }
}
