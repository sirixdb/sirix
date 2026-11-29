package io.sirix.rest.crud

import io.vertx.ext.web.Route
import io.vertx.ext.web.RoutingContext
import io.sirix.rest.crud.json.JsonCreate
import io.sirix.rest.crud.xml.XmlCreate
import java.nio.file.Path

/**
 * `POST /{database}` (REST-101 `createMultipleResources`): classifies the uploaded parts of a
 * multipart request and hands them to the create handler of their type, which imports every
 * uploaded file as a resource of the database (REST-210).
 *
 * All parts must be of one type, so the whole request can be served by one handler. A part of an
 * unsupported content type, a mixture of JSON and XML parts and a request without an uploaded file
 * are client errors: they used to leave the dispatch with nothing to do, which (for an unsupported
 * or missing part) left the request without a response at all.
 */
class CreateMultipleResources(private val location: Path) {
    private companion object {
        const val JSON_TYPES = "application/json, text/json"
        const val XML_TYPES = "application/xml, text/xml"
    }

    suspend fun handle(ctx: RoutingContext): Route {
        val fileUploads = ctx.fileUploads()
        var isXmlFiles = false
        var isJsonFiles = false

        // Indexed loop over the request's parts: no iterator or lambda per upload.
        for (index in fileUploads.indices) {
            val fileUpload = fileUploads[index]
            when (fileUpload.contentType()) {
                "application/xml", "text/xml" -> isXmlFiles = true
                "application/json", "text/json" -> isJsonFiles = true
                else -> throw IllegalArgumentException(
                    "Uploaded file '${fileUpload.fileName()}' has the unsupported content type " +
                            "'${fileUpload.contentType()}'. Supported are $JSON_TYPES, $XML_TYPES."
                )
            }

            if (isXmlFiles && isJsonFiles) {
                throw IllegalArgumentException("All uploaded files must be either of type XML or JSON.")
            }
        }

        if (!isXmlFiles && !isJsonFiles) {
            throw IllegalArgumentException(
                "No file to store given: a multipart resource creation needs at least one uploaded " +
                        "file of type $JSON_TYPES, $XML_TYPES."
            )
        }

        return if (isXmlFiles) XmlCreate(location).handleUploads(ctx) else JsonCreate(location).handleUploads(ctx)
    }
}
