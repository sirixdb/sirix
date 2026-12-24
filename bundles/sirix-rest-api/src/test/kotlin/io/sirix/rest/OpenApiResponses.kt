package io.sirix.rest

import com.networknt.schema.InputFormat
import com.networknt.schema.Schema
import com.networknt.schema.SchemaRegistry
import com.networknt.schema.SpecificationVersion
import io.sirix.rest.crud.DescendantCountRestSupport
import io.vertx.core.MultiMap
import io.vertx.core.Vertx
import io.vertx.core.json.Json
import io.vertx.ext.web.client.WebClient
import io.vertx.ext.web.client.WebClientOptions
import io.vertx.ext.web.client.impl.ClientPhase
import io.vertx.ext.web.client.impl.WebClientInternal
import java.util.concurrent.ConcurrentHashMap

/**
 * Holds every HTTP response a REST test receives against the bundled `openapi.yaml` (REST-101).
 * Suites get their client from [client]; a response the schema does not describe fails the request
 * that received it, so the awaiting test fails with the violation.
 */
internal object OpenApiResponses {
    private const val JSON = "application/json"
    private const val RESOURCE = "/{database}/{resource}"
    private const val ROOT = "/"

    private val document = DescendantCountRestSupport.openApi(DescendantCountRestSupport.bundledOpenApi())
    private val paths = DescendantCountRestSupport.objectAt(document, "paths")
    private val registry = SchemaRegistry.withDefaultDialect(SpecificationVersion.DRAFT_2020_12)
    private val validators = ConcurrentHashMap<Any, Schema>()

    /**
     * A web client that validates each response before the test sees it. A suite that serves the
     * handlers below a path of its own names it in [mounts]; the schema starts after it.
     */
    fun client(vertx: Vertx, options: WebClientOptions = WebClientOptions(), mounts: Set<String> = emptySet()): WebClient {
        val client = WebClient.create(vertx, options)
        (client as WebClientInternal).addInterceptor { context ->
            if (context.phase() == ClientPhase.DISPATCH_RESPONSE) {
                val request = context.requestOptions()
                val response = context.response()
                val violation = runCatching {
                    val uri = request.getURI()
                    val mount = mounts.firstOrNull { uri.startsWith("$it/") }.orEmpty()
                    check(request.method.name(), uri.removePrefix(mount), response.statusCode(), response.headers(),
                        response.bodyAsString())
                }.exceptionOrNull()
                if (violation != null) {
                    context.fail(violation)
                    return@addInterceptor
                }
            }
            context.next()
        }
        return client
    }

    /** @throws AssertionError if the schema does not describe this response to this request */
    fun check(method: String, uri: String, status: Int, headers: MultiMap, body: String?) {
        // A CORS preflight is answered by the transport, not by a documented operation.
        if (method == "OPTIONS") return
        val path = uri.substringBefore('?').ifEmpty { "/" }
        val template = templateOf(path) ?: throw AssertionError("openapi.yaml has no path for $method $path")
        val name = "$method $template -> $status"
        val operation = (paths[template] as Map<*, *>)[method.lowercase()] as? Map<*, *>
            ?: throw AssertionError("openapi.yaml has no operation $method $template")
        val response = DescendantCountRestSupport.resolve(
            document, (operation["responses"] as Map<*, *>)[status.toString()]
                ?: throw AssertionError("$name: undocumented status, body: $body")
        )

        checkHeaders(name, response["headers"] as? Map<*, *> ?: emptyMap<Any, Any>(), headers)
        if (method == "HEAD") return
        val content = response["content"] as? Map<*, *>
        if (body.isNullOrEmpty()) {
            // A write may answer without echoing the document; a read or an error owes its body.
            val bodyRequired = content != null && (status >= 400 || method == "GET")
            if (bodyRequired) throw AssertionError("$name: the documented body is missing")
            return
        }
        val mediaType = headers["Content-Type"]?.substringBefore(';')?.trim()?.lowercase()
        val media = content?.get(mediaType) as? Map<*, *>
            ?: throw AssertionError("$name: undocumented body of type $mediaType: $body")
        if (mediaType == JSON) {
            val selected = status == 200 && method == "GET" && (template == RESOURCE || template == ROOT)
            val schema = if (selected) readSchema(template, uri) else null
            checkValue(name, schema ?: media["schema"] as Map<*, *>, body)
        }
    }

    private fun checkHeaders(name: String, documented: Map<*, *>, headers: MultiMap) {
        for ((header, value) in headers) {
            val definition = documented.entries.firstOrNull { (it.key as String).equals(header, ignoreCase = true) }?.value
            if (definition != null) {
                val documentedHeader = DescendantCountRestSupport.resolve(document, definition)
                checkValue("$name, header $header", documentedHeader["schema"] as Map<*, *>, Json.encode(value))
            } else if (header.equals("ETag", ignoreCase = true) || header.startsWith("Sirix-", ignoreCase = true)) {
                throw AssertionError("$name: undocumented header $header: $value")
            }
        }
    }

    /**
     * Stored JSON has any shape, so the documented alternatives of a read accept every body. The
     * request says which alternative it asked for; hold the body against that one.
     */
    private fun readSchema(template: String, uri: String): Map<*, *>? {
        val parameters = LinkedHashMap<String, String>()
        for (pair in uri.substringAfter('?', "").split('&')) {
            // Like the handlers, the first occurrence of a repeated parameter wins.
            if (pair.isEmpty()) continue
            parameters.putIfAbsent(pair.substringBefore('=').lowercase(), pair.substringAfter('=', ""))
        }
        val revisions = revisionsSelected(parameters)
        val schema = when {
            !parameters["query"].isNullOrEmpty() ->
                if (planWrapped(parameters)) "QueryResultWithPlan" else "QueryResult"
            template == ROOT -> "DatabaseList"
            "diffagainst" in parameters -> "DiffReadRecord"
            revisions == null -> return null
            revisions > 1 -> "MultiRevisionEnvelope"
            "nexttoplevelnodes" in parameters && parameters["nodeid"].let { it != null && it != "0" }
                && parameters["startnodekey"] == parameters["nodeid"] -> "ExhaustedRecordPage"
            "withmetadata" in parameters -> "MetadataWrappedNode"
            else -> return null
        }
        val requested = mapOf("\$ref" to "#/components/schemas/$schema")
        // REST-203: an empty document reads as null, with metadata too.
        return if (schema == "MetadataWrappedNode") mapOf("anyOf" to listOf(requested, mapOf("type" to "null"))) else requested
    }

    /**
     * Whether the query result carries the compiled plan. `plan=true` wraps it, except under a
     * result window, where the server ignores the plan parameters and answers the plain envelope.
     */
    private fun planWrapped(parameters: Map<String, String>): Boolean =
        parameters["plan"].toBoolean() && "startresultseqindex" !in parameters

    /**
     * How many revisions the request serializes, or null when the URI does not say: the timestamp
     * range form resolves its bounds against the stored commits, so only the server knows whether
     * it covers one revision or several. Every other read selects exactly one revision, and a
     * revision range the request spells out says how many it covers.
     */
    private fun revisionsSelected(parameters: Map<String, String>): Int? {
        val start = parameters["start-revision"]
        val end = parameters["end-revision"]
        if (start != null && end != null) {
            val first = start.toIntOrNull() ?: return null
            val last = end.toIntOrNull() ?: return null
            return last - first + 1
        }
        val timestamps = "start-revision-timestamp" in parameters && "end-revision-timestamp" in parameters
        return if (timestamps) null else 1
    }

    private fun checkValue(name: String, schema: Map<*, *>, json: String) {
        val validator = validators.computeIfAbsent(schema) {
            // The components make the document-relative references of the schema resolvable.
            val root = mapOf("components" to document["components"], "allOf" to listOf(schema))
            registry.getSchema(Json.encode(root), InputFormat.JSON)
        }
        val errors = validator.validate(json, InputFormat.JSON)
        if (errors.isNotEmpty()) throw AssertionError("$name violates openapi.yaml: $errors in $json")
    }

    private fun templateOf(path: String): String? {
        if (paths.containsKey(path)) return path
        val segments = path.split('/')
        return paths.keys.map { it as String }.firstOrNull { template ->
            val parts = template.split('/')
            parts.size == segments.size && parts.indices.all {
                parts[it] == segments[it] || parts[it].startsWith('{') && segments[it].isNotEmpty()
            }
        }
    }
}
