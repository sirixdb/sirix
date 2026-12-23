package io.sirix.rest.crud

import io.sirix.access.Databases
import io.sirix.access.ResourceConfiguration
import io.sirix.api.json.JsonResourceSession
import io.sirix.api.xml.XmlResourceSession
import io.sirix.rest.OpenApiResponses
import io.sirix.rest.SirixVerticle
import io.sirix.service.json.serialize.JsonSerializer
import io.sirix.service.xml.serialize.XmlSerializer
import io.vertx.core.Handler
import io.vertx.core.Promise
import io.vertx.core.Vertx
import io.vertx.core.buffer.Buffer
import io.vertx.core.http.HttpServer
import io.vertx.core.http.HttpServerOptions
import io.vertx.core.http.HttpServerRequest
import io.vertx.core.json.JsonObject
import io.vertx.ext.web.client.HttpResponse
import io.vertx.ext.web.client.WebClient
import io.vertx.ext.web.client.WebClientOptions
import io.vertx.ext.web.multipart.MultipartForm
import io.vertx.kotlin.coroutines.coAwait
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.mockito.AdditionalAnswers
import org.mockito.Mockito
import org.yaml.snakeyaml.LoaderOptions
import org.yaml.snakeyaml.Yaml
import org.yaml.snakeyaml.constructor.SafeConstructor
import java.io.ByteArrayOutputStream
import java.nio.file.Files
import java.nio.file.Path
import java.util.stream.Collectors

/**
 * Shared harness of the descendant-count REST conformance tests (REST-214, REST-215, REST-216):
 * the real [SirixVerticle] in its offline all-permissions mode on an ephemeral port, as in
 * [PutResourceIncarnationIdTest], plus the creation routes, upload accounting and parsed OpenAPI assertions.
 */
object DescendantCountRestSupport {

    /** Where the verticle keeps its databases when `user.home` is [directory]. */
    fun data(directory: Path): Path = directory.resolve("sirix-data")

    fun database(directory: Path, name: String): Path = data(directory).resolve(name)

    fun contentType(xml: Boolean): String = if (xml) "application/xml" else "application/json"

    /** One resource-creation route that declares `hashType` in the OpenAPI document. */
    enum class Route(val operation: String) {
        /** `PUT /{database}/{resource}`: create or replace one resource from the body. */
        PUT_RESOURCE("put /{database}/{resource}"),

        /** `POST /{database}`: bulk-create resources from a multipart upload. */
        POST_MULTIPART("post /{database}")
    }

    /**
     * Sends a creation request on [route] for resource [resource] of database [db], with the
     * given raw query string (without `?`, may be empty).
     */
    suspend fun create(client: WebClient, port: Int, directory: Path, route: Route, xml: Boolean, db: String,
                       resource: String, query: String, content: String): HttpResponse<Buffer> {
        val suffix = if (query.isEmpty()) "" else "?$query"
        return when (route) {
            Route.PUT_RESOURCE -> client.put(port, "127.0.0.1", "/$db/$resource$suffix")
                .putHeader("content-type", contentType(xml))
                .sendBuffer(Buffer.buffer(content)).coAwait()
            Route.POST_MULTIPART -> {
                val staging = directory.resolve("staging")
                Files.createDirectories(staging)
                val upload = Files.writeString(staging.resolve(resource), content)
                val form = MultipartForm.create().binaryFileUpload("file", resource, upload.toString(), contentType(xml))
                client.post(port, "127.0.0.1", "/$db$suffix").sendMultipartForm(form).coAwait()
            }
        }
    }

    /** The persisted settings document of a resource, or null when the resource does not exist. */
    fun settingsBytes(directory: Path, db: String, resource: String): ByteArray? {
        val file = database(directory, db).resolve("resources").resolve(resource).resolve("ressetting.obj")
        return if (Files.exists(file)) Files.readAllBytes(file) else null
    }

    fun settings(directory: Path, db: String, resource: String): JsonObject =
        JsonObject(String(requireNotNull(settingsBytes(directory, db, resource)) { "no settings for $db/$resource" }))

    /** Opens the resource through the Java API (a fresh database handle) and returns its configuration. */
    fun configuration(directory: Path, xml: Boolean, db: String, resource: String): ResourceConfiguration {
        val path = database(directory, db)
        return if (xml) {
            Databases.openXmlDatabase(path).use { database ->
                database.beginResourceSession(resource).use { it.resourceConfig }
            }
        } else {
            Databases.openJsonDatabase(path).use { database ->
                database.beginResourceSession(resource).use { it.resourceConfig }
            }
        }
    }

    /** The resource's revision count and serialized latest revision, read through a fresh handle. */
    fun snapshot(directory: Path, xml: Boolean, db: String, resource: String): Pair<Int, String> {
        val path = database(directory, db)
        val output = ByteArrayOutputStream()
        val revision = if (xml) {
            Databases.openXmlDatabase(path).use { database ->
                database.beginResourceSession(resource).use { session: XmlResourceSession ->
                    XmlSerializer.newBuilder(session, output).build().call()
                    session.mostRecentRevisionNumber
                }
            }
        } else {
            Databases.openJsonDatabase(path).use { database ->
                database.beginResourceSession(resource).use { session: JsonResourceSession ->
                    JsonSerializer.newBuilder(session, output).build().call()
                    session.mostRecentRevisionNumber
                }
            }
        }
        return revision to output.toString(Charsets.UTF_8)
    }

    /**
     * Entries of the directories a creation request may stage uploads in: the JVM temporary
     * directory (the XML PUT handler stages its body there) and Vert.x's default `file-uploads`
     * directory (multipart bodies). A refused request must leave both as it found them.
     */
    fun uploadEntries(): Set<String> {
        val entries = HashSet<String>()
        for (location in listOf(Path.of(System.getProperty("java.io.tmpdir")), Path.of("file-uploads"))) {
            if (Files.isDirectory(location)) {
                Files.list(location).use { stream ->
                    entries.addAll(stream.map { it.toAbsolutePath().toString() }.collect(Collectors.toSet()))
                }
            }
        }
        return entries
    }

    /** Asserts that a refused request created or changed no database, resource or staged upload. */
    fun assertNothingCreated(directory: Path, db: String, uploadsBefore: Set<String>, context: String) {
        assertTrue(!Files.exists(database(directory, db)), "$context: a refused creation must not create database $db")
        val leftBehind = uploadEntries() - uploadsBefore
        assertTrue(leftBehind.isEmpty(), "$context: a refused creation left uploads behind: $leftBehind")
    }

    fun assertBadRequestNaming(response: HttpResponse<Buffer>, context: String, vararg names: String) {
        assertEquals(400, response.statusCode(), "$context: ${response.bodyAsString()}")
        val body = response.bodyAsString() ?: ""
        for (name in names) {
            assertTrue(body.contains(name), "$context: the 400 must name '$name', was: $body")
        }
    }

    // ---------------------------------------------------------------------------------------------
    // OpenAPI (REST-101)
    // ---------------------------------------------------------------------------------------------

    /** The bundled OpenAPI document, as the module's classpath resource. */
    fun bundledOpenApi(): String =
        requireNotNull(SirixVerticle::class.java.getResourceAsStream("/openapi.yaml")) { "openapi.yaml not bundled" }
            .use { String(it.readAllBytes(), Charsets.UTF_8) }

    fun openApi(document: String): Map<*, *> =
        Yaml(SafeConstructor(LoaderOptions())).load<Map<*, *>>(document)

    fun objectAt(document: Map<*, *>, vararg keys: String): Map<*, *> {
        var current = document
        for (key in keys) current = current[key] as? Map<*, *>
            ?: error("OpenAPI object missing: ${keys.joinToString(".")}")
        return current
    }

    /** [node] itself, or the component it references through `$ref`. */
    fun resolve(document: Map<*, *>, node: Any): Map<*, *> {
        val reference = (node as Map<*, *>)["\$ref"] as? String ?: return node
        return objectAt(document, *reference.removePrefix("#/").split('/').toTypedArray())
    }

    fun componentParameter(document: String, name: String): Map<*, *> =
        objectAt(openApi(document), "components", "parameters", name)

    fun operationsReferencing(document: String, name: String): Set<String> {
        val paths = objectAt(openApi(document), "paths")
        val methods = setOf("get", "put", "post", "delete", "head", "patch", "options", "trace")
        val found = LinkedHashSet<String>()
        for ((path, item) in paths) {
            val pathItem = item as Map<*, *>
            for ((method, operation) in pathItem) {
                if (method !in methods) continue
                val inherited = pathItem["parameters"] as? List<*> ?: emptyList<Any>()
                val parameters = (operation as Map<*, *>)["parameters"] as? List<*> ?: emptyList<Any>()
                if ((inherited + parameters).any {
                    (it as? Map<*, *>)?.get("\$ref") == "#/components/parameters/$name"
                }) found.add("$method $path")
            }
        }
        return found
    }

    // ---------------------------------------------------------------------------------------------
    // The verticle
    // ---------------------------------------------------------------------------------------------

    suspend fun withHttp(directory: Path, block: suspend (WebClient, Int) -> Unit) {
        val vertx = Vertx.vertx()
        // The server factory is the transport boundary: use a real ephemeral listener and retain
        // its public actualPort(), without exposing or reflecting on the verticle's private state.
        val listener = vertx.createHttpServer(HttpServerOptions().setSsl(false))
        val server = Mockito.mock(HttpServer::class.java, AdditionalAnswers.delegatesTo<Any>(listener))
        Mockito.`when`(server.requestHandler(Mockito.any<Handler<HttpServerRequest>>())).thenAnswer { call ->
            val router = call.getArgument<Handler<HttpServerRequest>>(0)
            // Keycloak authentication pauses the stream before coroutine dispatch. The offline
            // all-permissions identity skips that step, so supply the same paused transport here.
            listener.requestHandler { request -> request.pause(); router.handle(request) }
            server
        }
        val facade = Mockito.spy(vertx)
        Mockito.doReturn(server).`when`(facade).createHttpServer(Mockito.any(HttpServerOptions::class.java))
        val context = Mockito.spy(vertx.orCreateContext)
        Mockito.doReturn(JsonObject().put("auth.mode", "none").put("use.http", true).put("port", 0))
            .`when`(context).config()
        val previousHome = System.getProperty("user.home")
        val verticle = try {
            System.setProperty("user.home", directory.toString())
            SirixVerticle()
        } finally {
            System.setProperty("user.home", previousHome)
        }
        verticle.init(facade, context)
        try {
            val started = Promise.promise<Void>()
            verticle.start(started)
            started.future().coAwait()
            // Bound a missing HTTP response; this is a liveness limit, not a latency assertion.
            val client = OpenApiResponses.client(vertx, WebClientOptions().setIdleTimeout(30))
            try {
                block(client, listener.actualPort())
            } finally {
                client.close()
                val stopped = Promise.promise<Void>()
                verticle.stop(stopped)
                stopped.future().coAwait()
            }
        } finally {
            vertx.close().coAwait()
        }
    }
}
