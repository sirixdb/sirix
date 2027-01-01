package io.sirix.rest.crud

import com.sun.net.httpserver.HttpServer
import io.brackit.query.atomic.Str
import io.brackit.query.node.parser.DocumentParser
import io.sirix.access.Databases
import io.sirix.access.ResourceConfiguration
import io.sirix.io.StorageType
import io.sirix.query.SirixCompileChain
import io.sirix.query.SirixQueryContext
import io.sirix.query.json.BasicJsonDBStore
import io.sirix.query.json.JsonDBItem
import io.sirix.query.node.BasicXmlDBStore
import io.sirix.query.node.XmlDBNode
import io.sirix.service.json.serialize.JsonSerializer
import io.sirix.service.xml.content.XmlContent
import io.sirix.service.xml.serialize.XmlSerializer
import io.sirix.spec.Verifies
import io.sirix.rest.crud.json.JsonSessionDBStore
import io.sirix.rest.crud.xml.XmlSessionDBStore
import io.sirix.rest.routerFailureHandler
import io.vertx.core.Future
import io.vertx.core.http.HttpServerRequest
import io.vertx.core.http.HttpServerResponse
import io.vertx.ext.auth.User
import io.vertx.ext.auth.authorization.AuthorizationProvider
import io.vertx.ext.auth.authorization.RoleBasedAuthorization
import io.vertx.ext.auth.oauth2.OAuth2Auth
import io.vertx.ext.web.RoutingContext
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.mockito.Mockito
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import java.io.ByteArrayOutputStream
import java.nio.charset.StandardCharsets
import java.net.InetSocketAddress
import java.nio.file.Files
import java.nio.file.Path
import java.util.concurrent.atomic.AtomicInteger

@Tag("offline")
class ContentImportAuthorizationTest {
    @TempDir
    lateinit var directory: Path

    @ParameterizedTest
    @ValueSource(strings = ["jn:import", "jn:load", "xn:import", "xn:load", "jn:replace-resource-from", "xn:replace-resource-from"])
    fun serverFilesAndUrlsAreRejectedBeforeAnyMutation(function: String) {
        val json = function.startsWith("jn:")
        val secret = if (json) "{\"secret\":true}" else "<secret>private</secret>"
        val file = Files.writeString(directory.resolve("server-secret"), secret)
        val requests = AtomicInteger()
        val server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
        server.createContext("/secret") { exchange ->
            requests.incrementAndGet()
            val bytes = secret.toByteArray()
            exchange.sendResponseHeaders(200, bytes.size.toLong())
            exchange.responseBody.use { it.write(bytes) }
        }
        server.start()
        try {
            withStore(json, arrayOf("view", "create", "modify", "delete")) { fixture ->
                val sources = listOf(file.toString(), file.toUri().toString(), "http://127.0.0.1:${server.address.port}/secret")
                for (source in sources) {
                    val query = call(function, "doc", source)
                    assertStatus(400) { fixture.run(query) }
                    assertEquals(1, fixture.revision())
                    assertEquals(setOf("doc"), fixture.resources())
                }
                assertEquals(0, requests.get(), "No server-side HTTP request may be attempted")
            }
        } finally {
            server.stop(0)
        }
    }

    @ParameterizedTest
    @ValueSource(strings = ["jn:load", "xn:load"])
    fun invalidLaterInputCannotPartiallyLoadAContentSequence(function: String) {
        val json = function.startsWith("jn:")
        val first = if (json) "{}" else "<root/>"
        val source = directory.resolve("server-source").toUri().toString()
        withStore(json, arrayOf("view", "create", "modify", "delete")) { fixture ->
            assertStatus(400) { fixture.run("$function('auth',(),('$first','$source'),false())") }
            assertEquals(setOf("doc"), fixture.resources())
            assertEquals(1, fixture.revision())
        }
    }

    @ParameterizedTest
    @ValueSource(strings = ["xn:import", "xn:load"])
    fun xmlContentCannotResolveExternalEntities(function: String) {
        val secret = Files.writeString(directory.resolve("entity-secret"), "private")
        val xml = "<!DOCTYPE root [<!ENTITY secret SYSTEM \"${secret.toUri()}\">]><root>&secret;</root>"
        withStore(false, arrayOf("view", "create", "modify", "delete")) { fixture ->
            assertStatus(400) { fixture.run(call(function, "doc", xml)) }
            assertEquals(1, fixture.revision())
        }
    }

    /** A query is given a document by the same rules as every other way in. */
    @ParameterizedTest
    @ValueSource(strings = ["xn:import", "xn:load", "xn:replace-resource-from"])
    @Verifies("JAPI-320")
    fun aDocumentTypeHasOneInterpretationInAQuery(function: String) {
        val secret = Files.writeString(directory.resolve("entity-secret"), "treasure").toUri().toString()
        val resource = if (function == "xn:load") "fresh" else "doc"
        withStore(false, arrayOf("view", "create", "modify", "delete")) { fixture ->
            for (refused in XmlContent.refusedDocuments(secret)) {
                val failure = assertStatus(400) { fixture.run(call(function, resource, refused.document.replace("&", "&amp;"))) }
                assertTrue(failure.contains(refused.named), refused.document.take(200) + failure)
                assertFalse(failure.contains("treasure"), failure)
                assertEquals(1, fixture.revision())
                assertEquals(setOf("doc"), fixture.resources())
                if (refused.withoutDefinitions == null) {
                    val chosen = assertStatus(400) {
                        fixture.run(call(function, resource, refused.document.replace("&", "&amp;"))
                            .replace(Regex("\\)$"), ",{'${XmlContent.OPTION}':true()})"))
                    }
                    assertTrue(chosen.contains(refused.stillNamed), refused.document.take(200) + chosen)
                }
            }
            fixture.run(call(function, resource, XmlContent.DECLARED.replace("&", "&amp;")))
            assertEquals(XmlContent.DECLARED_ITEMS, storedXml(resource))
            if (function != "xn:load") {
                val named = "<!DOCTYPE p PUBLIC '-//p' '$secret' [<!ATTLIST p a CDATA 'd'>]><p> </p>"
                fixture.run(call(function, resource, named).replace(Regex("\\)$"), ",{'${XmlContent.OPTION}':true()})"))
                assertEquals(XmlContent.of("<p a='d'> </p>"), storedXml(resource))
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = ["jn:import", "xn:import"])
    fun importRequiresModifyAndAnExistingResource(function: String) {
        val json = function.startsWith("jn:")
        val content = if (json) "{\"stable\":1,\"value\":2}" else "<root><stable>1</stable><value>2</value></root>"
        withStore(json, arrayOf("auth-view")) { fixture ->
            assertStatus(403) { fixture.run(call(function, "doc", content)) }
            assertEquals(1, fixture.revision())
            assertFalse(fixture.hasWriter())
        }
        withStore(json, arrayOf("auth-view", "auth-modify"), initialize = false) { fixture ->
            fixture.run(call(function, "doc", content))
            assertEquals(2, fixture.revision())
            assertStatus(400) { fixture.run(call(function, "fresh", content)) }
            assertEquals(setOf("doc"), fixture.resources())
        }
        withStore(json, arrayOf("auth-view", "auth-create"), initialize = false) { fixture ->
            assertStatus(403) { fixture.run(call(function, "doc", content)) }
            assertStatus(400) { fixture.run(call(function, "fresh", content)) }
            assertEquals(setOf("doc"), fixture.resources())
            assertFalse(fixture.hasWriter())
        }
    }

    @ParameterizedTest
    @ValueSource(strings = ["jn:import", "xn:import"])
    fun emptyExistingResourcesRequireModifyBeforeInputProcessing(function: String) {
        val json = function.startsWith("jn:")
        val content = if (json) "{\"value\":1}" else "<root>imported</root>"
        val invalid = if (json) "{broken" else "<broken"
        withStore(json, arrayOf("auth-view"), empty = true) { fixture ->
            assertStatus(403) { fixture.run(call(function, "doc", content)) }
            assertStatus(403) { fixture.run(call(function, "doc", invalid)) }
            assertEquals(0, fixture.revision())
            assertEquals(setOf("doc"), fixture.resources())
            assertFalse(fixture.hasWriter())
        }
        withStore(json, arrayOf("auth-view", "auth-create"), initialize = false) { fixture ->
            assertStatus(403) { fixture.run(call(function, "doc", content)) }
            assertStatus(403) { fixture.run(call(function, "doc", invalid)) }
            assertEquals(0, fixture.revision())
            assertEquals(setOf("doc"), fixture.resources())
            assertFalse(fixture.hasWriter())
        }
        withStore(json, arrayOf("auth-view", "auth-modify"), initialize = false) { fixture ->
            val imported = fixture.run(call(function, "doc", content))
            assertEquals(1, fixture.revision())
            assertEquals(setOf("doc"), fixture.resources())
            assertFalse(fixture.hasWriter())
            if (json) {
                val session = (imported as JsonDBItem).resourceSession
                val output = StringBuilder()
                JsonSerializer.Builder(session, output, 1).build().call()
                assertEquals(content, output.toString())
                session.beginNodeReadOnlyTrx(0).use { assertFalse(it.hasFirstChild()) }
            } else {
                val session = (imported as XmlDBNode).trx.resourceSession
                val output = ByteArrayOutputStream()
                XmlSerializer.newBuilder(session, output, 1).build().call()
                assertEquals(content, output.toString(StandardCharsets.UTF_8))
                session.beginNodeReadOnlyTrx(0).use { assertFalse(it.hasFirstChild()) }
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = ["jn:load", "xn:load"])
    fun loadsAcceptInlineContentAndRequireCreate(function: String) {
        val json = function.startsWith("jn:")
        val content = if (json) "{\"value\":2}" else "<root>2</root>"
        withStore(json, arrayOf("view")) { fixture ->
            assertStatus(403) { fixture.run(call(function, "fresh", content)) }
            assertFalse(fixture.resources().contains("fresh"))
        }
        withStore(json, arrayOf("view", "create"), initialize = false) { fixture ->
            fixture.run(call(function, "fresh", content))
            assertTrue(fixture.resources().contains("fresh"))
            assertEquals(1, fixture.revision("fresh"))
        }
    }

    /**
     * A load never writes into an existing resource (#1384): with create-new false an existing name
     * is refused as a client error whatever the caller may do, and nothing is written. Writing into
     * an existing resource is xn:import's job, which needs MODIFY.
     */
    @Test
    fun xmlLoadNeverWritesIntoAnExistingResource() {
        val query = "xn:load('auth','doc','<added/>')"
        for (roles in listOf(arrayOf("view", "create"), arrayOf("view", "create", "modify"))) {
            withStore(false, roles) { fixture ->
                assertStatus(400) { fixture.run(query) }
                assertEquals(1, fixture.revision())
                assertFalse(fixture.hasWriter())
            }
        }
        withStore(false, arrayOf("view", "create", "modify")) { fixture ->
            fixture.run(call("xn:import", "doc", "<added/>"))
            assertEquals(2, fixture.revision())
        }
    }

    @Test
    fun repeatedXmlLoadInputsCloseEachWriter() {
        withStore(false, arrayOf("view", "create")) { fixture ->
            fixture.run("xn:load('auth','many',('<a/>','<b/>'))")
            assertEquals(setOf("doc", "resource2", "resource3"), fixture.resources())
            for ((resource, expected) in listOf("resource2" to "a", "resource3" to "b")) {
                assertEquals(1, fixture.revision(resource))
                assertFalse(fixture.hasWriter(resource))
                val name = fixture.run("local-name(xn:doc('auth','$resource')/*)") as Str
                assertEquals(expected, name.stringValue())
            }
            assertEquals(1, fixture.revision("doc"))
        }
    }

    @ParameterizedTest
    @ValueSource(strings = ["doc", "fresh"])
    fun xmlLoadThenImportCanReuseTheSameContext(resource: String) {
        withStore(false, arrayOf("view", "create", "modify", "delete")) { fixture ->
            if (resource == "doc") {
                assertStatus(400) { fixture.run("xn:load('auth','$resource','<loaded/>')") }
                assertEquals(1, fixture.revision(resource))
                assertFalse(fixture.hasWriter(resource))
            } else {
                fixture.run("xn:load('auth','$resource','<loaded/>')")
            }
            fixture.run(call("xn:import", resource, "<imported/>"))
            assertEquals(2, fixture.revision(resource))
            val name = fixture.run("local-name(xn:doc('auth','$resource')/*)") as Str
            assertEquals("imported", name.stringValue())
            assertFalse(fixture.hasWriter(resource))
        }
    }

    @ParameterizedTest
    @ValueSource(strings = ["jn:load", "xn:load"])
    /**
     * A load into an existing database adds a free name; a taken name is refused without writes.
     */
    fun loadsRefuseTakenNamesAndAddingKeepsTheRest(function: String) {
        val json = function.startsWith("jn:")
        val content = if (json) "{}" else "<root/>"
        withStore(json, arrayOf("view", "create", "modify")) { fixture ->
            assertStatus(400) { fixture.run("$function('auth','doc','$content',true())") }
            assertEquals(setOf("doc"), fixture.resources())
            assertEquals(1, fixture.revision())
            fixture.run("$function('auth','fresh','$content')")
            assertEquals(setOf("doc", "fresh"), fixture.resources())
            assertEquals(1, fixture.revision())
        }
    }

    @Test
    fun xmlNodeReplacementWorksThroughTheRestStore() {
        withStore(false, arrayOf("view", "create", "modify", "delete")) { fixture ->
            fixture.run("xn:replace-resource('auth','doc',<replacement/>)")
            assertEquals(1, fixture.revision())
            assertEquals(setOf("doc"), fixture.resources())
            assertEquals("replacement",
                (fixture.run("local-name(xn:doc('auth','doc')/*)") as Str).stringValue())
            assertFalse(fixture.hasWriter())
        }
    }

    @Test
    fun xmlReplacementFromUsesValidatedInlineContentThroughTheRestStore() {
        withStore(false, arrayOf("view", "create", "modify", "delete")) { fixture ->
            fixture.run("xn:replace-resource-from('auth','doc','<replacement/>')")
            assertEquals(1, fixture.revision())
            assertEquals("replacement",
                (fixture.run("local-name(xn:doc('auth','doc')/*)") as Str).stringValue())
            assertStatus(400) { fixture.run("xn:replace-resource-from('auth','doc','<broken')") }
            assertEquals(1, fixture.revision())
            assertEquals("replacement",
                (fixture.run("local-name(xn:doc('auth','doc')/*)") as Str).stringValue())
            assertFalse(fixture.hasWriter())
        }
    }

    private fun call(function: String, resource: String, content: String): String =
        "$function('auth','$resource','${content.replace("'", "''")}')"


    private class Fixture(
        val context: SirixQueryContext,
        val chain: SirixCompileChain,
        val user: User,
        val authz: AuthorizationProvider,
        val revision: (String) -> Int,
        val resources: () -> Set<String>,
        val writer: (String) -> Boolean
    ) {
        fun run(query: String) = PermissionCheckingQuery(chain, query, Mockito.mock(OAuth2Auth::class.java), user, authz).evaluate(context)
        fun revision(resource: String = "doc") = revision.invoke(resource)
        fun hasWriter(resource: String = "doc") = writer(resource)
    }

    private fun withStore(json: Boolean, roles: Array<String>, initialize: Boolean = true, empty: Boolean = false, body: (Fixture) -> Unit) {
        val user = User.fromName("import-test")
        user.authorizations().put("test", roles.map { RoleBasedAuthorization.create(it) }.toSet())
        val authz = Mockito.mock(AuthorizationProvider::class.java)
        Mockito.`when`(authz.getAuthorizations(Mockito.any())).thenReturn(Future.succeededFuture())
        val routing = Mockito.mock(RoutingContext::class.java)
        if (json) {
            BasicJsonDBStore.newBuilder().location(directory).storageType(StorageType.FILE_CHANNEL).build().use { store ->
                if (initialize) {
                    if (Databases.existsDatabase(directory.resolve("auth"))) store.drop("auth")
                    if (empty) {
                        store.create("auth").database.createResource(ResourceConfiguration.newBuilder("doc")
                            .storageType(StorageType.FILE_CHANNEL).build())
                    } else {
                        store.create("auth", "doc", "{\"stable\":1,\"value\":1}")
                    }
                }
                val guarded = JsonSessionDBStore(routing, store, user, authz, resultWindow = false)
                SirixQueryContext.createWithJsonStore(guarded).use { context ->
                    SirixCompileChain.createWithJsonStore(guarded).use { chain ->
                        val collection = store.lookup("auth")!!
                        body(Fixture(context, chain, user, authz,
                            { name -> collection.database.beginResourceSession(name).mostRecentRevisionNumber },
                            { collection.database.listResources().map { it.fileName.toString() }.toSet() },
                            { name -> collection.database.beginResourceSession(name).nodeTrx.isPresent }))
                    }
                }
            }
        } else {
            BasicXmlDBStore.newBuilder().location(directory).build().use { store ->
                if (initialize) {
                    if (Databases.existsDatabase(directory.resolve("auth"))) store.drop("auth")
                    if (empty) {
                        store.create("auth").database.createResource(ResourceConfiguration.newBuilder("doc")
                            .storageType(StorageType.FILE_CHANNEL).build())
                    } else {
                        store.create("auth", "doc", DocumentParser("<root><stable>1</stable><value>1</value></root>"))
                    }
                }
                val guarded = XmlSessionDBStore(routing, store, user, authz, resultWindow = false)
                SirixQueryContext.createWithNodeStore(guarded).use { context ->
                    SirixCompileChain.createWithNodeStore(guarded).use { chain ->
                        val collection = store.lookup("auth")!!
                        body(Fixture(context, chain, user, authz,
                            { name -> collection.database.beginResourceSession(name).mostRecentRevisionNumber },
                            { collection.database.listResources().map { it.fileName.toString() }.toSet() },
                            { name -> collection.database.beginResourceSession(name).nodeTrx.isPresent }))
                    }
                }
            }
        }
    }

    /** @return the messages of the failure and its causes */
    private fun assertStatus(status: Int, action: () -> Unit): String {
        val failure = assertThrows(RuntimeException::class.java, action)
        val routing = Mockito.mock(RoutingContext::class.java)
        val response = Mockito.mock(HttpServerResponse::class.java, Mockito.RETURNS_SELF)
        Mockito.`when`(routing.statusCode()).thenReturn(500)
        Mockito.`when`(routing.failure()).thenReturn(failure)
        Mockito.`when`(routing.request()).thenReturn(Mockito.mock(HttpServerRequest::class.java))
        Mockito.`when`(routing.response()).thenReturn(response)
        routerFailureHandler().handle(routing)
        Mockito.verify(response).setStatusCode(status)
        return generateSequence(failure as Throwable) { it.cause }.joinToString("\n") { "${it.message}" }
    }

    private fun storedXml(resource: String): List<String> =
        Databases.openXmlDatabase(directory.resolve("auth")).use { database ->
            database.beginResourceSession(resource).use { session -> XmlContent.of(session) }
        }
}
