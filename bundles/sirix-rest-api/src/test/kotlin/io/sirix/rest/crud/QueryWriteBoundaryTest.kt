package io.sirix.rest.crud

import io.sirix.access.DatabaseConfiguration
import io.sirix.access.Databases
import io.sirix.access.ResourceAccessScope
import io.sirix.access.ResourceConfiguration
import io.sirix.api.json.JsonResourceSession
import io.sirix.spec.Verifies
import io.vertx.core.http.HttpHeaders
import io.vertx.core.http.HttpServerRequest
import io.vertx.ext.auth.User
import io.vertx.ext.auth.authorization.RoleBasedAuthorization
import io.vertx.ext.web.handler.HttpException
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import org.mockito.Mockito
import java.nio.file.Files
import java.nio.file.Path
import java.util.HexFormat

/**
 * REST-226: a change that asks for no right of its own, as a function added later may forget to, is
 * decided where the engine takes it. Each step here calls the engine directly, as such a function would.
 */
@Tag("offline")
@Verifies("REST-226")
class QueryWriteBoundaryTest {

    @TempDir
    lateinit var directory: Path

    private val foreign: Path get() = directory.resolve("foreign")

    private fun database(path: Path) {
        assertTrue(Databases.createJsonDatabase(DatabaseConfiguration(path)))
        create(path, "r")
    }

    private fun create(path: Path, resource: String) = Databases.openJsonDatabase(path).use {
        assertTrue(it.createResource(ResourceConfiguration.newBuilder(resource).build()))
    }

    private fun remove(path: Path, resource: String) = Databases.openJsonDatabase(path).use { it.removeResource(resource) }

    /** The files below [path] with their contents, without the lock file, which names its last owner. */
    private fun files(path: Path): Map<String, String> = Files.walk(path).use { found ->
        found.filter { Files.isRegularFile(it) && it.fileName.toString() != ".lock" }.toList().associate { file ->
            file.toString() to HexFormat.of().formatHex(Files.readAllBytes(file))
        }
    }

    /** Runs [block] as one query of a caller with [roles]. */
    private fun query(vararg roles: String, ifMatch: String? = null, addressed: JsonResourceSession? = null, block: () -> Unit) {
        val user = User.fromName("caller")
        user.authorizations().put("test", roles.map { RoleBasedAuthorization.create(it) }.toSet())
        val request = Mockito.mock(HttpServerRequest::class.java)
        Mockito.`when`(request.getHeader(HttpHeaders.IF_MATCH)).thenReturn(ifMatch)
        ResourceAccessScope.where(QueryWritePolicy(request, QueryRights(user, directory), false, addressed)).run(block)
    }

    private fun refused(status: Int, change: () -> Unit) {
        val failure = assertThrows(RuntimeException::class.java, change)
        assertEquals(status, generateSequence<Throwable>(failure) { it.cause }.filterIsInstance<HttpException>().first().statusCode)
    }

    @Test
    fun aCallerWhoMayOnlyViewChangesNothing() {
        database(foreign)
        query("view") {
            refused(403) { database(directory.resolve("new")) }
            refused(403) { create(foreign, "new") }
            refused(403) { remove(foreign, "r") }
            refused(403) { Databases.removeDatabase(foreign) }
        }
        assertFalse(Databases.existsDatabase(directory.resolve("new")))
        Databases.openJsonDatabase(foreign).use {
            assertTrue(it.existsResource("r"))
            assertFalse(it.existsResource("new"))
        }
    }

    /** What the query created is its own to remove; that it created something is no right to anything else. */
    @Test
    fun aCreatorRemovesItsOwnAndNothingElse() {
        database(foreign)
        query("create") {
            val own = directory.resolve("own")
            database(own)
            create(foreign, "own")
            refused(403) { remove(foreign, "r") }
            refused(403) { Databases.removeDatabase(foreign) }
            remove(foreign, "own")
            remove(own, "r")
            Databases.removeDatabase(own)
            assertFalse(Databases.existsDatabase(own))
        }
        Databases.openJsonDatabase(foreign).use {
            assertTrue(it.existsResource("r"))
            assertFalse(it.existsResource("own"))
        }
    }

    /** The right to create is no right to remove, for a caller who has created nothing as well. */
    @Test
    fun aCallerWhoMayOnlyCreateRemovesNothingOfOthers() {
        database(foreign)
        val before = files(foreign)
        query("create") {
            refused(403) { remove(foreign, "r") }
            refused(403) { Databases.removeDatabase(foreign) }
        }
        assertEquals(before, files(foreign))
    }

    /** Nothing in an empty database asks for the right, so its own removal has to. */
    @Test
    fun anEmptyDatabaseOfOthersIsNotRemovedWithTheCreateRight() {
        assertTrue(Databases.createJsonDatabase(DatabaseConfiguration(foreign)))
        query("create") {
            refused(403) { Databases.removeDatabase(foreign) }
            database(directory.resolve("own"))
            refused(403) { Databases.removeDatabase(foreign) }
        }
        assertTrue(Databases.existsDatabase(foreign))
        query("delete") { Databases.removeDatabase(foreign) }
        assertFalse(Databases.existsDatabase(foreign))
    }

    /** REST-212: a conditional query changes its addressed resource alone, whatever rights its caller has. */
    @Test
    @Verifies("REST-212")
    fun aConditionalQueryCreatesAndRemovesNothing() {
        database(foreign)
        Databases.openJsonDatabase(foreign).use { database ->
            database.beginResourceSession("r").use { session ->
                query("create", "modify", "delete", ifMatch = "*", addressed = session) {
                    val before = files(foreign)
                    refused(409) { database.createResource(ResourceConfiguration.newBuilder("new").build()) }
                    assertEquals(before, files(foreign), "a refused creation leaves every file as it was")
                    refused(409) { database(directory.resolve("new")) }
                    refused(409) { Databases.removeDatabase(foreign) }
                }
            }
            assertFalse(database.existsResource("new"))
        }
        assertFalse(Databases.existsDatabase(directory.resolve("new")))
        assertTrue(Databases.existsDatabase(foreign))
    }
}
