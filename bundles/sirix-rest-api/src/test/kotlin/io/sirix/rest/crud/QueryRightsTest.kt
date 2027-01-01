package io.sirix.rest.crud

import io.sirix.access.DatabaseConfiguration
import io.sirix.access.Databases
import io.sirix.rest.AuthRole
import io.sirix.spec.Verifies
import io.vertx.ext.auth.User
import io.vertx.ext.auth.authorization.RoleBasedAuthorization
import io.vertx.ext.web.handler.HttpException
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Files
import java.nio.file.Path

/** REST-226: which database a per-database role names, however the server's data directory is reached. */
@Tag("offline")
@Verifies("REST-226")
class QueryRightsTest {

    @TempDir
    lateinit var directory: Path

    private fun rights(location: Path, vararg roles: String): QueryRights {
        val user = User.fromName("caller")
        user.authorizations().put("test", roles.map { RoleBasedAuthorization.create(it) }.toSet())
        return QueryRights(user, location)
    }

    private fun refused(rights: QueryRights, database: Path, vararg roles: AuthRole) =
        assertEquals(403, assertThrows(HttpException::class.java) { rights.require(database, *roles) }.statusCode)

    @Test
    fun aDataDirectoryBehindASymbolicLinkNamesItsDatabasesAlike() {
        val real = Files.createDirectories(directory.resolve("volume/data"))
        val link = Files.createSymbolicLink(directory.resolve("data"), real)
        Databases.createJsonDatabase(DatabaseConfiguration(real.resolve("tenant/orders")))
        for (location in listOf(real, link)) {
            for (existing in listOf(real, link).map { it.resolve("tenant/orders") }) {
                rights(location, "tenant/orders-modify").require(existing, AuthRole.MODIFY)
                refused(rights(location, "orders-modify"), existing, AuthRole.MODIFY)
            }
            for (planned in listOf(real, link).map { it.resolve("tenant/new") }) {
                rights(location, "tenant/new-create").require(planned, AuthRole.CREATE)
                refused(rights(location, "new-create"), planned, AuthRole.CREATE)
            }
        }
    }

    @Test
    fun aLinkOutOfTheDataDirectoryNamesNoDatabaseOfIt() {
        val data = Files.createDirectory(directory.resolve("data"))
        Databases.createJsonDatabase(DatabaseConfiguration(directory.resolve("outside")))
        val link = Files.createSymbolicLink(data.resolve("link"), directory.resolve("outside"))
        refused(rights(data, "link-modify", "outside-modify", "../outside-modify"), link, AuthRole.MODIFY)
        rights(data, "modify").require(link, AuthRole.MODIFY)
        refused(rights(data, "-modify"), data, AuthRole.MODIFY)
    }

    @Test
    fun everyRightAskedForIsNeeded() {
        val data = Files.createDirectory(directory.resolve("data"))
        val database = data.resolve("db")
        rights(data, "create", "db-modify", "delete").require(database, AuthRole.CREATE, AuthRole.MODIFY, AuthRole.DELETE)
        refused(rights(data, "create", "db-modify"), database, AuthRole.CREATE, AuthRole.MODIFY, AuthRole.DELETE)
        refused(rights(data, "modify", "delete"), database, AuthRole.CREATE, AuthRole.MODIFY, AuthRole.DELETE)
    }
}
