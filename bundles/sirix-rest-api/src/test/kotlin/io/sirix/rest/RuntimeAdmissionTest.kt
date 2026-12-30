package io.sirix.rest

import io.sirix.access.RuntimeRequirements
import io.sirix.exception.SirixUsageException
import io.sirix.spec.Verifies
import io.vertx.core.DeploymentOptions
import io.vertx.core.Vertx
import io.vertx.core.VertxOptions
import io.vertx.core.json.JsonObject
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.mockito.Mockito.mockStatic
import java.util.concurrent.CompletableFuture
import java.util.concurrent.TimeUnit

/** JAPI-115: runtime refusal precedes configuration and HTTP startup. */
@Tag("offline")
@Verifies("JAPI-115")
class RuntimeAdmissionTest {
    @Test
    fun `runtime refusal precedes server startup`() {
        val refusal = SirixUsageException("SirixDB needs the JVM option --add-modules=jdk.incubator.vector")
        val vertx = Vertx.vertx(VertxOptions().setEventLoopPoolSize(1))
        val failure = CompletableFuture<Throwable>()
        try {
            vertx.runOnContext {
                // The environment verdict must be installed on the actual deployment thread.
                val runtime = mockStatic(RuntimeRequirements::class.java)
                runtime.`when`<Unit> { RuntimeRequirements.check() }.thenThrow(refusal)
                // Invalid configuration makes bypassed admission fail promptly before HTTP startup.
                val options = DeploymentOptions().setConfig(JsonObject().put("diffAccumulationMaxOperations", -1))
                vertx.deployVerticle(SirixVerticle(), options).onComplete { result ->
                    runtime.close()
                    if (result.failed()) failure.complete(result.cause())
                    else failure.completeExceptionally(AssertionError("unsupported runtime was accepted"))
                }
            }
            assertSame(refusal, failure.get(30, TimeUnit.SECONDS))
        } finally {
            vertx.close().toCompletionStage().toCompletableFuture().get(30, TimeUnit.SECONDS)
        }
    }
}
