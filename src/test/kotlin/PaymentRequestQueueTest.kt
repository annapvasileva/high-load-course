package ru.quipy.payments.logic

import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Assertions.assertInstanceOf
import java.time.Duration
import java.util.UUID

class PaymentRequestQueueTest {
    @Test
    fun `dispatch reserve uses completed HTTP calls before the result is persisted`() {
        val registry = SimpleMeterRegistry()
        val queue = PaymentRequestQueue(
            name = "test",
            rateLimitPerSec = 10,
            parallelRequests = 10,
            queueCapacity = 10,
            meterRegistry = registry,
            averageProcessingTime = Duration.ofSeconds(1),
            onExecute = { _, _, _ -> error("The payment should be rejected before dispatch") },
            onReject = { _, _, _ -> },
        )
        val reserve = registry.get("payment_dispatch_reserve_seconds").gauge()
        assertEquals(1.2, reserve.value(), 0.001)

        repeat(100) { queue.recordSuccessfulCall(5_950) }
        assertEquals(6.0, reserve.value(), 0.001)

        val now = System.currentTimeMillis()
        val task = PaymentTask(UUID.randomUUID(), UUID.randomUUID(), 100, now, now + 4_000)
        val rejected = assertInstanceOf(SubmitResult.BadRequest::class.java, queue.submit(task))
        assertEquals(6_000L, rejected.minRequiredDeadlineMs)
    }
}
