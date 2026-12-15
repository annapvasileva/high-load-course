package ru.quipy.apigateway

import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Timer
import jakarta.servlet.http.HttpServletRequest
import org.eclipse.jetty.ee10.servlet.ServletContextRequest
import org.slf4j.Logger
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.http.HttpHeaders
import org.springframework.http.HttpStatus
import org.springframework.http.ResponseEntity
import org.springframework.web.bind.annotation.*
import ru.quipy.orders.repository.OrderRepository
import ru.quipy.payments.logic.OrderPayer
import ru.quipy.payments.logic.SubmitResult
import java.time.Duration
import java.util.*
import java.util.concurrent.TimeUnit

@RestController
class APIController(meterRegistry: MeterRegistry) {

    val logger: Logger = LoggerFactory.getLogger(APIController::class.java)

    private val createOrderEntry = httpEntryTimer(meterRegistry, "/orders")
    private val payOrderEntry = httpEntryTimer(meterRegistry, "/orders/{orderId}/payment")

    private fun httpEntryTimer(registry: MeterRegistry, uri: String): Timer =
        Timer.builder("shop.http.entry.delay")
            .description("Elapsed time from Jetty parsing the headers to controller entry")
            .tag("uri", uri)
            .distributionStatisticExpiry(Duration.ofSeconds(5))
            .register(registry)

    private fun recordHttpEntry(request: HttpServletRequest, timer: Timer) {
        val now = System.nanoTime()
        val jettyRequest = try {
            ServletContextRequest.getServletContextRequest(request)
        } catch (_: IllegalStateException) {
            return
        } ?: return
        timer.record(now - jettyRequest.headersNanoTime, TimeUnit.NANOSECONDS)
    }

    @Autowired
    private lateinit var orderRepository: OrderRepository

    @Autowired
    private lateinit var orderPayer: OrderPayer

    @PostMapping("/users")
    fun createUser(@RequestBody req: CreateUserRequest): User {
        return User(UUID.randomUUID(), req.name)
    }

    data class CreateUserRequest(val name: String, val password: String)

    data class User(val id: UUID, val name: String)

    @PostMapping("/orders")
    fun createOrder(@RequestParam userId: UUID, @RequestParam price: Int, request: HttpServletRequest): Order {
        recordHttpEntry(request, createOrderEntry)
        val order = Order(
            UUID.randomUUID(),
            userId,
            System.currentTimeMillis(),
            OrderStatus.COLLECTING,
            price,
        )
        return orderRepository.save(order)
    }

    data class Order(
        val id: UUID,
        val userId: UUID,
        val timeCreated: Long,
        val status: OrderStatus,
        val price: Int,
    )

    enum class OrderStatus {
        COLLECTING,
        PAYMENT_IN_PROGRESS,
        PAID,
    }

    @PostMapping("/orders/{orderId}/payment")
    fun payOrder(
        @PathVariable orderId: UUID,
        @RequestParam deadline: Long,
        request: HttpServletRequest,
    ): ResponseEntity<Any> {
        recordHttpEntry(request, payOrderEntry)
        val paymentId = UUID.randomUUID()
        val order = orderRepository.findById(orderId)?.let {
            orderRepository.save(it.copy(status = OrderStatus.PAYMENT_IN_PROGRESS))
            it
        } ?: throw IllegalArgumentException("No such order $orderId")

        val outcome = orderPayer.processPayment(orderId, order.price, paymentId, deadline)

        return when (val r = outcome.submitResult) {
            is SubmitResult.Accepted ->
                ResponseEntity.ok(PaymentSubmissionDto(outcome.createdAt, paymentId))

            is SubmitResult.Retryable -> {
                orderRepository.save(order.copy(status = OrderStatus.COLLECTING))
                ResponseEntity
                    .status(HttpStatus.TOO_MANY_REQUESTS)
                    .header(HttpHeaders.RETRY_AFTER, r.retryAfterSeconds.toString())
                    .body(
                        mapOf(
                            "error" to "payment_enqueue_rejected",
                            "reason" to r.reason,
                            "retryAfterSeconds" to r.retryAfterSeconds,
                        )
                    )
            }

            is SubmitResult.BadRequest -> {
                orderRepository.save(order.copy(status = OrderStatus.COLLECTING))
                ResponseEntity
                    .status(HttpStatus.UNPROCESSABLE_ENTITY)
                    .body(
                        mapOf(
                            "error" to "bad_deadline",
                            "reason" to r.reason,
                            "minRequiredDeadlineMs" to r.minRequiredDeadlineMs,
                        )
                    )
            }
        }
    }

    class PaymentSubmissionDto(
        val timestamp: Long,
        val transactionId: UUID
    )
}
