package ru.quipy.payments.logic

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import io.micrometer.core.instrument.MeterRegistry
import org.slf4j.LoggerFactory
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import java.time.Duration
import java.util.UUID
import io.micrometer.core.instrument.Clock
import io.micrometer.core.instrument.Gauge
import io.micrometer.core.instrument.Timer
import io.micrometer.core.instrument.binder.MeterBinder
import io.micrometer.core.instrument.binder.jvm.ExecutorServiceMetrics
import io.micrometer.core.instrument.distribution.TimeWindowMax
import java.net.SocketTimeoutException
import java.net.URI
import java.net.URLEncoder
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.net.http.HttpTimeoutException
import java.nio.charset.StandardCharsets
import java.util.concurrent.CompletionException
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors
import java.util.concurrent.RejectedExecutionException
import java.util.concurrent.Semaphore
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException
import java.util.concurrent.atomic.AtomicInteger

class PaymentExternalSystemAdapterImpl(
    private val properties: PaymentAccountProperties,
    private val paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>,
    private val paymentProviderHostPort: String,
    private val token: String,
    private val meterRegistry: MeterRegistry,
    private val resultExecutor: ExecutorService,
) : PaymentExternalSystemAdapter {

    companion object {
        val logger = LoggerFactory.getLogger(PaymentExternalSystemAdapter::class.java)

        val mapper = ObjectMapper().registerKotlinModule()

        // HTTP client is shared, because we are still limited by processors,
        // but async operations allow enough parallel requests
        private val httpExecutor: ExecutorService =
            Executors.newFixedThreadPool(Runtime.getRuntime().availableProcessors() * 2) { r ->
                Thread(r, "payment-http").apply { isDaemon = true }
            }
        private val client = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(1))
            .followRedirects(HttpClient.Redirect.NORMAL)
            .version(HttpClient.Version.HTTP_2)
            .executor(httpExecutor)
            .build()

        internal fun httpExecutorMetrics(): MeterBinder =
            ExecutorServiceMetrics(httpExecutor, "payment-http", emptyList())

        public const val MAX_METRIC_ROTATION_MILLIS = 4_000L
        public const val MAX_METRIC_BUFFER_LENGTH = 4

        private const val MAX_RETRY_ATTEMPTS = 2
        private val RETRYABLE_MESSAGES = setOf("Temporary error", "Request timeout.")

        internal const val PROVIDER_TIMEOUT_FRACTION = 0.9
    }

    private val serviceName = properties.serviceName
    private val accountName = properties.accountName
    private val requestAverageProcessingTime = properties.averageProcessingTime
    private val rateLimitPerSec = properties.rateLimitPerSec
    private val parallelRequests = properties.parallelRequests
    private val pendingDispatchRejections = Semaphore(parallelRequests)

    // TODO: Use dynamic queue size
    private val capacityMultiplier = 1000
    private val requestQueue = PaymentRequestQueue(
        name = accountName,
        parallelRequests = parallelRequests,
        rateLimitPerSec = rateLimitPerSec,
        queueCapacity = rateLimitPerSec * capacityMultiplier,
        meterRegistry = meterRegistry,
        averageProcessingTime = requestAverageProcessingTime,
        onExecute = ::processPayment,
        onReject = ::rejectPayment,
    )

    private val incomingCounter = counter("incoming")
    private val outgoingCounter = counter("outgoing")
    private val rejectedEnqueueCounter = counter("rejected_enqueue")
    private val rejectedDispatchCounter = counter("rejected_dispatch")
    private val retryCounter = counter("retry")
    private val timeoutCounter = counter("timeout")

    private fun counter(type: String) =
        meterRegistry.counter(
            "payment_sys_requests",
            "account", accountName,
            "type", type,
        )

    private val latencyTimers = listOf("success", "fail", "timeout").associateWith(::latencyTimer)
    private val resultPersistenceTimer = Timer.builder("payment.result.persist")
        .description("Elapsed time to update the payment aggregate with the result")
        .tag("account", accountName)
        .register(meterRegistry)
    private val resultQueueWait = Timer.builder("payment.result.queue.wait")
        .description("Elapsed time from scheduling a payment result until its worker starts")
        .tag("account", accountName)
        .register(meterRegistry)

    private fun latencyTimer(outcome: String) =
        Timer.builder("payment_sys_request_latency")
            .tags("account", accountName, "outcome", outcome)
            .publishPercentiles(0.5, 0.9, 0.99)
            .register(meterRegistry)

    private val inFlightRequests = AtomicInteger()
    private val inFlightMetric = Gauge.builder("payment_sys_in_flight", inFlightRequests) { it.get().toDouble() }
        .tag("account", accountName)
        .register(meterRegistry)

    private val inFlightMax = TimeWindowMax(
        Clock.SYSTEM,
        MAX_METRIC_ROTATION_MILLIS,
        MAX_METRIC_BUFFER_LENGTH,
    )
    private val inFlightMaxMetric = Gauge.builder(
        "payment_sys_in_flight_max",
    ) {
        inFlightMax.poll()
    }
        .tags("account", accountName)
        .register(meterRegistry)

    override fun performPaymentAsync(
        paymentId: UUID, amount: Int, paymentStartedAt: Long, deadline: Long,
    ): SubmitResult {
        logger.debug("[{}] Submitting payment request for payment {}", accountName, paymentId)
        incomingCounter.increment()

        val transactionId = UUID.randomUUID()

        // Вне зависимости от исхода оплаты важно отметить что она была отправлена.
        // Это требуется сделать ВО ВСЕХ СЛУЧАЯХ, поскольку эта информация используется сервисом тестирования.
        paymentESService.update(paymentId) {
            it.logSubmission(success = true, transactionId, now(), Duration.ofMillis(now() - paymentStartedAt))
        }

        logger.debug("[{}] Submit: {}, txId: {}", accountName, paymentId, transactionId)

        return requestQueue.submit(
            PaymentTask(
                paymentId = paymentId,
                amount = amount,
                paymentStartedAt = paymentStartedAt,
                deadline = deadline,
                transactionId = transactionId,
            )
        )
    }

    private fun rejectPayment(
        task: PaymentTask,
        reason: String,
        phase: PaymentRejectPhase,
    ) {
        when (phase) {
            PaymentRejectPhase.ENQUEUE ->
                rejectedEnqueueCounter.increment()

            PaymentRejectPhase.DISPATCH ->
                rejectedDispatchCounter.increment()
        }

        logger.debug(
            "[{}] Rejected payment {}, txId: {}, phase: {}, reason: {}",
            accountName, task.paymentId, task.transactionId, phase, reason,
        )

        if (phase == PaymentRejectPhase.ENQUEUE) {
            recordProcessingResult(task, success = false, reason = reason)
            return
        }

        // Expired tasks have no HTTP slot. Bound their pending writes separately.
        pendingDispatchRejections.acquireUninterruptibly()
        queuePaymentResult {
            try {
                recordProcessingResult(task, success = false, reason = reason)
            } finally {
                pendingDispatchRejections.release()
            }
        }
    }

    private fun recordProcessingResult(
        task: PaymentTask,
        success: Boolean,
        reason: String?,
    ) {
        try {
            resultPersistenceTimer.record(Runnable {
                paymentESService.update(task.paymentId) {
                    it.logProcessing(
                        success,
                        now(),
                        task.transactionId,
                        reason = reason,
                    )
                }
            })
        } catch (e: Exception) {
            logger.error(
                "[$accountName] Failed to persist payment result: " +
                        "payment=${task.paymentId}, " +
                        "txId=${task.transactionId}, success=$success",
                e,
            )
        }
    }

    private fun processPayment(
        task: PaymentTask,
        requestTimeout: Duration,
        onTaskFinished: () -> Unit,
    ) {
        val callTimeout = minOf(Duration.ofMillis(task.deadline - now()), requestTimeout)

        val request = try {
            buildPaymentRequest(task, callTimeout)
        } catch (e: Exception) {
            queuePaymentResult { completePayment(task, null, e, null, onTaskFinished) }
            return
        }

        val startedAtNanos = System.nanoTime()

        val future = try {
            client.sendAsync(
                request,
                HttpResponse.BodyHandlers.ofString(),
            )
        } catch (e: Exception) {
            queuePaymentResult { completePayment(task, null, e, null, onTaskFinished) }
            return
        }
        outgoingCounter.increment()

        val current = inFlightRequests.incrementAndGet()
        inFlightMax.record(current.toDouble())

        future.copy().orTimeout(callTimeout.toMillis(), TimeUnit.MILLISECONDS).whenComplete { response, error ->
            val elapsedNanos = System.nanoTime() - startedAtNanos
            inFlightRequests.decrementAndGet()

            if (error is TimeoutException) {
                future.cancel(true)
            }
            // The dispatcher keeps the account permit until the result is handled.
            queuePaymentResult {
                completePayment(task, response, error, elapsedNanos, onTaskFinished)
            }
        }
    }

    private fun queuePaymentResult(action: () -> Unit) {
        val enqueuedAt = System.nanoTime()
        val completion = Runnable {
            resultQueueWait.record(System.nanoTime() - enqueuedAt, TimeUnit.NANOSECONDS)
            action()
        }
        try {
            resultExecutor.execute(completion)
        } catch (_: RejectedExecutionException) {
            // A fixed pool rejects only on shutdown. Still try to persist this result.
            completion.run()
        }
    }

    private fun completePayment(
        task: PaymentTask,
        response: HttpResponse<String>?,
        error: Throwable?,
        elapsedNanos: Long?,
        onTaskFinished: () -> Unit,
    ) {
        try {
            val result = if (error != null) {
                failureResponse(task, error)
            } else {
                parsePaymentResponse(task, response!!)
            }

            if (elapsedNanos != null) {
                recordLatency(elapsedNanos, error, result.result)
                if (result.result) {
                    requestQueue.recordSuccessfulCall(TimeUnit.NANOSECONDS.toMillis(elapsedNanos))
                }
            }
            recordPaymentResult(task, result)
        } catch (e: Exception) {
            logger.error(
                "[$accountName] Unexpected response-processing failure: " +
                        "txId=${task.transactionId}, payment=${task.paymentId}",
                e,
            )
            recordProcessingResult(task, success = false, reason = e.message ?: "Failed to process external response.")
        } finally {
            onTaskFinished()
        }
    }

    private fun recordLatency(elapsedNanos: Long, error: Throwable?, success: Boolean) {
        val cause = (error as? CompletionException)?.cause ?: error

        val outcome = when {
            cause is TimeoutException || cause is HttpTimeoutException -> "timeout"
            success -> "success"
            else -> "fail"
        }

        if (outcome == "timeout") {
            timeoutCounter.increment()
        }

        latencyTimers.getValue(outcome).record(elapsedNanos, TimeUnit.NANOSECONDS)
    }

    private fun buildPaymentRequest(task: PaymentTask, callTimeout: Duration): HttpRequest {
        val query = listOf(
            "serviceName" to serviceName,
            "token" to token,
            "accountName" to accountName,
            "transactionId" to task.transactionId.toString(),
            "paymentId" to task.paymentId.toString(),
            "amount" to task.amount.toString(),
            "timeout" to providerTimeout(callTimeout).toString(),
        ).joinToString("&") { (key, value) ->
            "$key=${URLEncoder.encode(value, StandardCharsets.UTF_8)}"
        }

        return HttpRequest.newBuilder()
            .uri(
                URI.create(
                    "http://$paymentProviderHostPort/external/process?$query",
                ),
            )
            .timeout(callTimeout)
            .POST(HttpRequest.BodyPublishers.noBody())
            .build()
    }

    private fun providerTimeout(callTimeout: Duration): Duration =
        Duration.ofMillis((callTimeout.toMillis() * PROVIDER_TIMEOUT_FRACTION).toLong().coerceAtLeast(1L))

    private fun parsePaymentResponse(
        task: PaymentTask,
        response: HttpResponse<String>,
    ): ExternalSysResponse {
        val responseText = response.body()

        return try {
            mapper.readValue(
                responseText,
                ExternalSysResponse::class.java,
            )
        } catch (e: Exception) {
            logger.error(
                "[$accountName] Invalid provider response: " +
                        "txId=${task.transactionId}, " +
                        "HTTP ${response.statusCode()}, body=$responseText",
                e,
            )

            ExternalSysResponse(
                task.transactionId.toString(),
                task.paymentId.toString(),
                false,
                e.message,
            )
        }
    }

    private fun failureResponse(
        task: PaymentTask,
        error: Throwable,
    ): ExternalSysResponse {
        val cause = (error as? CompletionException)?.cause ?: error

        val reason = when (cause) {
            is HttpTimeoutException, is TimeoutException -> "Request timeout."
            is SocketTimeoutException -> "Request socket timeout."
            else -> cause.message ?: "External payment request failed."
        }

        logger.error(
            "[$accountName] External payment failed: " +
                    "txId=${task.transactionId}, payment=${task.paymentId}",
            cause,
        )

        return ExternalSysResponse(
            task.transactionId.toString(),
            task.paymentId.toString(),
            false,
            reason,
        )
    }

    private fun recordPaymentResult(
        task: PaymentTask,
        result: ExternalSysResponse,
    ) {
        logger.debug(
            "[{}] Payment processed: txId={}, payment={}, success={}, message={}",
            accountName, task.transactionId, task.paymentId, result.result, result.message,
        )

        if (!result.result &&
            isRetryable(result.message) &&
            retryPayment(task)
        ) {
            return
        }

        recordProcessingResult(
            task = task,
            success = result.result,
            reason = result.message,
        )
    }

    private fun isRetryable(message: String?): Boolean =
        message in RETRYABLE_MESSAGES || message?.contains("timeout", ignoreCase = true) == true

    private fun retryPayment(task: PaymentTask): Boolean {
        if (task.attempt >= MAX_RETRY_ATTEMPTS || !requestQueue.hasTimeFor(task.deadline)) {
            return false
        }

        val retryTask = task.copy(
            transactionId = UUID.randomUUID(),
            attempt = task.attempt + 1,
        )

        logger.debug("[{}] Retrying payment {}, attempt={}", accountName, task.paymentId, retryTask.attempt)

        paymentESService.update(task.paymentId) {
            it.logSubmission(
                success = true,
                transactionId = retryTask.transactionId,
                startedAt = now(),
                spentInQueueDuration = Duration.ofMillis(now() - task.paymentStartedAt),
            )
        }

        retryCounter.increment()
        requestQueue.submit(retryTask)
        return true
    }

    override fun pendingRequests(): Int =
        requestQueue.pendingRequests()

    override fun price() = properties.price

    override fun isEnabled() = properties.enabled

    override fun name() = properties.accountName
}

public fun now(): Long = System.currentTimeMillis()
