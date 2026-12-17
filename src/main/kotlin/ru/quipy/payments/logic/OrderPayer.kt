package ru.quipy.payments.logic

import io.micrometer.core.instrument.Metrics
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.http.HttpStatus
import org.springframework.stereotype.Service
import org.springframework.web.server.ResponseStatusException
import ru.quipy.common.utils.NamedThreadFactory
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import java.util.UUID
import java.util.concurrent.CompletableFuture
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.RejectedExecutionException
import java.util.concurrent.ThreadPoolExecutor
import java.util.concurrent.TimeUnit

@Service
class OrderPayer(accounts: List<PaymentExternalSystemAdapter>) {
    private val case9Adapter = accounts.singleOrNull()?.takeIf { it.name() == "acc-12" }
        as? PaymentExternalSystemAdapterImpl
    private val submissionWait = Metrics.timer("shop.payments.wait.submission", "account", "acc-12")
    private val submissionWork = Metrics.timer("shop.payments.submission.work", "account", "acc-12")

    companion object {
        private val logger =
            LoggerFactory.getLogger(OrderPayer::class.java)
    }

    @Autowired
    private lateinit var paymentESService:
            EventSourcingService<
                    UUID,
                    PaymentAggregate,
                    PaymentAggregateState
                    >

    @Autowired
    private lateinit var paymentService: PaymentService

    private val paymentExecutor = ThreadPoolExecutor(
        1000,
        1000,
        0L,
        TimeUnit.MILLISECONDS,
        LinkedBlockingQueue(100),
        NamedThreadFactory("payment-submission-executor"),
        ThreadPoolExecutor.AbortPolicy()
    )
    init {
        Metrics.gauge("shop.payments.submission.active", paymentExecutor) { it.activeCount.toDouble() }
        Metrics.gauge("shop.payments.submission.queued", paymentExecutor.queue) { it.size.toDouble() }
    }

    fun processPayment(
        orderId: UUID,
        amount: Int,
        paymentId: UUID,
        deadline: Long,
        onAdmitted: () -> Unit
    ): Long {

        val createdAt = System.currentTimeMillis()
        val orderSaved = CompletableFuture<Boolean>()

        try {
            paymentExecutor.execute {
                if (!orderSaved.join()) return@execute

                val taskStarted = System.currentTimeMillis()
                val queueWaitMs = taskStarted - createdAt

                val dbStarted = System.nanoTime()

                try {
                    if (case9Adapter != null) {
                        submissionWait.record(queueWaitMs, TimeUnit.MILLISECONDS)
                        try {
                            case9Adapter.createAndSubmit(orderId, paymentId, amount, createdAt, deadline)
                        } finally {
                            submissionWork.record(System.nanoTime() - dbStarted, TimeUnit.NANOSECONDS)
                        }
                        return@execute
                    }
                    // Создание платежа в Event Sourcing.
                    val createdEvent = paymentESService.create {
                        it.create(
                            paymentId,
                            orderId,
                            amount
                        )
                    }

                    val dbCreateMs =
                        TimeUnit.NANOSECONDS.toMillis(
                            System.nanoTime() - dbStarted
                        )

                    val remainingMs =
                        deadline - System.currentTimeMillis()

                    // Диагностика долгих операций.
                    if (queueWaitMs > 100L || dbCreateMs > 200L) {
                        logger.warn(
                            "[PAYMENT-DIAG] [ORDER_TIMING] " +
                                    "paymentId={} queueWaitMs={} " +
                                    "dbCreateMs={} remainingMs={} " +
                                    "active={} queued={}",
                            paymentId,
                            queueWaitMs,
                            dbCreateMs,
                            remainingMs,
                            paymentExecutor.activeCount,
                            paymentExecutor.queue.size
                        )
                    }

                    if (remainingMs <= 0L) {
                        logger.warn(
                            "[PAYMENT-DIAG] [DEADLINE_ALREADY_EXPIRED] " +
                                    "paymentId={} queueWaitMs={} dbCreateMs={}",
                            paymentId,
                            queueWaitMs,
                            dbCreateMs
                        )
                    }

                    logger.trace(
                        "Payment {} for order {} created.",
                        createdEvent.paymentId,
                        orderId
                    )

                    // Передаём платёж дальше.
                    // Не пропускаем обязательные события.
                    paymentService.submitPaymentRequest(
                        paymentId,
                        amount,
                        createdAt,
                        deadline
                    )

                } catch (e: Exception) {
                    logger.error(
                        "[PAYMENT-DIAG] [PAYMENT_TASK_FAILED] " +
                                "paymentId={} orderId={} queueWaitMs={}",
                        paymentId,
                        orderId,
                        queueWaitMs,
                        e
                    )
                }
            }

        } catch (e: RejectedExecutionException) {
            logger.warn(
                "[PAYMENT-DIAG] [EXECUTOR_REJECTED] " +
                        "paymentId={} active={} queued={}",
                paymentId,
                paymentExecutor.activeCount,
                paymentExecutor.queue.size
            )

            throw ResponseStatusException(
                HttpStatus.TOO_MANY_REQUESTS,
                "Payment buffer is full"
            )
        }

        var saved = false
        try {
            onAdmitted()
            saved = true
        } finally {
            orderSaved.complete(saved)
        }
        return createdAt
    }
}
