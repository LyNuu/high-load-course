package ru.quipy.apigateway

import io.micrometer.core.instrument.Metrics
import org.slf4j.Logger
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.beans.factory.annotation.Value
import org.springframework.http.HttpStatus
import org.springframework.web.bind.annotation.*
import org.springframework.web.server.ResponseStatusException
import ru.quipy.common.utils.LeakingBucketRateLimiter
import ru.quipy.orders.repository.OrderRepository
import ru.quipy.payments.logic.OrderPayer
import java.time.Duration
import java.util.*

@RestController
class APIController(@Value("\${payment.accounts}") accounts: String) {

    val logger: Logger = LoggerFactory.getLogger(APIController::class.java)
    private val incomingCounter = Metrics.counter("shop.payments.incoming")
    private val ingressRejected = Metrics.counter("shop.payments.rejected", "reason", "ingress")
    private val executorRejected = Metrics.counter("shop.payments.rejected", "reason", "executor")
    private val ingressLimiter = LeakingBucketRateLimiter(
        rate = if (accounts == "acc-12") 1000 else 10,
        window = Duration.ofSeconds(1),
        bucketSize = 11
    )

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
    fun createOrder(@RequestParam userId: UUID, @RequestParam price: Int): Order {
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
        @RequestParam deadline: Long
    ): PaymentSubmissionDto {
        incomingCounter.increment()
        val remainingMs = deadline - System.currentTimeMillis()

        val bucketSize = if (remainingMs >= 20_000L) 320 else 11

        if (!ingressLimiter.tick(bucketSize)) {
            ingressRejected.increment()
            throw ResponseStatusException(
                HttpStatus.TOO_MANY_REQUESTS,
                "Ingress rate limit exceeded"
            )
        }
        val paymentId = UUID.randomUUID()
        val order = orderRepository.findById(orderId)
            ?: throw IllegalArgumentException("No such order $orderId")

        val createdAt = try {
            orderPayer.processPayment(orderId, order.price, paymentId, deadline) {
                orderRepository.save(order.copy(status = OrderStatus.PAYMENT_IN_PROGRESS))
            }
        } catch (e: ResponseStatusException) {
            if (e.statusCode == HttpStatus.TOO_MANY_REQUESTS) executorRejected.increment()
            throw e
        }
        return PaymentSubmissionDto(createdAt, paymentId)
    }

    class PaymentSubmissionDto(
        val timestamp: Long,
        val transactionId: UUID
    )
}
