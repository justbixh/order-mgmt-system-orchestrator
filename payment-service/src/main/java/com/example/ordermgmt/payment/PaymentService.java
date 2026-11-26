package com.example.ordermgmt.payment;

import com.example.ordermgmt.contract.commands.ChargePaymentCommand;
import com.example.ordermgmt.contract.events.PaymentFailedEvent;
import com.example.ordermgmt.contract.events.PaymentRefundedEvent;
import com.example.ordermgmt.contract.events.PaymentSucceededEvent;
import com.example.ordermgmt.messaging.OutboxService;
import com.example.ordermgmt.payment.domain.Payment;
import com.example.ordermgmt.payment.domain.PaymentRepository;
import com.example.ordermgmt.payment.domain.PaymentStatus;
import com.example.ordermgmt.payment.gateway.PaymentGateway;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Business logic of the Payment Service.
 *
 * <h2>Idempotency, layered</h2>
 * <ol>
 *   <li>the shared {@code processed_events} check skips a re-delivered event;</li>
 *   <li>{@link #charge} looks for an existing payment for the order and skips if there is one;</li>
 *   <li>the unique {@code order_id} column makes a duplicate row impossible;</li>
 *   <li>the gateway call carries the order id as idempotency key, so the provider would not charge twice either.</li>
 * </ol>
 *
 * <p>Note on the gateway call inside a database transaction: it keeps the example simple, but a
 * slow provider holds a connection. At larger scale one would record a PENDING payment first and
 * call the gateway outside the transaction.
 */
@Service
public class PaymentService {

    private static final Logger log = LoggerFactory.getLogger(PaymentService.class);

    private final PaymentRepository payments;
    private final PaymentGateway gateway;
    private final OutboxService outbox;

    public PaymentService(PaymentRepository payments, PaymentGateway gateway, OutboxService outbox) {
        this.payments = payments;
        this.gateway = gateway;
        this.outbox = outbox;
    }

    /**
     * Handles the {@code ChargePayment} command: charges the customer, then replies
     * {@code PaymentSucceeded} or {@code PaymentFailed}.
     *
     * <p>If the gateway is unavailable this throws, so the command is retried and eventually dead-lettered.
     *
     * @param command the {@code ChargePayment} command
     */
    @Transactional
    public void charge(ChargePaymentCommand command) {
        Payment existing = payments.findByOrderId(command.orderId()).orElse(null);
        if (existing != null) {
            log.info("Payment for order {} already exists ({}), not charging again", command.orderId(), existing.getStatus());
            return;
        }

        var result = gateway.charge(command.orderId().toString(), command.paymentMethod(),
                command.amount(), command.currency());

        if (result.success()) {
            Payment payment = payments.save(Payment.completed(command.orderId(), command.customerId(),
                    command.amount(), command.currency(), command.paymentMethod(), result.reference()));
            outbox.publish(new PaymentSucceededEvent(command.orderId(), payment.getId(),
                    command.amount(), command.currency()));
            log.info("Payment {} succeeded for order {} ({} {})", payment.getId(), command.orderId(),
                    command.amount(), command.currency());
        } else {
            Payment payment = payments.save(Payment.failed(command.orderId(), command.customerId(),
                    command.amount(), command.currency(), command.paymentMethod(), result.declineReason()));
            outbox.publish(new PaymentFailedEvent(command.orderId(), payment.getId(), result.declineReason()));
            log.warn("Payment {} failed for order {}: {}", payment.getId(), command.orderId(), result.declineReason());
        }
    }

    /**
     * <strong>Compensating transaction</strong> for the {@code RefundPayment} command: make sure the
     * customer is not charged for an order the orchestrator cancelled.
     *
     * <ul>
     *   <li>payment {@code COMPLETED}: refund it and publish {@code PaymentRefunded};</li>
     *   <li>no payment yet: store a {@code CANCELLED} placeholder so a late charge request is skipped
     *       (a charge command may still be in flight when the orchestrator cancels);</li>
     *   <li>{@code FAILED}, {@code REFUNDED}, {@code CANCELLED}: nothing to do.</li>
     * </ul>
     *
     * @param orderId the cancelled order
     */
    @Transactional
    public void refund(UUID orderId) {
        Payment payment = payments.findByOrderId(orderId).orElse(null);
        if (payment == null) {
            payments.save(Payment.cancelledBeforeCharge(orderId));
            log.info("Order {} cancelled before payment: recorded placeholder, it will not be charged", orderId);
            return;
        }
        if (payment.getStatus() != PaymentStatus.COMPLETED) {
            log.info("Order {} cancelled, payment is {}: nothing to refund", orderId, payment.getStatus());
            return;
        }
        gateway.refund(payment.getGatewayReference(), payment.getAmount());
        payment.markRefunded();
        outbox.publish(new PaymentRefundedEvent(orderId, payment.getId(), payment.getAmount(), payment.getCurrency()));
        log.info("Payment {} refunded for cancelled order {}", payment.getId(), orderId);
    }
}
