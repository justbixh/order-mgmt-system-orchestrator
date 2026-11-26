package com.example.ordermgmt.order.saga;

import com.example.ordermgmt.contract.EventEnvelope;
import com.example.ordermgmt.contract.EventPayload;
import com.example.ordermgmt.contract.commands.ChargePaymentCommand;
import com.example.ordermgmt.contract.commands.CommitStockCommand;
import com.example.ordermgmt.contract.commands.RefundPaymentCommand;
import com.example.ordermgmt.contract.commands.ReleaseStockCommand;
import com.example.ordermgmt.contract.commands.ReserveStockCommand;
import com.example.ordermgmt.contract.events.InventoryReleasedEvent;
import com.example.ordermgmt.contract.events.InventoryReservationExpiredEvent;
import com.example.ordermgmt.contract.events.InventoryReservationFailedEvent;
import com.example.ordermgmt.contract.events.InventoryReservedEvent;
import com.example.ordermgmt.contract.events.OrderCancelledEvent;
import com.example.ordermgmt.contract.events.OrderConfirmedEvent;
import com.example.ordermgmt.contract.events.OrderLine;
import com.example.ordermgmt.contract.events.PaymentFailedEvent;
import com.example.ordermgmt.contract.events.PaymentRefundedEvent;
import com.example.ordermgmt.contract.events.PaymentSucceededEvent;
import com.example.ordermgmt.messaging.OutboxService;
import com.example.ordermgmt.order.domain.Order;
import com.example.ordermgmt.order.domain.OrderNotFoundException;
import com.example.ordermgmt.order.domain.OrderRepository;
import com.example.ordermgmt.order.domain.OrderStatus;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * The <strong>saga orchestrator</strong>: the one place that knows the whole order flow.
 *
 * <h2>Orchestration in one picture</h2>
 * <pre>
 *                       ReserveStock ───────────────────────►  Inventory
 *                       ◄─────────── InventoryReserved / ...Failed
 *   Order Service       ChargePayment ──────────────────────►  Payment
 *   (this class)        ◄─────────── PaymentSucceeded / PaymentFailed
 *                       CommitStock ────────────────────────►  Inventory
 *                       ReleaseStock / RefundPayment ───────►  (compensation)
 *                       OrderConfirmed / OrderCancelled ────►  Notification (announcement)
 * </pre>
 * The participants never talk to each other and never decide what happens next. They obey a command
 * and reply with an event; this class reads the reply, updates the persisted {@link SagaState} and
 * sends the next command.
 *
 * <p><strong>Coordination style: orchestration.</strong> If a change adds a step, a branch or a
 * compensation, it belongs here, not in a participant. See "Keeping it an orchestration" in the README.
 *
 * <h2>Transactions and tolerance</h2>
 * <p>Handlers run inside the transaction opened by the idempotent event processor, so the order
 * status, the saga state and the next command (via the outbox) are committed atomically.
 *
 * <p>Every handler checks the saga's current state first and ignores replies that no longer apply
 * (a duplicate, or a reply for an order the customer cancelled meanwhile). Commands for one order share
 * a Kafka key, so a participant always sees them in the order they were sent.
 *
 * <h2>Known shortcuts</h2>
 * <ul>
 *   <li>{@code CommitStock} is fire and forget: the saga is {@code COMPLETED} without waiting for a
 *       confirmation from Inventory.</li>
 *   <li>The customer can cancel only while the saga is waiting for stock or payment; once payment
 *       succeeded the order is confirmed and final.</li>
 * </ul>
 */
@Component
public class OrderSagaOrchestrator {

    private static final Logger log = LoggerFactory.getLogger(OrderSagaOrchestrator.class);

    private final OrderRepository orders;
    private final OrderSagaRepository sagas;
    private final OutboxService outbox;

    public OrderSagaOrchestrator(OrderRepository orders, OrderSagaRepository sagas, OutboxService outbox) {
        this.orders = orders;
        this.sagas = sagas;
        this.outbox = outbox;
    }

    /**
     * Starts the saga for a freshly created order: stores the saga state and sends the first command,
     * {@code ReserveStock}. Call it inside the transaction that saves the order.
     *
     * @param order the new order
     */
    public void start(Order order) {
        sagas.save(OrderSaga.start(order.getId()));
        outbox.publish(new ReserveStockCommand(order.getId(), order.getItems().stream()
                .map(i -> new OrderLine(i.getProductId(), i.getQuantity(), i.getUnitPrice()))
                .toList()));
        log.info("Saga started for order {}: sent ReserveStock", order.getId());
    }

    /**
     * Cancels an order on behalf of the customer and compensates whatever may already have happened.
     * Call it inside a transaction.
     *
     * <p>The orchestrator cannot know whether a command that is still in flight will succeed, so it
     * sends the compensations anyway. Because commands for one order are ordered, {@code ReleaseStock}
     * and {@code RefundPayment} are processed <em>after</em> the {@code ReserveStock} and
     * {@code ChargePayment} they undo, and both are safe no-ops if there was nothing to undo.
     *
     * @param order the order to cancel; must not be in a final status
     */
    public void cancelByCustomer(Order order) {
        OrderSaga saga = loadSaga(order.getId());
        boolean paymentMayBeInFlight = saga.getState() == SagaState.AWAITING_PAYMENT;

        String reason = "Cancelled by customer";
        cancelOrder(order, reason);
        outbox.publish(new ReleaseStockCommand(order.getId(), reason));
        if (paymentMayBeInFlight) {
            outbox.publish(new RefundPaymentCommand(order.getId(), reason));
        }
        saga.moveTo(SagaState.COMPENSATING);
        log.info("Saga for order {}: customer cancelled, compensating", order.getId());
    }

    /**
     * Routes a reply from Inventory or Payment to the matching step; anything else is ignored.
     *
     * @param event the parsed reply
     */
    public void handle(EventEnvelope<? extends EventPayload> event) {
        switch (event.payload()) {
            case InventoryReservedEvent e -> onStockReserved(e.orderId());
            case InventoryReservationFailedEvent e -> onStockReservationFailed(e.orderId(), e.reason());
            case InventoryReservationExpiredEvent e -> onReservationExpired(e.orderId(), e.reason());
            case PaymentSucceededEvent e -> onPaymentSucceeded(e.orderId());
            case PaymentFailedEvent e -> onPaymentFailed(e.orderId(), e.reason());
            case InventoryReleasedEvent e -> onStockReleased(e.orderId());
            case PaymentRefundedEvent e -> log.info("Payment refunded for order {}", e.orderId());
            default -> log.debug("No action for {}", event.eventType());
        }
    }

    /** Step 1 done: stock is held, so ask Payment to charge. */
    private void onStockReserved(UUID orderId) {
        OrderSaga saga = loadSaga(orderId);
        if (!expect(saga, SagaState.AWAITING_STOCK, "InventoryReserved")) {
            return;
        }
        Order order = loadOrder(orderId);
        if (order.getStatus() == OrderStatus.PENDING) {
            order.markInventoryReserved();
        }
        outbox.publish(new ChargePaymentCommand(orderId, order.getCustomerId(), order.getTotalAmount(),
                order.getCurrency(), order.getPaymentMethod()));
        saga.moveTo(SagaState.AWAITING_PAYMENT);
        log.info("Saga for order {}: stock reserved, sent ChargePayment", orderId);
    }

    /** Step 1 failed for a business reason: nothing was reserved, so there is nothing to undo. */
    private void onStockReservationFailed(UUID orderId, String reason) {
        OrderSaga saga = loadSaga(orderId);
        if (!expect(saga, SagaState.AWAITING_STOCK, "InventoryReservationFailed")) {
            return;
        }
        cancelOrder(loadOrder(orderId), "Out of stock: " + reason);
        saga.moveTo(SagaState.CANCELLED);
        log.info("Saga for order {}: out of stock, cancelled", orderId);
    }

    /**
     * Inventory gave the stock back by itself because no payment arrived in time. Cancel the order and
     * send {@code RefundPayment}, which also blocks a charge that might still be on its way.
     */
    private void onReservationExpired(UUID orderId, String reason) {
        OrderSaga saga = loadSaga(orderId);
        if (!expect(saga, SagaState.AWAITING_PAYMENT, "InventoryReservationExpired")) {
            return;
        }
        cancelOrder(loadOrder(orderId), reason);
        outbox.publish(new RefundPaymentCommand(orderId, reason));
        saga.moveTo(SagaState.CANCELLED); // the stock is already released, so nothing is left to wait for
        log.info("Saga for order {}: reservation expired, cancelled", orderId);
    }

    /** Step 2 done: make the stock a sale, confirm the order and announce it. */
    private void onPaymentSucceeded(UUID orderId) {
        OrderSaga saga = loadSaga(orderId);
        if (!expect(saga, SagaState.AWAITING_PAYMENT, "PaymentSucceeded")) {
            // Typically the customer cancelled while the charge was in flight. RefundPayment was
            // already sent after the ChargePayment, so Payment refunds it.
            return;
        }
        Order order = loadOrder(orderId);
        outbox.publish(new CommitStockCommand(orderId));
        order.confirm();
        outbox.publish(new OrderConfirmedEvent(order.getId(), order.getCustomerId(), order.getCustomerEmail(),
                order.getTotalAmount(), order.getCurrency()));
        saga.moveTo(SagaState.COMPLETED);
        log.info("Saga for order {}: paid, order CONFIRMED", orderId);
    }

    /** Step 2 failed: the card was declined, so cancel and undo step 1 by releasing the stock. */
    private void onPaymentFailed(UUID orderId, String reason) {
        OrderSaga saga = loadSaga(orderId);
        if (!expect(saga, SagaState.AWAITING_PAYMENT, "PaymentFailed")) {
            return;
        }
        cancelOrder(loadOrder(orderId), "Payment failed: " + reason);
        outbox.publish(new ReleaseStockCommand(orderId, "Payment failed"));
        saga.moveTo(SagaState.COMPENSATING);
        log.info("Saga for order {}: payment failed, sent ReleaseStock", orderId);
    }

    /** The compensation is confirmed: the saga is finished. */
    private void onStockReleased(UUID orderId) {
        OrderSaga saga = loadSaga(orderId);
        if (!expect(saga, SagaState.COMPENSATING, "InventoryReleased")) {
            return;
        }
        saga.moveTo(SagaState.CANCELLED);
        log.info("Saga for order {}: stock released, saga CANCELLED", orderId);
    }

    /** Cancels the order and announces it to Notification. */
    private void cancelOrder(Order order, String reason) {
        order.cancel(reason);
        outbox.publish(new OrderCancelledEvent(order.getId(), order.getCustomerId(), order.getCustomerEmail(), reason));
        log.info("Order {} -> CANCELLED: {}", order.getId(), reason);
    }

    /** @return {@code true} if the saga is in the expected state; otherwise logs and returns {@code false} */
    private boolean expect(OrderSaga saga, SagaState expected, String reply) {
        if (saga.getState() == expected) {
            return true;
        }
        log.info("Saga for order {} is {}, ignoring {} (expected {})", saga.getOrderId(), saga.getState(), reply, expected);
        return false;
    }

    /** An unknown order here means corrupt data, so fail loudly: retries, then the dead-letter topic. */
    private Order loadOrder(UUID orderId) {
        return orders.findById(orderId).orElseThrow(() -> new OrderNotFoundException(orderId));
    }

    private OrderSaga loadSaga(UUID orderId) {
        return sagas.findById(orderId)
                .orElseThrow(() -> new IllegalStateException("No saga for order " + orderId));
    }
}
