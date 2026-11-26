package com.example.ordermgmt.order.saga;

import java.util.Set;

/**
 * Where an order is in the saga, as tracked by the orchestrator.
 *
 * <pre>
 *  AWAITING_STOCK ──InventoryReserved──► AWAITING_PAYMENT ──PaymentSucceeded──► COMPLETED
 *        │                                      │
 *        │ InventoryReservationFailed           │ PaymentFailed / customer cancels
 *        ▼                                      ▼
 *    CANCELLED  ◄────InventoryReleased──── COMPENSATING
 * </pre>
 *
 * <p>This is <em>not</em> the same thing as {@code OrderStatus}. The order status is what the
 * customer sees; the saga state is the orchestrator's private bookkeeping of which step it is
 * waiting for (including compensation that has been requested but not yet confirmed).
 */
public enum SagaState {

    /** {@code ReserveStock} was sent; waiting for Inventory's reply. */
    AWAITING_STOCK,

    /** Stock is reserved and {@code ChargePayment} was sent; waiting for Payment's reply. */
    AWAITING_PAYMENT,

    /** Payment succeeded and the order was confirmed. Terminal. */
    COMPLETED,

    /** The order was cancelled after something had to be undone; waiting for {@code InventoryReleased}. */
    COMPENSATING,

    /** The order was cancelled and nothing is left to undo. Terminal. */
    CANCELLED;

    /** @return {@code true} if no further reply can change the saga */
    public boolean isTerminal() {
        return this == COMPLETED || this == CANCELLED;
    }

    /** @return {@code true} if the saga may move from this state to {@code target} */
    public boolean canTransitionTo(SagaState target) {
        return allowedTargets().contains(target);
    }

    private Set<SagaState> allowedTargets() {
        return switch (this) {
            case AWAITING_STOCK -> Set.of(AWAITING_PAYMENT, COMPENSATING, CANCELLED);
            case AWAITING_PAYMENT -> Set.of(COMPLETED, COMPENSATING, CANCELLED);
            case COMPENSATING -> Set.of(CANCELLED);
            case COMPLETED, CANCELLED -> Set.of();
        };
    }
}
