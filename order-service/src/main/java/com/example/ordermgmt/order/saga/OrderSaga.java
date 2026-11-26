package com.example.ordermgmt.order.saga;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.Version;
import java.time.Instant;
import java.util.UUID;

/**
 * The persisted state of one order's saga. There is exactly one row per order, created in the same
 * transaction as the order itself.
 *
 * <p>Persisting the state is what makes this an <em>orchestration</em>: the orchestrator can always
 * answer "what is this order waiting for?" from one row instead of reconstructing it from events
 * spread over several services. {@code version} gives optimistic locking, so two replies for the same
 * order processed at the same time cannot both win.
 */
@Entity
@Table(name = "order_saga")
public class OrderSaga {

    @Id
    @Column(name = "order_id")
    private UUID orderId;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private SagaState state;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    @Version
    private long version;

    protected OrderSaga() {
        // required by JPA
    }

    private OrderSaga(UUID orderId) {
        this.orderId = orderId;
        this.state = SagaState.AWAITING_STOCK;
        this.createdAt = Instant.now();
        this.updatedAt = this.createdAt;
    }

    /** Starts a saga for a new order, waiting for the stock reservation. */
    public static OrderSaga start(UUID orderId) {
        return new OrderSaga(orderId);
    }

    /**
     * Moves the saga to the next state.
     *
     * @throws IllegalStateException if the transition is not allowed (a bug in the orchestrator)
     */
    public void moveTo(SagaState target) {
        if (!state.canTransitionTo(target)) {
            throw new IllegalStateException("Saga for order %s cannot move from %s to %s".formatted(orderId, state, target));
        }
        this.state = target;
        this.updatedAt = Instant.now();
    }

    public UUID getOrderId() {
        return orderId;
    }

    public SagaState getState() {
        return state;
    }

    public Instant getUpdatedAt() {
        return updatedAt;
    }
}
