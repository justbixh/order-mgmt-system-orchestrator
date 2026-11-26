package com.example.ordermgmt.inventory.messaging;

import com.example.ordermgmt.contract.EventEnvelope;
import com.example.ordermgmt.contract.EventPayload;
import com.example.ordermgmt.contract.Topics;
import com.example.ordermgmt.contract.commands.CommitStockCommand;
import com.example.ordermgmt.contract.commands.ReleaseStockCommand;
import com.example.ordermgmt.contract.commands.ReserveStockCommand;
import com.example.ordermgmt.inventory.ReservationService;
import com.example.ordermgmt.messaging.EventDispatcher;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * Kafka consumer of the Inventory Service. It listens <strong>only</strong> to the
 * {@code inventory-commands} topic, where the orchestrator sends {@code ReserveStock},
 * {@code CommitStock} and {@code ReleaseStock}. See {@code OrderEventListener} in the Order Service
 * for how manual acknowledgement and retries work; the mechanics are identical.
 *
 * <p><strong>Coordination style: orchestration (participant).</strong> This class obeys commands and
 * replies with events; it never decides the next step of the saga. See "Keeping it an orchestration"
 * in the README.
 */
@Component
public class InventoryEventListener {

    private static final Logger log = LoggerFactory.getLogger(InventoryEventListener.class);

    private final EventDispatcher dispatcher;
    private final ReservationService reservations;

    public InventoryEventListener(EventDispatcher dispatcher, ReservationService reservations) {
        this.dispatcher = dispatcher;
        this.reservations = reservations;
    }

    /**
     * @param message the raw JSON command
     * @param ack     handle used to commit the offset
     */
    @KafkaListener(topics = Topics.INVENTORY_COMMANDS, groupId = "inventory-service")
    public void onEvent(String message, Acknowledgment ack) {
        dispatcher.dispatch(message, this::handle);
        ack.acknowledge();
    }

    private void handle(EventEnvelope<? extends EventPayload> event) {
        switch (event.payload()) {
            case ReserveStockCommand c -> reservations.reserve(c);
            case CommitStockCommand c -> reservations.commit(c.orderId());
            case ReleaseStockCommand c -> reservations.release(c.orderId(), c.reason());
            default -> log.debug("No action for {}", event.eventType());
        }
    }
}
