package com.example.ordermgmt.contract.events;

import com.example.ordermgmt.contract.EventPayload;
import java.util.UUID;

/**
 * Reply from the Inventory Service to {@code ReserveStock}: all units are now held for the order.
 *
 * <p>It carries only the order id. In an orchestration the Inventory Service knows nothing about
 * payments; the orchestrator decides what happens next.
 *
 * @param orderId the order whose stock is reserved
 */
public record InventoryReservedEvent(UUID orderId) implements EventPayload {
}
