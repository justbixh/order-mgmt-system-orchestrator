package com.example.ordermgmt.contract.commands;

import com.example.ordermgmt.contract.EventPayload;
import com.example.ordermgmt.contract.events.OrderLine;
import java.util.List;
import java.util.UUID;

/**
 * <strong>Command</strong> (an instruction, not a fact): the orchestrator asks the Inventory Service
 * to reserve stock for every line of an order. This is step 1 of the order saga.
 *
 * <p>Inventory answers with {@code InventoryReserved} or {@code InventoryReservationFailed} on the
 * {@code inventory-events} topic. It carries the order lines so Inventory never has to call the Order
 * Service back.
 *
 * @param orderId the order to reserve stock for
 * @param items   the lines to reserve
 */
public record ReserveStockCommand(UUID orderId, List<OrderLine> items) implements EventPayload {
}
