package com.example.ordermgmt.contract.commands;

import com.example.ordermgmt.contract.EventPayload;
import java.util.UUID;

/**
 * <strong>Command</strong>: the orchestrator asks the Inventory Service to give an order's stock back.
 * This is the compensation for {@link ReserveStockCommand}.
 *
 * <p>Inventory <em>always</em> answers with {@code InventoryReleased}, even when there was nothing to
 * release, so the orchestrator can tell that the compensation has finished.
 *
 * @param orderId the order whose stock is released
 * @param reason  why, copied into the reply
 */
public record ReleaseStockCommand(UUID orderId, String reason) implements EventPayload {
}
