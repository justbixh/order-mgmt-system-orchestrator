package com.example.ordermgmt.contract.commands;

import com.example.ordermgmt.contract.EventPayload;
import java.util.UUID;

/**
 * <strong>Command</strong>: the order was paid, so the Inventory Service turns the reserved units into
 * sold units. Sent by the orchestrator right after {@code PaymentSucceeded}.
 *
 * <p>Fire and forget: Inventory does not reply (see "shortcuts" in the README).
 *
 * @param orderId the paid order
 */
public record CommitStockCommand(UUID orderId) implements EventPayload {
}
