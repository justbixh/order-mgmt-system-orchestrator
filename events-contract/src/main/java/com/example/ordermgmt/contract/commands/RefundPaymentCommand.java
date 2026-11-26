package com.example.ordermgmt.contract.commands;

import com.example.ordermgmt.contract.EventPayload;
import java.util.UUID;

/**
 * <strong>Command</strong>: the orchestrator asks the Payment Service to make sure an order is not paid
 * for. This is the compensation for {@link ChargePaymentCommand}.
 *
 * <ul>
 *   <li>payment completed: it is refunded and {@code PaymentRefunded} is published;</li>
 *   <li>no payment yet: a cancelled placeholder is stored, so a charge command that is still in flight
 *       is skipped;</li>
 *   <li>payment failed, refunded or cancelled: nothing to do.</li>
 * </ul>
 *
 * @param orderId the order that must not stay paid
 * @param reason  why the orchestrator cancelled it
 */
public record RefundPaymentCommand(UUID orderId, String reason) implements EventPayload {
}
