package com.example.ordermgmt.contract.commands;

import com.example.ordermgmt.contract.EventPayload;
import java.math.BigDecimal;
import java.util.UUID;

/**
 * <strong>Command</strong>: the orchestrator asks the Payment Service to charge the customer. This is
 * step 2 of the order saga, sent once stock is reserved.
 *
 * <p>Payment answers with {@code PaymentSucceeded} or {@code PaymentFailed} on the
 * {@code payment-events} topic.
 *
 * @param orderId       the order being paid
 * @param customerId    who pays
 * @param amount        how much
 * @param currency      ISO 4217 currency code
 * @param paymentMethod opaque payment token chosen by the customer (see the mock gateway)
 */
public record ChargePaymentCommand(UUID orderId, String customerId, BigDecimal amount, String currency,
                                   String paymentMethod) implements EventPayload {
}
