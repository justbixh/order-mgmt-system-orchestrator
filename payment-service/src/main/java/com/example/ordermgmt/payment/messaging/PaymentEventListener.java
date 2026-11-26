package com.example.ordermgmt.payment.messaging;

import com.example.ordermgmt.contract.EventEnvelope;
import com.example.ordermgmt.contract.EventPayload;
import com.example.ordermgmt.contract.Topics;
import com.example.ordermgmt.contract.commands.ChargePaymentCommand;
import com.example.ordermgmt.contract.commands.RefundPaymentCommand;
import com.example.ordermgmt.messaging.EventDispatcher;
import com.example.ordermgmt.payment.PaymentService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * Kafka consumer of the Payment Service. It listens <strong>only</strong> to the
 * {@code payment-commands} topic, where the orchestrator sends {@code ChargePayment} and
 * {@code RefundPayment}.
 *
 * <p><strong>Coordination style: orchestration (participant).</strong> This class obeys commands and
 * replies with events; it never decides the next step of the saga. See "Keeping it an orchestration"
 * in the README.
 */
@Component
public class PaymentEventListener {

    private static final Logger log = LoggerFactory.getLogger(PaymentEventListener.class);

    private final EventDispatcher dispatcher;
    private final PaymentService payments;

    public PaymentEventListener(EventDispatcher dispatcher, PaymentService payments) {
        this.dispatcher = dispatcher;
        this.payments = payments;
    }

    /**
     * @param message the raw JSON command
     * @param ack     handle used to commit the offset
     */
    @KafkaListener(topics = Topics.PAYMENT_COMMANDS, groupId = "payment-service")
    public void onEvent(String message, Acknowledgment ack) {
        dispatcher.dispatch(message, this::handle);
        ack.acknowledge();
    }

    private void handle(EventEnvelope<? extends EventPayload> event) {
        switch (event.payload()) {
            case ChargePaymentCommand c -> payments.charge(c);
            case RefundPaymentCommand c -> payments.refund(c.orderId());
            default -> log.debug("No action for {}", event.eventType());
        }
    }
}
