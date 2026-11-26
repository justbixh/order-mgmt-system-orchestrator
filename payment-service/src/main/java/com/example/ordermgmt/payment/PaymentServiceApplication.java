package com.example.ordermgmt.payment;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Payment Service: an orchestration participant. It obeys the {@code ChargePayment} and
 * {@code RefundPayment} commands from the orchestrator and replies with {@code PaymentSucceeded},
 * {@code PaymentFailed} or {@code PaymentRefunded}.
 */
@SpringBootApplication
public class PaymentServiceApplication {

    public static void main(String[] args) {
        SpringApplication.run(PaymentServiceApplication.class, args);
    }
}
