package com.example.ordermgmt.order;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Order Service: the customer-facing entry point of the system.
 *
 * <p>It owns the {@code orders} database, exposes the REST API, and hosts the <strong>saga
 * orchestrator</strong> ({@code OrderSagaOrchestrator}). The orchestrator starts the saga by sending
 * the {@code ReserveStock} command, then drives each step by sending commands and reacting to the
 * replies of the Inventory and Payment services, finally confirming or cancelling the order.
 */
@SpringBootApplication
public class OrderServiceApplication {

    public static void main(String[] args) {
        SpringApplication.run(OrderServiceApplication.class, args);
    }
}
