package com.example.ordermgmt.inventory;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Inventory Service: owns product stock and the reservations made for orders.
 *
 * <p>It is an orchestration <em>participant</em>: it only obeys commands from the orchestrator in the
 * Order Service ({@code ReserveStock}, {@code CommitStock}, {@code ReleaseStock}) and answers with
 * reply events. It does not listen to any other service.
 */
@SpringBootApplication
public class InventoryServiceApplication {

    public static void main(String[] args) {
        SpringApplication.run(InventoryServiceApplication.class, args);
    }
}
