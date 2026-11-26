package com.example.ordermgmt.contract;

/**
 * Names of the Kafka topics used by the system.
 *
 * <p><strong>Orchestration.</strong> Two kinds of message travel between services:
 * <ul>
 *   <li><em>commands</em> (imperatives such as {@code ReserveStock}) go from the Order Service's
 *       orchestrator to a participant, on that participant's {@code *-commands} topic;</li>
 *   <li><em>replies and announcements</em> (past-tense facts such as {@code InventoryReserved}) go
 *       back on the participant's {@code *-events} topic. The orchestrator is the only consumer of
 *       the replies; Notification only reads the Order Service's announcements.</li>
 * </ul>
 *
 * <p>Every topic is keyed by {@code orderId}. Kafka only guarantees ordering inside a
 * single partition, and records with the same key always land in the same partition, so all
 * events about one order stay in the order they were published.
 *
 * <p>Every topic also has a dead-letter topic named {@code <topic>}{@value #DEAD_LETTER_SUFFIX},
 * where records that could not be processed after all retries are parked for inspection.
 */
public final class Topics {

    /** Commands the orchestrator sends to the Inventory Service. */
    public static final String INVENTORY_COMMANDS = "inventory-commands";

    /** Commands the orchestrator sends to the Payment Service. */
    public static final String PAYMENT_COMMANDS = "payment-commands";

    /** Announcements published by the Order Service (order confirmed or cancelled). */
    public static final String ORDER_EVENTS = "order-events";

    /** Replies and events published by the Inventory Service. */
    public static final String INVENTORY_EVENTS = "inventory-events";

    /** Replies and events published by the Payment Service. */
    public static final String PAYMENT_EVENTS = "payment-events";

    /** Suffix appended to a topic name to get its dead-letter topic. */
    public static final String DEAD_LETTER_SUFFIX = ".DLT";

    private Topics() {
    }
}
