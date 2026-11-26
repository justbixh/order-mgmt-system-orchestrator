package com.example.ordermgmt.order.saga;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.example.ordermgmt.contract.EventEnvelope;
import com.example.ordermgmt.contract.EventPayload;
import com.example.ordermgmt.contract.commands.ChargePaymentCommand;
import com.example.ordermgmt.contract.commands.CommitStockCommand;
import com.example.ordermgmt.contract.commands.RefundPaymentCommand;
import com.example.ordermgmt.contract.commands.ReleaseStockCommand;
import com.example.ordermgmt.contract.commands.ReserveStockCommand;
import com.example.ordermgmt.contract.events.InventoryReleasedEvent;
import com.example.ordermgmt.contract.events.InventoryReservationExpiredEvent;
import com.example.ordermgmt.contract.events.InventoryReservationFailedEvent;
import com.example.ordermgmt.contract.events.InventoryReservedEvent;
import com.example.ordermgmt.contract.events.OrderCancelledEvent;
import com.example.ordermgmt.contract.events.OrderConfirmedEvent;
import com.example.ordermgmt.contract.events.PaymentFailedEvent;
import com.example.ordermgmt.contract.events.PaymentSucceededEvent;
import com.example.ordermgmt.messaging.OutboxService;
import com.example.ordermgmt.order.domain.Order;
import com.example.ordermgmt.order.domain.OrderItem;
import com.example.ordermgmt.order.domain.OrderNotFoundException;
import com.example.ordermgmt.order.domain.OrderRepository;
import com.example.ordermgmt.order.domain.OrderStatus;
import java.math.BigDecimal;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

/** Unit tests of the orchestrator's state machine: no Spring, no Kafka, no database. */
class OrderSagaOrchestratorTest {

    private final OrderRepository orders = mock(OrderRepository.class);
    private final OrderSagaRepository sagas = mock(OrderSagaRepository.class);
    private final OutboxService outbox = mock(OutboxService.class);
    private final OrderSagaOrchestrator orchestrator = new OrderSagaOrchestrator(orders, sagas, outbox);

    private Order order;
    private OrderSaga saga;

    @BeforeEach
    void setUp() {
        order = new Order("c-1", "a@b.c", List.of(new OrderItem("A", 2, BigDecimal.TEN)), "USD", "tok_success", null);
        saga = OrderSaga.start(order.getId());
        when(orders.findById(order.getId())).thenReturn(Optional.of(order));
        when(sagas.findById(order.getId())).thenReturn(Optional.of(saga));
    }

    private void reply(EventPayload payload) {
        orchestrator.handle(EventEnvelope.wrap(payload));
    }

    /** Everything the orchestrator queued in the outbox, in order. */
    private List<EventPayload> sent(int expected) {
        var captor = ArgumentCaptor.forClass(EventPayload.class);
        verify(outbox, times(expected)).publish(captor.capture());
        return captor.getAllValues();
    }

    private void toAwaitingPayment() {
        saga.moveTo(SagaState.AWAITING_PAYMENT);
        order.markInventoryReserved();
    }

    @Test
    void startSavesTheSagaAndSendsReserveStock() {
        orchestrator.start(order);

        var captor = ArgumentCaptor.forClass(OrderSaga.class);
        verify(sagas).save(captor.capture());
        assertThat(captor.getValue().getState()).isEqualTo(SagaState.AWAITING_STOCK);
        assertThat(sent(1).get(0)).isInstanceOfSatisfying(ReserveStockCommand.class, c -> {
            assertThat(c.orderId()).isEqualTo(order.getId());
            assertThat(c.items()).hasSize(1);
        });
    }

    @Test
    void stockReservedSendsChargePaymentAndWaitsForPayment() {
        reply(new InventoryReservedEvent(order.getId()));

        assertThat(saga.getState()).isEqualTo(SagaState.AWAITING_PAYMENT);
        assertThat(order.getStatus()).isEqualTo(OrderStatus.INVENTORY_RESERVED);
        assertThat(sent(1).get(0)).isInstanceOfSatisfying(ChargePaymentCommand.class, c -> {
            assertThat(c.amount()).isEqualByComparingTo("20.00");
            assertThat(c.paymentMethod()).isEqualTo("tok_success");
        });
    }

    @Test
    void outOfStockCancelsTheOrderWithNothingToCompensate() {
        reply(new InventoryReservationFailedEvent(order.getId(), "Insufficient stock"));

        assertThat(order.getStatus()).isEqualTo(OrderStatus.CANCELLED);
        assertThat(order.getFailureReason()).contains("Insufficient stock");
        assertThat(saga.getState()).isEqualTo(SagaState.CANCELLED);
        assertThat(sent(1).get(0)).isInstanceOf(OrderCancelledEvent.class);
    }

    @Test
    void paymentSucceededCommitsStockConfirmsTheOrderAndCompletes() {
        toAwaitingPayment();

        reply(new PaymentSucceededEvent(order.getId(), UUID.randomUUID(), BigDecimal.TEN, "USD"));

        assertThat(order.getStatus()).isEqualTo(OrderStatus.CONFIRMED);
        assertThat(saga.getState()).isEqualTo(SagaState.COMPLETED);
        var out = sent(2);
        assertThat(out.get(0)).isInstanceOf(CommitStockCommand.class);
        assertThat(out.get(1)).isInstanceOf(OrderConfirmedEvent.class);
    }

    @Test
    void paymentFailedCancelsAndAsksInventoryToReleaseTheStock() {
        toAwaitingPayment();

        reply(new PaymentFailedEvent(order.getId(), UUID.randomUUID(), "Card declined"));

        assertThat(order.getStatus()).isEqualTo(OrderStatus.CANCELLED);
        assertThat(order.getFailureReason()).contains("Card declined");
        assertThat(saga.getState()).isEqualTo(SagaState.COMPENSATING);
        var out = sent(2);
        assertThat(out.get(0)).isInstanceOf(OrderCancelledEvent.class);
        assertThat(out.get(1)).isInstanceOf(ReleaseStockCommand.class);
    }

    @Test
    void compensationIsFinishedWhenInventoryConfirmsTheRelease() {
        toAwaitingPayment();
        reply(new PaymentFailedEvent(order.getId(), UUID.randomUUID(), "Card declined"));

        reply(new InventoryReleasedEvent(order.getId(), "Payment failed"));

        assertThat(saga.getState()).isEqualTo(SagaState.CANCELLED);
    }

    @Test
    void expiredReservationCancelsAndBlocksALateCharge() {
        toAwaitingPayment();

        reply(new InventoryReservationExpiredEvent(order.getId(), "Reservation expired"));

        assertThat(order.getStatus()).isEqualTo(OrderStatus.CANCELLED);
        assertThat(saga.getState()).isEqualTo(SagaState.CANCELLED);
        var out = sent(2);
        assertThat(out.get(0)).isInstanceOf(OrderCancelledEvent.class);
        assertThat(out.get(1)).isInstanceOf(RefundPaymentCommand.class);
    }

    @Test
    void customerCancelWhileWaitingForPaymentReleasesStockAndRefunds() {
        toAwaitingPayment();

        orchestrator.cancelByCustomer(order);

        assertThat(order.getStatus()).isEqualTo(OrderStatus.CANCELLED);
        assertThat(saga.getState()).isEqualTo(SagaState.COMPENSATING);
        var out = sent(3);
        assertThat(out.get(0)).isInstanceOf(OrderCancelledEvent.class);
        assertThat(out.get(1)).isInstanceOf(ReleaseStockCommand.class);
        assertThat(out.get(2)).isInstanceOf(RefundPaymentCommand.class);
    }

    @Test
    void customerCancelWhileWaitingForStockDoesNotSendARefund() {
        orchestrator.cancelByCustomer(order);

        assertThat(saga.getState()).isEqualTo(SagaState.COMPENSATING);
        var out = sent(2);
        assertThat(out.get(1)).isInstanceOf(ReleaseStockCommand.class);
        assertThat(out).noneMatch(p -> p instanceof RefundPaymentCommand);
    }

    @Test
    void latePaymentSucceededAfterACancelIsIgnored() {
        toAwaitingPayment();
        orchestrator.cancelByCustomer(order);

        reply(new PaymentSucceededEvent(order.getId(), UUID.randomUUID(), BigDecimal.TEN, "USD"));

        assertThat(order.getStatus()).isEqualTo(OrderStatus.CANCELLED);
        assertThat(saga.getState()).isEqualTo(SagaState.COMPENSATING);
        sent(3); // still only the three messages from the cancel, nothing new
    }

    @Test
    void duplicateStockReservedReplyDoesNotChargeTwice() {
        reply(new InventoryReservedEvent(order.getId()));
        reply(new InventoryReservedEvent(order.getId()));

        sent(1);
        assertThat(saga.getState()).isEqualTo(SagaState.AWAITING_PAYMENT);
    }

    @Test
    void replyForAnUnknownOrderFailsSoItIsRetriedAndDeadLettered() {
        UUID unknown = UUID.randomUUID();
        when(sagas.findById(unknown)).thenReturn(Optional.empty());

        assertThatThrownBy(() -> reply(new PaymentFailedEvent(unknown, UUID.randomUUID(), "x")))
                .isInstanceOf(IllegalStateException.class);
        verify(outbox, never()).publish(any());
    }

    @Test
    void replyForASagaWithoutAnOrderFailsLoudly() {
        UUID id = UUID.randomUUID();
        when(sagas.findById(id)).thenReturn(Optional.of(OrderSaga.start(id)));
        when(orders.findById(id)).thenReturn(Optional.empty());

        assertThatThrownBy(() -> reply(new InventoryReservedEvent(id))).isInstanceOf(OrderNotFoundException.class);
    }
}
