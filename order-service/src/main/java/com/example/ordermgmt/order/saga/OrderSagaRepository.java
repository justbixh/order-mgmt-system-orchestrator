package com.example.ordermgmt.order.saga;

import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;

/** Spring Data repository for {@link OrderSaga}; the order id is the primary key. */
public interface OrderSagaRepository extends JpaRepository<OrderSaga, UUID> {
}
