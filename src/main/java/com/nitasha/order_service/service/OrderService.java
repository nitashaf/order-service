package com.nitasha.order_service.service;

import com.nitasha.order_service.event.OrderEvent;
import com.nitasha.order_service.model.Order;
import com.nitasha.order_service.repository.OrderRepository;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.util.List;

@Service
public class OrderService {

    private final OrderRepository repo;
    private final KafkaTemplate<String, OrderEvent> kafkaTemplate;

    private static final String TOPIC = "order-placed";

    public OrderService(OrderRepository repo, KafkaTemplate<String, OrderEvent> kafkaTemplate) {
        this.repo = repo;
        this.kafkaTemplate = kafkaTemplate;
    }

    public List<Order> getAll() { return repo.findAll(); }

    public Order getById(Long id) {
        return repo.findById(id)
                .orElseThrow(() -> new RuntimeException("Order not found with id: " + id));
    }

    /**
     * Places a new order in the system.
     *
     * <p>
     * This method performs the following steps:
     * <ul>
     *     <li>Sets the initial status of the order to {@code "PLACED"}.</li>
     *     <li>Persists the order to the database using the {@link OrderRepository}.</li>
     *     <li>Publishes an "order placed" JSON event to Kafka with order details.</li>
     *     <li>Logs the published event message to the system console.</li>
     *     <li>Returns the saved {@link Order} object, including its generated ID.</li>
     * </ul>
     * </p>
     *
     * @param order the {@link Order} object containing the information of the order to be placed.
     *              The status field will be overwritten as "PLACED".
     * @return the saved {@link Order} entity, which includes the generated order ID and updated status.
     * @throws RuntimeException if saving the order fails for reasons unrelated to the repository implementation.
     */
    public Order placeOrder(Order order) {
        // Set initial status
        order.setStatus("PLACED");

        // Save order to database
        Order savedOrder = repo.save(order);

        // Publish JSON event to Kafka
        OrderEvent event = new OrderEvent(
                savedOrder.getId(),
                savedOrder.getProductId(),
                savedOrder.getQuantity(),
                savedOrder.getStatus()
        );

        kafkaTemplate.send(TOPIC, event);

        System.out.println("Event published to Kafka: " + event);
        
        return savedOrder;
    }
}