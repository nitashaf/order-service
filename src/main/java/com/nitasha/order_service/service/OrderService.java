package com.nitasha.order_service.service;

import com.nitasha.order_service.model.Order;
import com.nitasha.order_service.repository.OrderRepository;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.util.List;

@Service
public class OrderService {

    private final OrderRepository repo;
    private final KafkaTemplate<String, String> kafkaTemplate;

    private static final String TOPIC = "order-placed";

    public OrderService(OrderRepository repo, KafkaTemplate<String, String> kafkaTemplate) {
        this.repo = repo;
        this.kafkaTemplate = kafkaTemplate;
    }

    public List<Order> getAll() { return repo.findAll(); }

    public Order getById(Long id) {
        return repo.findById(id)
                .orElseThrow(() -> new RuntimeException("Order not found with id: " + id));
    }

    public Order placeOrder(Order order) {
        // Set initial status
        order.setStatus("PLACED");

        // Save order to database
        Order savedOrder = repo.save(order);

        // Publish event to Kafka
        String message = "Order placed for productId: " + order.getProductId() 
                       + ", quantity: " + order.getQuantity()
                       + ", orderId: " + savedOrder.getId();
        
        kafkaTemplate.send(TOPIC, message);
        
        System.out.println("Event published to Kafka: " + message);
        
        return savedOrder;
    }
}