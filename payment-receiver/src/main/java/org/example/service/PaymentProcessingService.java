package org.example.service;

import org.springframework.scheduling.annotation.Async;
import org.springframework.stereotype.Service;
import java.util.List;
import java.util.Map;

@Service
public class PaymentProcessingService {

    @Async("paymentProcessingExecutor") // Tells Spring to run this on our custom thread pool
    public void processPaymentBatch(List<Map<String, Object>> payments) {
        // This execution runs completely independently of the HTTP response loop
        for (Map<String, Object> payment : payments) {
            System.out.println("[" + Thread.currentThread().getName() + "] Processing BU Payment: " + payment.get("paymentId") + " " + payment.get("amount"));

            // TODO: Add your specific domain logic here (e.g., save to DB, trigger invoices)
        }
    }
}