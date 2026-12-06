package org.example.controller;

import org.example.service.PaymentProcessingService;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api/payments")
public class PaymentIngestionController {

    private final PaymentProcessingService paymentService;

    public PaymentIngestionController(PaymentProcessingService paymentService) {
        this.paymentService = paymentService;
    }

    @PostMapping("/batch")
    public ResponseEntity<Void> receiveFilteredPayments(@RequestBody List<Map<String, Object>> paymentBatch) {
        // 1. Offload the batch to the background thread pool instantly
        paymentService.processPaymentBatch(paymentBatch);

        // 2. Return HTTP 202 immediately to signify acknowledgment without waiting
        return ResponseEntity.accepted().build();
    }
}
