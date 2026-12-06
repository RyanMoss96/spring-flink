package org.example.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableAsync;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;
import java.util.concurrent.Executor;

@Configuration
@EnableAsync // Enables Spring's background task execution capability
public class AsyncThreadConfig {

    @Bean(name = "paymentProcessingExecutor")
    public Executor paymentProcessingExecutor() {
        ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
        executor.setCorePoolSize(10);       // Minimum number of warm worker threads
        executor.setMaxPoolSize(50);        // Scale up to 50 threads during payment spikes
        executor.setQueueCapacity(1000);    // Buffer up to 1000 batches in memory if threads are busy
        executor.setThreadNamePrefix("payment-worker-");
        executor.initialize();
        return executor;
    }
}
