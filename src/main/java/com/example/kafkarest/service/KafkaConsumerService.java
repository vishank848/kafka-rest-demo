package com.example.kafkarest.service;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;

@Service
public class KafkaConsumerService {

    private final ConsumerFactory<String, String> consumerFactory;

    private final BlockingQueue<String> buffer = new LinkedBlockingQueue<>(10_000);

    public KafkaConsumerService(ConsumerFactory<String, String> consumerFactory) {
        this.consumerFactory = consumerFactory;
    }

//    @KafkaListener(
//        topics = "${app.kafka.default-topic}",
//        groupId = "${app.kafka.consumer-group}"
//    )
//    public void onMessage(String message) {
//        if (!buffer.offer(message)) {
//            buffer.poll();       // drop oldest if full
//            buffer.offer(message);
//        }
//    }

    /**
     * Drains up to maxMessages from the buffer.
     */
    public List<String> drain(int maxMessages) {
        List<String> out = new ArrayList<>(Math.max(0, maxMessages));
        buffer.drainTo(out, maxMessages);
        return out;
    }

    /**
     * Polls messages from the topic on demand.
     * Commits offsets after successful poll to avoid duplicate reads.
     */
    public List<String> consume(String topic, Duration pollDuration, int maxMessages, String groupIdOverride) {

        Consumer<String, String> consumer = createConsumer(groupIdOverride);

        try {
            consumer.subscribe(List.of(topic));

            List<String> results = new ArrayList<>();
            long end = System.currentTimeMillis() + pollDuration.toMillis();

            while (System.currentTimeMillis() < end && results.size() < maxMessages) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(300));
                records.forEach(r -> results.add(r.value()));

                if (!records.isEmpty()) {
                    consumer.commitSync();
                }
            }

            return results;
        } finally {
            consumer.close();
        }
    }

    private Consumer<String, String> createConsumer(String groupIdOverride) {
        if (groupIdOverride == null || groupIdOverride.isBlank()) {
            return consumerFactory.createConsumer();
        }

        // Override group.id for this request
        Properties overrideProps = new Properties();
        overrideProps.put("group.id", groupIdOverride);

        return consumerFactory.createConsumer(groupIdOverride, null, null, overrideProps);
    }
}
