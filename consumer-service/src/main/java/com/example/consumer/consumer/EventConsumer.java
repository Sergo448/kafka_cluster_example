package com.example.consumer.consumer;

import com.example.consumer.model.EnrichedEvent;
import com.example.consumer.processor.EventBatchProcessor;
import com.example.shared.dto.UserEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;

@Component
@Slf4j
@RequiredArgsConstructor
public class EventConsumer {

    private final EventBatchProcessor batchProcessor;

    @KafkaListener(
            topics = "${app.kafka.topic}",
            groupId = "${spring.kafka.consumer.group-id}",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void consume(
            @Payload List<UserEvent> events,
            @Header(KafkaHeaders.RECEIVED_PARTITION) List<Integer> partitions,
            @Header(KafkaHeaders.OFFSET) List<Long> offsets,
            Acknowledgment acknowledgment
    ) {
        log.info("Received batch: {} events from partitions: {}",
                events.size(), partitions.stream().distinct().toList());

        try {
            List<EnrichedEvent> enriched = new ArrayList<>();
            for (int i = 0; i < events.size(); i++) {
                enriched.add(EnrichedEvent.of(events.get(i), partitions.get(i), offsets.get(i)));
            }

            batchProcessor.processBatch(enriched);

            // Коммитим ТОЛЬКО после успешной вставки в ClickHouse
            // At-least-once: дубль возможен, потеря — нет
            acknowledgment.acknowledge();

        } catch (Exception e) {
            log.error("Failed to process batch, NOT committing offset. Will retry.", e);
            // Не вызываем acknowledge() -> Kafka перечитает батч
        }
    }
}
