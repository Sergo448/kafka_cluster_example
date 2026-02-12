package com.example.producer.service;

import com.example.shared.dto.UserEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.concurrent.CompletableFuture;

@Service
@Slf4j
@RequiredArgsConstructor
public class EventProducerService {

    private final KafkaTemplate<String, UserEvent> kafkaTemplate;

    @Value("${app.kafka.topic}")
    private String topic;

    /**
     * Ключ = userId -> события одного пользователя идут в одну партицию.
     * Порядок событий для конкретного пользователя гарантирован.
     */
    public void sendEvent(UserEvent event) {
        String key = String.valueOf(event.getUserId());

        CompletableFuture<SendResult<String, UserEvent>> future =
                kafkaTemplate.send(topic, key, event);

        future.whenComplete((result, ex) -> {
            if (ex != null) {
                log.error("Failed to send event {}: {}", event.getEventId(), ex.getMessage());
            } else {
                RecordMetadata metadata = result.getRecordMetadata();
                log.debug("Sent event {} -> partition={}, offset={}",
                        event.getEventId(),
                        metadata.partition(),
                        metadata.offset());
            }
        });
    }

    public void sendEventsBatch(List<UserEvent> events) {
        events.forEach(this::sendEvent);
    }
}
