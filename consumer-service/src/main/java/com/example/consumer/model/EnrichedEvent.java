package com.example.consumer.model;

import com.example.shared.dto.UserEvent;
import lombok.Builder;
import lombok.Data;

import java.time.LocalDateTime;
import java.util.Map;

@Data
@Builder
public class EnrichedEvent {
    // Все поля UserEvent
    private String eventId;
    private Long userId;
    private String eventType;
    private String page;
    private Double amount;
    private Map<String, String> properties;
    private LocalDateTime eventTime;
    // Метаданные Kafka
    private String kafkaTopic;
    private int kafkaPartition;
    private long kafkaOffset;

    public static EnrichedEvent of(UserEvent event, int partition, long offset) {
        return EnrichedEvent.builder()
                .eventId(event.getEventId())
                .userId(event.getUserId())
                .eventType(event.getEventType())
                .page(event.getPage())
                .amount(event.getAmount())
                .properties(event.getProperties())
                .eventTime(event.getEventTime())
                .kafkaTopic("user-events")
                .kafkaPartition(partition)
                .kafkaOffset(offset)
                .build();
    }
}
