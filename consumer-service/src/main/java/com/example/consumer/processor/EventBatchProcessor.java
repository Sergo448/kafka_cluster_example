package com.example.consumer.processor;

import com.example.consumer.model.EnrichedEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.sql.Timestamp;
import java.sql.Types;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

@Service
@Slf4j
@RequiredArgsConstructor
public class EventBatchProcessor {

    private final JdbcTemplate jdbcTemplate;

    private static final String INSERT_SQL = """
        INSERT INTO user_events
            (event_id, user_id, event_type, page, amount, properties,
             kafka_topic, kafka_partition, kafka_offset, event_time)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """;

    public void processBatch(List<EnrichedEvent> events) {
        if (events.isEmpty()) return;

        long start = System.currentTimeMillis();

        jdbcTemplate.batchUpdate(INSERT_SQL, events, events.size(), (ps, event) -> {
            ps.setString(1, event.getEventId());
            ps.setLong(2, event.getUserId());
            ps.setString(3, event.getEventType());
            ps.setString(4, event.getPage());
            if (event.getAmount() != null) {
                ps.setDouble(5, event.getAmount());
            } else {
                ps.setNull(5, Types.DOUBLE);
            }
            ps.setString(6, mapToClickHouseMap(event.getProperties()));
            ps.setString(7, event.getKafkaTopic());
            ps.setInt(8, event.getKafkaPartition());
            ps.setLong(9, event.getKafkaOffset());
            ps.setTimestamp(10, Timestamp.valueOf(event.getEventTime()));
        });

        log.info("Inserted {} events in {}ms",
                events.size(), System.currentTimeMillis() - start);
    }

    private String mapToClickHouseMap(Map<String, String> map) {
        if (map == null || map.isEmpty()) return "{}";
        return map.entrySet().stream()
                .map(e -> "'" + e.getKey() + "':'" + e.getValue() + "'")
                .collect(Collectors.joining(",", "{", "}"));
    }
}
