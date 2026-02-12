package com.example.producer.simulator;

import com.example.producer.service.EventProducerService;
import com.example.shared.dto.UserEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;
import java.util.Map;
import java.util.Random;
import java.util.UUID;

@Component
@Slf4j
@RequiredArgsConstructor
@ConditionalOnProperty(name = "simulation.enabled", havingValue = "true")
public class EventSimulator {

    private final EventProducerService producerService;
    private final Random random = new Random();

    private static final String[] EVENT_TYPES = {"CLICK", "VIEW", "PURCHASE", "ADD_TO_CART"};
    private static final String[] PAGES       = {"/home", "/catalog", "/product/1", "/cart", "/checkout"};
    private static final String[] BROWSERS    = {"Chrome", "Firefox", "Safari", "Edge"};
    private static final String[] OS_LIST     = {"Windows", "MacOS", "Linux", "Android", "iOS"};
    private static final String[] COUNTRIES   = {"RU", "US", "DE", "FR", "GB"};

    @Scheduled(fixedRate = 10)  // каждые 10мс = ~100 событий/сек
    public void generateEvent() {
        String eventType = EVENT_TYPES[random.nextInt(EVENT_TYPES.length)];

        UserEvent event = UserEvent.builder()
                .eventId(UUID.randomUUID().toString())
                .userId((long) random.nextInt(10_000))
                .eventType(eventType)
                .page(PAGES[random.nextInt(PAGES.length)])
                .amount(eventType.equals("PURCHASE") ? 10 + random.nextDouble() * 990 : null)
                .properties(Map.of(
                        "browser", BROWSERS[random.nextInt(BROWSERS.length)],
                        "os",      OS_LIST[random.nextInt(OS_LIST.length)],
                        "country", COUNTRIES[random.nextInt(COUNTRIES.length)]
                ))
                .eventTime(LocalDateTime.now())
                .build();

        producerService.sendEvent(event);
    }
}
