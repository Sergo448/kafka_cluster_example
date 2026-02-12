package com.example.shared.dto;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;
import java.util.Map;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@JsonIgnoreProperties(ignoreUnknown = true)
public class UserEvent {
    private String eventId;
    private Long userId;
    private String eventType;    // CLICK, VIEW, PURCHASE, ADD_TO_CART
    private String page;
    private Double amount;       // только для PURCHASE
    private Map<String, String> properties;
    private LocalDateTime eventTime;
}
