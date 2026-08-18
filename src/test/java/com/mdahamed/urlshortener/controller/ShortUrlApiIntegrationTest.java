package com.mdahamed.urlshortener.controller;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

/**
 * End-to-end test of the URL shortener REST API against a real (H2)
 * database and cache layer, exercising create / redirect / analytics /
 * deactivate / idempotency replay / alias-collision behavior through the
 * actual Spring MVC stack.
 */
@SpringBootTest
@AutoConfigureMockMvc
@ActiveProfiles("test")
@EmbeddedKafka(partitions = 1, controlledShutdown = true)
class ShortUrlApiIntegrationTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @Test
    void createRedirectAndAnalytics_fullLifecycle() throws Exception {
        String body = """
                {"originalUrl": "https://example.com/some/page"}
                """;

        String response = mockMvc.perform(post("/api/v1/short-urls")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(body))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.shortCode").isNotEmpty())
                .andExpect(jsonPath("$.originalUrl").value("https://example.com/some/page"))
                .andReturn().getResponse().getContentAsString();

        String shortCode = objectMapper.readTree(response).get("shortCode").asText();

        mockMvc.perform(get("/" + shortCode))
                .andExpect(status().isFound())
                .andExpect(header().string("Location", "https://example.com/some/page"));

        mockMvc.perform(get("/api/v1/short-urls/" + shortCode + "/analytics"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.shortCode").value(shortCode));

        mockMvc.perform(delete("/api/v1/short-urls/" + shortCode))
                .andExpect(status().isNoContent());

        mockMvc.perform(get("/" + shortCode))
                .andExpect(status().isNotFound());
    }

    @Test
    void createWithCustomAlias_thenDuplicateAlias_returns409() throws Exception {
        String alias = "unique-alias-" + System.nanoTime();
        String body = String.format("""
                {"originalUrl": "https://example.com/a", "customAlias": "%s"}
                """, alias);

        mockMvc.perform(post("/api/v1/short-urls")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(body))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.shortCode").value(alias));

        mockMvc.perform(post("/api/v1/short-urls")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(body))
                .andExpect(status().isConflict());
    }

    @Test
    void createWithIdempotencyKey_replaysOriginalResponseOnRetry() throws Exception {
        String idempotencyKey = "idem-" + System.nanoTime();
        String body = """
                {"originalUrl": "https://example.com/idempotent"}
                """;

        String first = mockMvc.perform(post("/api/v1/short-urls")
                        .contentType(MediaType.APPLICATION_JSON)
                        .header("Idempotency-Key", idempotencyKey)
                        .content(body))
                .andExpect(status().isCreated())
                .andReturn().getResponse().getContentAsString();

        String second = mockMvc.perform(post("/api/v1/short-urls")
                        .contentType(MediaType.APPLICATION_JSON)
                        .header("Idempotency-Key", idempotencyKey)
                        .content(body))
                .andExpect(status().isCreated())
                .andReturn().getResponse().getContentAsString();

        String firstCode = objectMapper.readTree(first).get("shortCode").asText();
        String secondCode = objectMapper.readTree(second).get("shortCode").asText();
        org.junit.jupiter.api.Assertions.assertEquals(firstCode, secondCode);
    }

    @Test
    void createWithInvalidUrl_returns400() throws Exception {
        String body = """
                {"originalUrl": "not-a-url"}
                """;
        mockMvc.perform(post("/api/v1/short-urls")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(body))
                .andExpect(status().isBadRequest());
    }

    @Test
    void redirectForUnknownCode_returns404() throws Exception {
        mockMvc.perform(get("/does-not-exist-code"))
                .andExpect(status().isNotFound());
    }
}
