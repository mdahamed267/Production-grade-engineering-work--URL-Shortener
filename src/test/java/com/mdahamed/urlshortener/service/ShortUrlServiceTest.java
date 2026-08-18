package com.mdahamed.urlshortener.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.mdahamed.urlshortener.dto.CreateShortUrlRequest;
import com.mdahamed.urlshortener.dto.ShortUrlResponse;
import com.mdahamed.urlshortener.entity.IdempotencyRecord;
import com.mdahamed.urlshortener.entity.ShortUrl;
import com.mdahamed.urlshortener.exception.AliasAlreadyExistsException;
import com.mdahamed.urlshortener.exception.ShortUrlNotFoundException;
import com.mdahamed.urlshortener.repository.ClickEventRepository;
import com.mdahamed.urlshortener.repository.IdempotencyRecordRepository;
import com.mdahamed.urlshortener.repository.ShortUrlRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.Optional;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class ShortUrlServiceTest {

    @Mock
    private ShortUrlRepository shortUrlRepository;
    @Mock
    private ClickEventRepository clickEventRepository;
    @Mock
    private IdempotencyRecordRepository idempotencyRecordRepository;

    private ShortUrlService service;

    @BeforeEach
    void setUp() {
        ObjectMapper mapper = new ObjectMapper().findAndRegisterModules();
        service = new ShortUrlService(shortUrlRepository, clickEventRepository, idempotencyRecordRepository, mapper);
        ReflectionTestUtils.setField(service, "baseUrl", "http://localhost:8080");
    }

    @Test
    void createShortUrl_generatesBase62CodeFromSequenceAssignedId() {
        CreateShortUrlRequest request = new CreateShortUrlRequest("https://example.com/very/long/path", null, null);

        doAnswer(invocation -> {
            ShortUrl entity = invocation.getArgument(0);
            ReflectionTestUtils.setField(entity, "id", 125L); // simulates the sequence-assigned id after the flushed insert
            return entity;
        }).when(shortUrlRepository).saveAndFlush(any(ShortUrl.class));
        when(shortUrlRepository.assignShortCode(eq(125L), any(), any())).thenReturn(1);

        ShortUrlResponse response = service.createShortUrl(request, "client-1", null);

        assertThat(response.shortCode()).isEqualTo(Base62Encoder.encode(125L));
        assertThat(response.shortUrl()).isEqualTo("http://localhost:8080/" + Base62Encoder.encode(125L));
        assertThat(response.customAlias()).isFalse();
        verify(shortUrlRepository).assignShortCode(eq(125L), eq(Base62Encoder.encode(125L)), any());
    }

    @Test
    void createShortUrl_withCustomAlias_usesAliasAsShortCode() {
        CreateShortUrlRequest request = new CreateShortUrlRequest("https://example.com", "my-alias", null);
        when(shortUrlRepository.existsByShortCode("my-alias")).thenReturn(false);
        when(shortUrlRepository.saveAndFlush(any(ShortUrl.class))).thenAnswer(inv -> {
            ShortUrl entity = inv.getArgument(0);
            ReflectionTestUtils.setField(entity, "id", 7L);
            return entity;
        });

        ShortUrlResponse response = service.createShortUrl(request, "client-1", null);

        assertThat(response.shortCode()).isEqualTo("my-alias");
        assertThat(response.customAlias()).isTrue();
        verify(shortUrlRepository, never()).assignShortCode(any(), any(), any());
    }

    @Test
    void createShortUrl_withTakenAlias_throwsConflict() {
        CreateShortUrlRequest request = new CreateShortUrlRequest("https://example.com", "taken", null);
        when(shortUrlRepository.existsByShortCode("taken")).thenReturn(true);

        assertThatThrownBy(() -> service.createShortUrl(request, "client-1", null))
                .isInstanceOf(AliasAlreadyExistsException.class);

        verify(shortUrlRepository, never()).saveAndFlush(any());
    }

    @Test
    void createShortUrl_raceOnAliasFlush_mapsToConflict() {
        CreateShortUrlRequest request = new CreateShortUrlRequest("https://example.com", "race-alias", null);
        when(shortUrlRepository.existsByShortCode("race-alias")).thenReturn(false);
        when(shortUrlRepository.saveAndFlush(any(ShortUrl.class)))
                .thenThrow(new DataIntegrityViolationException("unique violation"));

        assertThatThrownBy(() -> service.createShortUrl(request, "client-1", null))
                .isInstanceOf(AliasAlreadyExistsException.class);
    }

    @Test
    void createShortUrl_withIdempotencyKey_replaysStoredResponseWithoutTouchingShortUrlRepository() throws Exception {
        ObjectMapper mapper = new ObjectMapper().findAndRegisterModules();
        ShortUrlResponse priorResponse = new ShortUrlResponse(1L, "abc123", "http://localhost:8080/abc123",
                "https://example.com", false, true, 0L, null, java.time.Instant.now(), java.time.Instant.now());
        IdempotencyRecord record = new IdempotencyRecord();
        record.setIdempotencyKey("idem-key-1");
        record.setResponseBody(mapper.writeValueAsString(priorResponse));
        when(idempotencyRecordRepository.findByIdempotencyKey("idem-key-1")).thenReturn(Optional.of(record));

        CreateShortUrlRequest request = new CreateShortUrlRequest("https://example.com", null, null);
        ShortUrlResponse response = service.createShortUrl(request, "client-1", "idem-key-1");

        assertThat(response.shortCode()).isEqualTo("abc123");
        verify(shortUrlRepository, never()).saveAndFlush(any());
    }

    @Test
    void findActiveByShortCode_forInactiveUrl_throwsNotFound() {
        ShortUrl inactive = new ShortUrl();
        ReflectionTestUtils.setField(inactive, "id", 1L);
        inactive.setShortCode("inactive1");
        inactive.setActive(false);
        when(shortUrlRepository.findByShortCode("inactive1")).thenReturn(Optional.of(inactive));

        assertThatThrownBy(() -> service.findActiveByShortCode("inactive1"))
                .isInstanceOf(ShortUrlNotFoundException.class);
    }

    @Test
    void findActiveByShortCode_forUnknownCode_throwsNotFound() {
        when(shortUrlRepository.findByShortCode("missing")).thenReturn(Optional.empty());

        assertThatThrownBy(() -> service.findActiveByShortCode("missing"))
                .isInstanceOf(ShortUrlNotFoundException.class);
    }
}
