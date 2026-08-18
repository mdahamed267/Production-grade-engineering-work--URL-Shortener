package com.mdahamed;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableAsync;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * Entry point for the URL Shortener + Kafka choreography-based SDLC orchestration engine.
 *
 * Two independent subsystems live in this single deployable:
 *  - com.mdahamed.urlshortener: the product being built (a real URL shortener service).
 *  - com.mdahamed.saga: the agentic orchestration engine used to demonstrate the SDLC
 *    choreography (requirements -> design -> implementation/testing -> documentation ->
 *    release-readiness) that was used to build the above, driven entirely by Kafka topics
 *    with no central coordinator.
 */
@SpringBootApplication
@EnableAsync
@EnableScheduling
public class UrlShortenerSagaApplication {

    public static void main(String[] args) {
        SpringApplication.run(UrlShortenerSagaApplication.class, args);
    }
}
