package com.mdahamed.urlshortener.repository;

import com.mdahamed.urlshortener.entity.ClickEvent;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;

public interface ClickEventRepository extends JpaRepository<ClickEvent, Long> {

    List<ClickEvent> findByShortUrlIdOrderByClickedAtDesc(Long shortUrlId);

    long countByShortUrlId(Long shortUrlId);
}
