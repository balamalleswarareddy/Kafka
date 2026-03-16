// Documentation: docs/architecture/outbox-pattern.md

package com.kafkalearn.repository;

import com.kafkalearn.model.OutboxEvent;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.List;

@Repository
public interface OutboxEventRepository extends JpaRepository<OutboxEvent, String> {
    
    /**
     * Find unprocessed events ordered by creation time
     * Used by the outbox publisher to poll for new events
     */
    List<OutboxEvent> findByProcessedFalseOrderByCreatedAtAsc();
}
