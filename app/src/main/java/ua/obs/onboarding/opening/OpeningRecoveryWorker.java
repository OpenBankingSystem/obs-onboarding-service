package ua.obs.onboarding.opening;

import jakarta.annotation.PreDestroy;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/** Resumes committed bank operations and decisions even after the applicant closes the browser. */
@Component
class OpeningRecoveryWorker {
    private static final Logger LOG = LoggerFactory.getLogger(OpeningRecoveryWorker.class);
    private final OpeningProperties properties;
    private final OpeningStore store;
    private final OpeningService service;
    private final ExecutorService workers;
    private final Semaphore capacity;
    private final Set<UUID> inFlight = ConcurrentHashMap.newKeySet();

    OpeningRecoveryWorker(OpeningProperties properties, OpeningStore store, OpeningService service,
            @Value("${onboarding.opening.recovery.concurrency:2}") int concurrency) {
        if (concurrency < 1 || concurrency > 8) throw new IllegalArgumentException("INVALID_OPENING_RECOVERY_CONCURRENCY");
        this.properties = properties;
        this.store = store;
        this.service = service;
        capacity = new Semaphore(concurrency);
        workers = Executors.newFixedThreadPool(concurrency, Thread.ofVirtual().name("opening-recovery-", 0).factory());
    }

    @Scheduled(fixedDelayString = "${onboarding.opening.recovery.poll-interval:5s}",
            initialDelayString = "${onboarding.opening.recovery.initial-delay:10s}")
    void poll() {
        if (!properties.enabled() || workers.isShutdown()) return;
        try {
            for (UUID id : store.recoverableApplications(100)) {
                if (inFlight.contains(id)) continue;
                if (!capacity.tryAcquire()) break;
                if (!inFlight.add(id)) { capacity.release(); continue; }
                try {
                    workers.submit(() -> {
                        try { service.advanceInBackground(id); }
                        catch (OpeningException deferred) {
                            if (deferred.status().value() != 409)
                                LOG.warn("Account opening recovery deferred: {}", deferred.code());
                        } catch (RuntimeException deferred) {
                            LOG.warn("Account opening recovery deferred: {}", deferred.getClass().getSimpleName());
                        } finally {
                            inFlight.remove(id);
                            capacity.release();
                        }
                    });
                } catch (java.util.concurrent.RejectedExecutionException shuttingDown) {
                    inFlight.remove(id);
                    capacity.release();
                    return;
                }
            }
        } catch (RuntimeException unavailable) {
            LOG.warn("Account opening recovery scan deferred: {}", unavailable.getClass().getSimpleName());
        }
    }

    @PreDestroy void close() { workers.shutdownNow(); }
}
