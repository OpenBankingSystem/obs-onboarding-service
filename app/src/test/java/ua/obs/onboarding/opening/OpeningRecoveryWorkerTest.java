package ua.obs.onboarding.opening;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

class OpeningRecoveryWorkerTest {
    @Test void boundsConcurrentRecoveryWithoutBlockingTheSchedulerOrDuplicatingInFlightApplication() throws Exception {
        OpeningStore store = mock(OpeningStore.class);
        OpeningService service = mock(OpeningService.class);
        UUID first = UUID.randomUUID(), second = UUID.randomUUID();
        when(store.recoverableApplications(100)).thenReturn(List.of(first, second));
        CountDownLatch started = new CountDownLatch(1), release = new CountDownLatch(1), finished = new CountDownLatch(1);
        doAnswer(invocation -> {
            started.countDown();
            release.await(3, TimeUnit.SECONDS);
            finished.countDown();
            return null;
        }).when(service).advanceInBackground(first);
        OpeningProperties properties = new OpeningProperties(true, null, null, null, 0, 0, null, null);
        OpeningRecoveryWorker worker = new OpeningRecoveryWorker(properties, store, service, 1);
        try {
            worker.poll();
            assertThat(started.await(2, TimeUnit.SECONDS)).isTrue();
            worker.poll();
            verify(service, never()).advanceInBackground(second);
            verify(service).advanceInBackground(first);
            release.countDown();
            assertThat(finished.await(2, TimeUnit.SECONDS)).isTrue();
        } finally { release.countDown(); worker.close(); }
    }

    @Test void disabledFeatureNeverScansOrMakesBankCalls() {
        OpeningStore store = mock(OpeningStore.class);
        OpeningService service = mock(OpeningService.class);
        OpeningProperties properties = new OpeningProperties(false, null, null, null, 0, 0, null, null);
        OpeningRecoveryWorker worker = new OpeningRecoveryWorker(properties, store, service, 2);
        try {
            worker.poll();
            verify(store, never()).recoverableApplications(100);
            verify(service, never()).advanceInBackground(any());
        } finally { worker.close(); }
    }
}
