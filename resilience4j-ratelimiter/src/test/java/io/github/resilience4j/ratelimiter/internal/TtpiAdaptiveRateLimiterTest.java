/*
 *
 *  Copyright 2026 SongHayoung
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *         http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 *
 *
 */
package io.github.resilience4j.ratelimiter.internal;

import io.github.resilience4j.core.functions.CheckedRunnable;
import io.github.resilience4j.ratelimiter.AdaptiveRateLimiter;
import io.github.resilience4j.ratelimiter.AdaptiveRateLimiterConfig;
import io.github.resilience4j.ratelimiter.RateLimiter;
import io.github.resilience4j.ratelimiter.RateLimiterConfig;
import io.github.resilience4j.ratelimiter.RequestNotPermitted;
import io.github.resilience4j.ratelimiter.event.RateLimiterEvent;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

import static java.util.Collections.emptyMap;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.within;
import static org.assertj.core.api.BDDAssertions.then;
import static org.awaitility.Awaitility.await;

class TtpiAdaptiveRateLimiterTest {

    private static final long MILLIS = 1_000_000L;
    private static final long SECONDS = 1_000_000_000L;
    private static final Object OK = new Object();
    private static final Object THROTTLE = new Object();

    private final AtomicLong clock = new AtomicLong(42 * SECONDS);

    private AdaptiveRateLimiterConfig.Builder fakeClockConfig(double initialRate) {
        return AdaptiveRateLimiterConfig.custom()
            .initialRate(initialRate)
            .timeoutDuration(Duration.ZERO)
            .throttleResultPredicate(result -> result == THROTTLE)
            .throttleExceptionPredicate(ThrottledException.class::isInstance)
            .successExceptionPredicate(NotFoundException.class::isInstance)
            .ignoreResultPredicate(result -> result instanceof String);
    }

    private TtpiAdaptiveRateLimiter limiter(AdaptiveRateLimiterConfig config) {
        return new TtpiAdaptiveRateLimiter("test", config, emptyMap(), clock::get);
    }

    private void advance(long nanos) {
        clock.addAndGet(nanos);
    }

    /**
     * Every 10 ms takes every available permit and reports each call, throttling one call in
     * {@code throttleEvery} (never if 0).
     */
    private long drive(TtpiAdaptiveRateLimiter limiter, double seconds, int throttleEvery) {
        long calls = 0;
        for (int step = 0; step < Math.round(seconds * 100); step++) {
            advance(10 * MILLIS);
            while (limiter.acquirePermission()) {
                calls++;
                boolean throttled = throttleEvery > 0 && calls % throttleEvery == 0;
                limiter.onResult(throttled ? THROTTLE : OK);
            }
        }
        return calls;
    }

    @Test
    void startsAtInitialRateWithAnEmptyBucket() {
        TtpiAdaptiveRateLimiter limiter = limiter(fakeClockConfig(1000).build());

        then(limiter.getMetrics().getRate()).isCloseTo(1005.0, within(1e-9));
        then(limiter.getMetrics().getCapacityEstimate()).isEqualTo(1000.0);
        then(limiter.acquirePermission()).isFalse();

        advance(995_100L); // one permit at 1005 permits/s takes 995,025 ns
        then(limiter.acquirePermission()).isTrue();
        then(limiter.acquirePermission()).isFalse();
    }

    @Test
    void burstIsATenthOfASecondOfPermits() {
        TtpiAdaptiveRateLimiter limiter = limiter(fakeClockConfig(1000).build());

        advance(10 * SECONDS);

        then(limiter.getMetrics().getRate()).isCloseTo(1005.0, within(1e-9));
        then(limiter.getMetrics().getAvailablePermissions()).isEqualTo(100);
        for (int i = 0; i < 100; i++) {
            then(limiter.acquirePermission()).isTrue();
        }
        then(limiter.acquirePermission()).isFalse();
    }

    @Test
    void burstIsAtLeastOnePermit() {
        TtpiAdaptiveRateLimiter limiter = limiter(fakeClockConfig(1000).maxRate(2).build());

        advance(10 * SECONDS);

        then(limiter.getMetrics().getAvailablePermissions()).isEqualTo(1);
        then(limiter.acquirePermission()).isTrue();
        then(limiter.acquirePermission()).isFalse();
    }

    @Test
    void throttlesLowerTheRate() {
        TtpiAdaptiveRateLimiter limiter = limiter(fakeClockConfig(1000).build());

        drive(limiter, 5, 10);

        then(limiter.getMetrics().getRate()).isLessThan(700.0);
        then(limiter.getMetrics().getLastWindowThrottleRatio()).isGreaterThan(0.05);
    }

    @Test
    void cleanFullyUsedTrafficRaisesTheRate() {
        TtpiAdaptiveRateLimiter limiter = limiter(fakeClockConfig(1000).build());

        drive(limiter, 5, 0);

        then(limiter.getMetrics().getRate()).isGreaterThan(2000.0);
    }

    @Test
    void idleTrafficDoesNotRaiseTheRate() {
        TtpiAdaptiveRateLimiter limiter = limiter(fakeClockConfig(1000).build());

        for (int step = 0; step < 500; step++) {
            advance(10 * MILLIS);
            if (step % 10 == 0 && limiter.acquirePermission()) {
                limiter.onSuccess();
            }
        }

        then(limiter.getMetrics().getRate()).isCloseTo(1005.0, within(1e-9));
    }

    @Test
    void catchingUpLazilyMatchesTickingEveryMillisecond() {
        AtomicLong lazyClock = new AtomicLong(7 * SECONDS);
        AtomicLong eagerClock = new AtomicLong(7 * SECONDS);
        AdaptiveRateLimiterConfig config = fakeClockConfig(800).build();
        TtpiAdaptiveRateLimiter lazy = new TtpiAdaptiveRateLimiter("lazy", config, emptyMap(), lazyClock::get);
        TtpiAdaptiveRateLimiter eager = new TtpiAdaptiveRateLimiter("eager", config, emptyMap(), eagerClock::get);

        long[] gaps = {3 * MILLIS, 7 * MILLIS, 1 * MILLIS, 2 * MILLIS, 11 * MILLIS, 0};
        long calls = 0;
        for (int i = 0; i < 6000; i++) {
            long gap = gaps[i % gaps.length];
            if (i == 3000) {
                gap = 7_345 * MILLIS; // long idle stretch: several empty windows close
            }
            for (long t = 0; t < gap; t += MILLIS) {
                eagerClock.addAndGet(MILLIS);
                eager.getMetrics().getRate();
            }
            lazyClock.addAndGet(gap);
            boolean lazyGot = lazy.acquirePermission();
            boolean eagerGot = eager.acquirePermission();
            assertThat(lazyGot).isEqualTo(eagerGot);
            if (lazyGot) {
                calls++;
                Object result = calls % 40 == 0 ? THROTTLE : OK;
                lazy.onResult(result);
                eager.onResult(result);
            }
        }

        then(lazy.closedWindows()).isEqualTo(eager.closedWindows()).isGreaterThan(100);
        then(lazy.getMetrics().getRate()).isEqualTo(eager.getMetrics().getRate());
        then(lazy.getMetrics().getCapacityEstimate()).isEqualTo(eager.getMetrics().getCapacityEstimate());
        then(lazy.withController(TtpiController::getControlU))
            .isEqualTo(eager.withController(TtpiController::getControlU));
    }

    @Test
    void longIdlePeriodsCloseOneEmptyWindowEveryTwoSeconds() {
        TtpiAdaptiveRateLimiter limiter = limiter(fakeClockConfig(1000).build());

        advance(60 * SECONDS + 5 * MILLIS);

        then(limiter.closedWindows()).isEqualTo(30);
    }

    @Test
    void outcomesAreClassifiedByTheConfiguredPredicates() {
        TtpiAdaptiveRateLimiter limiter = limiter(fakeClockConfig(1000).build());

        limiter.onResult(THROTTLE);                       // throttle
        limiter.onError(new ThrottledException());        // throttle
        limiter.onResult(OK);                             // ok
        limiter.onResult(null);                           // ok
        limiter.onSuccess();                              // ok
        limiter.onError(new NotFoundException());         // ok
        for (int i = 0; i < 10; i++) {
            limiter.onResult("ignored");                  // ignored result
            limiter.onError(new IllegalStateException()); // ignored exception
        }
        advance(100 * MILLIS);

        then(limiter.closedWindows()).isEqualTo(1);
        then(limiter.getMetrics().getLastWindowThrottleRatio()).isEqualTo(2.0 / 6.0);
    }

    @Test
    void decoratorsReportOutcomes() throws Throwable {
        TtpiAdaptiveRateLimiter limiter = limiter(fakeClockConfig(1000)
            .timeoutDuration(Duration.ofSeconds(1)).build());
        advance(SECONDS);

        then(RateLimiter.decorateSupplier(limiter, () -> THROTTLE).get()).isSameAs(THROTTLE);
        CheckedRunnable failing = RateLimiter.decorateCheckedRunnable(limiter, () -> {
            throw new ThrottledException();
        });
        assertThatThrownBy(failing::run).isInstanceOf(ThrottledException.class);
        RateLimiter.decorateRunnable(limiter, () -> { }).run();
        advance(100 * MILLIS);

        then(limiter.getMetrics().getLastWindowThrottleRatio()).isEqualTo(2.0 / 3.0);
    }

    @Test
    void decoratorThrowsRequestNotPermittedWithoutPermit() {
        TtpiAdaptiveRateLimiter limiter = limiter(fakeClockConfig(1000)
            .writableStackTraceEnabled(false).build());
        Supplier<Object> decorated = RateLimiter.decorateSupplier(limiter, () -> OK);

        assertThatThrownBy(decorated::get)
            .isInstanceOf(RequestNotPermitted.class)
            .hasMessage("RateLimiter 'test' does not permit further calls")
            .satisfies(e -> assertThat(e.getStackTrace()).isEmpty());
    }

    @Test
    void maxRateCapsTheRateAndTheControllerDoesNotWindUp() {
        TtpiAdaptiveRateLimiter limiter = limiter(fakeClockConfig(1000).maxRate(300).build());

        then(limiter.getMetrics().getRate()).isEqualTo(300.0);
        drive(limiter, 5, 0);

        then(limiter.getMetrics().getRate()).isEqualTo(300.0);
        then(limiter.getMetrics().getCapacityEstimate()).isEqualTo(1000.0);
    }

    @Test
    void minRateIsAFloor() {
        TtpiAdaptiveRateLimiter limiter = limiter(fakeClockConfig(1000).minRate(900).build());

        drive(limiter, 5, 2);

        then(limiter.withController(TtpiController::getRate)).isLessThan(900.0);
        then(limiter.getMetrics().getRate()).isEqualTo(900.0);
    }

    @Test
    void changeLimitForPeriodSetsTheCap() {
        TtpiAdaptiveRateLimiter limiter = limiter(fakeClockConfig(1000).minRate(10).build());
        then(limiter.getRateLimiterConfig().getLimitForPeriod()).isEqualTo(Integer.MAX_VALUE);
        then(limiter.getRateLimiterConfig().getLimitRefreshPeriod()).isEqualTo(Duration.ofSeconds(1));

        limiter.changeLimitForPeriod(200);

        then(limiter.getMetrics().getRate()).isEqualTo(200.0);
        then(limiter.getAdaptiveRateLimiterConfig().getMaxRate()).isEqualTo(200.0);
        then(limiter.getRateLimiterConfig().getLimitForPeriod()).isEqualTo(200);
        assertThatThrownBy(() -> limiter.changeLimitForPeriod(0))
            .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> limiter.changeLimitForPeriod(5))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessage("MinRate must not be greater than MaxRate");
        then(limiter.getMetrics().getRate()).isEqualTo(200.0);
    }

    @Test
    void changeTimeoutDurationUpdatesBothConfigViews() {
        TtpiAdaptiveRateLimiter limiter = limiter(fakeClockConfig(1000).build());

        limiter.changeTimeoutDuration(Duration.ofMillis(250));

        then(limiter.getAdaptiveRateLimiterConfig().getTimeoutDuration()).isEqualTo(Duration.ofMillis(250));
        then(limiter.getRateLimiterConfig().getTimeoutDuration()).isEqualTo(Duration.ofMillis(250));
    }

    @Test
    void rateChangesSettleAccruedPermitsAtTheOldRate() {
        TtpiAdaptiveRateLimiter limiter = limiter(fakeClockConfig(1000).maxRate(100).build());
        advance(5 * MILLIS); // 0.5 permits at 100/s

        limiter.changeLimitForPeriod(1000);
        then(limiter.acquirePermission()).isFalse();
        advance(600_000L); // 0.6 more permits at 1000/s
        then(limiter.acquirePermission()).isTrue();
    }

    @Test
    void multiPermitRequestsTakeAFullBucketAndLeaveDebt() {
        TtpiAdaptiveRateLimiter limiter = limiter(fakeClockConfig(1000).maxRate(10).build());
        advance(SECONDS);

        then(limiter.acquirePermission(5)).isTrue();
        then(limiter.getMetrics().getAvailablePermissions()).isEqualTo(-4);
        advance(390 * MILLIS);
        then(limiter.acquirePermission()).isFalse();
        advance(120 * MILLIS);
        then(limiter.acquirePermission()).isTrue();
    }

    @Test
    void reservationsQueueOnCredit() {
        TtpiAdaptiveRateLimiter limiter = limiter(fakeClockConfig(1000).maxRate(10)
            .timeoutDuration(Duration.ofMillis(150)).build());

        then(limiter.reservePermission()).isEqualTo(100 * MILLIS);
        then(limiter.reservePermission()).isEqualTo(-1L);
        advance(100 * MILLIS);
        then(limiter.reservePermission()).isEqualTo(100 * MILLIS);
        advance(250 * MILLIS);
        then(limiter.reservePermission()).isZero();
    }

    @Test
    void permitsMustBePositive() {
        TtpiAdaptiveRateLimiter limiter = limiter(fakeClockConfig(1000).build());

        assertThatThrownBy(() -> limiter.acquirePermission(0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> limiter.reservePermission(-1)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void drainPermissionsEmptiesTheBucket() {
        TtpiAdaptiveRateLimiter limiter = limiter(fakeClockConfig(1000).build());
        List<RateLimiterEvent> events = new ArrayList<>();
        limiter.getEventPublisher().onEvent(events::add);
        advance(SECONDS);

        limiter.drainPermissions();

        then(limiter.getMetrics().getAvailablePermissions()).isZero();
        then(limiter.acquirePermission()).isFalse();
        then(events).extracting(RateLimiterEvent::getEventType)
            .containsExactly(RateLimiterEvent.Type.DRAINED, RateLimiterEvent.Type.FAILED_ACQUIRE);
        then(events.get(0).getNumberOfPermits()).isEqualTo(100);
    }

    @Test
    void publishesAcquireEvents() {
        TtpiAdaptiveRateLimiter limiter = limiter(fakeClockConfig(1000).build());
        List<RateLimiterEvent.Type> events = new ArrayList<>();
        limiter.getEventPublisher()
            .onSuccess(event -> events.add(event.getEventType()))
            .onFailure(event -> events.add(event.getEventType()));

        limiter.acquirePermission();
        advance(SECONDS);
        limiter.acquirePermission();

        then(events).containsExactly(RateLimiterEvent.Type.FAILED_ACQUIRE,
            RateLimiterEvent.Type.SUCCESSFUL_ACQUIRE);
    }

    @Test
    void idleLimiterRestartsFromTheInitialRate() {
        TtpiAdaptiveRateLimiter limiter = limiter(fakeClockConfig(1000)
            .idleResetTimeout(Duration.ofMinutes(1)).build());
        drive(limiter, 5, 10);
        then(limiter.getMetrics().getRate()).isLessThan(1000.0);

        advance(Duration.ofMinutes(1).toNanos());

        then(limiter.getMetrics().getRate()).isCloseTo(1005.0, within(1e-9));
        then(limiter.getMetrics().getAvailablePermissions()).isZero();
        then(limiter.closedWindows()).isZero();
    }

    @Test
    void factoryMethodsCreateAdaptiveLimiters() {
        AdaptiveRateLimiter limiter = AdaptiveRateLimiter.ofDefaults("defaults");

        then(limiter).isInstanceOf(TtpiAdaptiveRateLimiter.class);
        then(limiter.getName()).isEqualTo("defaults");
        then(limiter.getTags()).isEmpty();
        then(limiter.getAdaptiveRateLimiterConfig().getInitialRate()).isEqualTo(100.0);
        RateLimiterConfig view = limiter.getRateLimiterConfig();
        then(view.getTimeoutDuration()).isEqualTo(Duration.ofSeconds(5));
        then(limiter.getMetrics().getNumberOfWaitingThreads()).isZero();
    }

    @Test
    void waitsForAPermitWithinTheTimeout() {
        AdaptiveRateLimiter limiter = AdaptiveRateLimiter.of("real", AdaptiveRateLimiterConfig.custom()
            .maxRate(20)
            .timeoutDuration(Duration.ofSeconds(2))
            .build());

        long start = System.nanoTime();
        then(limiter.acquirePermission()).isTrue();
        then(limiter.acquirePermission()).isTrue();
        long elapsed = System.nanoTime() - start;

        then(elapsed).isGreaterThanOrEqualTo(90 * MILLIS);
    }

    @Test
    void failsAfterTheTimeout() {
        AdaptiveRateLimiter limiter = AdaptiveRateLimiter.of("real", AdaptiveRateLimiterConfig.custom()
            .maxRate(1)
            .timeoutDuration(Duration.ofMillis(50))
            .build());

        long start = System.nanoTime();
        then(limiter.acquirePermission()).isFalse();
        long elapsed = System.nanoTime() - start;

        then(elapsed).isGreaterThanOrEqualTo(50 * MILLIS).isLessThan(900 * MILLIS);
        then(limiter.getMetrics().getNumberOfWaitingThreads()).isZero();
    }

    @Test
    void waitersAreServedFirstInFirstOut() throws InterruptedException {
        AdaptiveRateLimiter limiter = AdaptiveRateLimiter.of("real", AdaptiveRateLimiterConfig.custom()
            .maxRate(2)
            .timeoutDuration(Duration.ofSeconds(5))
            .build());
        List<String> order = new CopyOnWriteArrayList<>();
        List<Thread> threads = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            String id = "t" + i;
            Thread thread = new Thread(() -> {
                if (limiter.acquirePermission()) {
                    order.add(id);
                }
            });
            threads.add(thread);
            thread.start();
            int expected = i + 1;
            await().atMost(2, TimeUnit.SECONDS).pollInterval(Duration.ofMillis(2))
                .until(() -> limiter.getMetrics().getNumberOfWaitingThreads() == expected);
        }
        for (Thread thread : threads) {
            thread.join(5000);
        }

        then(order).containsExactly("t0", "t1", "t2");
        then(limiter.getMetrics().getNumberOfWaitingThreads()).isZero();
    }

    @Test
    void interruptedWaiterGivesUpAndKeepsTheInterruptFlag() throws InterruptedException {
        AdaptiveRateLimiter limiter = AdaptiveRateLimiter.of("real", AdaptiveRateLimiterConfig.custom()
            .maxRate(1)
            .timeoutDuration(Duration.ofSeconds(30))
            .build());
        AtomicBoolean result = new AtomicBoolean(true);
        AtomicBoolean interrupted = new AtomicBoolean(false);
        Thread thread = new Thread(() -> {
            result.set(limiter.acquirePermission());
            interrupted.set(Thread.currentThread().isInterrupted());
        });
        thread.start();
        await().atMost(2, TimeUnit.SECONDS)
            .until(() -> limiter.getMetrics().getNumberOfWaitingThreads() == 1);

        thread.interrupt();
        thread.join(2000);

        then(result.get()).isFalse();
        then(interrupted.get()).isTrue();
        then(limiter.getMetrics().getNumberOfWaitingThreads()).isZero();
    }

    @Test
    void raisingTheRateWakesTheHeadWaiter() throws InterruptedException {
        AdaptiveRateLimiter limiter = AdaptiveRateLimiter.of("real", AdaptiveRateLimiterConfig.custom()
            .initialRate(1000)
            .maxRate(1)
            .timeoutDuration(Duration.ofSeconds(30))
            .build());
        AtomicLong acquiredAt = new AtomicLong();
        Thread thread = new Thread(() -> {
            if (limiter.acquirePermission()) {
                acquiredAt.set(System.nanoTime());
            }
        });
        thread.start();
        await().atMost(2, TimeUnit.SECONDS)
            .until(() -> limiter.getMetrics().getNumberOfWaitingThreads() == 1);

        long raisedAt = System.nanoTime();
        limiter.changeLimitForPeriod(1000);
        thread.join(5000);

        then(acquiredAt.get()).isPositive();
        then(acquiredAt.get() - raisedAt).isLessThan(500 * MILLIS);
    }

    private static class ThrottledException extends RuntimeException {
    }

    private static class NotFoundException extends RuntimeException {
    }
}
