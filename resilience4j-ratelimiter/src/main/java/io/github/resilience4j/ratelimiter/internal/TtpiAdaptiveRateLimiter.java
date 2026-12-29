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

import io.github.resilience4j.ratelimiter.AdaptiveRateLimiter;
import io.github.resilience4j.ratelimiter.AdaptiveRateLimiterConfig;
import io.github.resilience4j.ratelimiter.RateLimiterConfig;
import io.github.resilience4j.ratelimiter.event.RateLimiterOnDrainedEvent;
import io.github.resilience4j.ratelimiter.event.RateLimiterOnFailureEvent;
import io.github.resilience4j.ratelimiter.event.RateLimiterOnSuccessEvent;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Map;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Function;
import java.util.function.Supplier;

import static java.util.Collections.emptyMap;
import static java.util.Objects.requireNonNull;

/**
 * {@link AdaptiveRateLimiter} driven by the TTPI controller ({@link TtpiController}) and a token
 * bucket pacer.
 * <p>
 * <b>Ticks.</b> The controller is ticked on a fixed 10 ms grid measured from the limiter's
 * creation. There is no background thread: every call first replays the ticks that fell due since
 * the previous call, then records its own event. Outcomes and dispatched permits recorded between
 * two grid points are handed to the controller at the next grid point, which is what a ticker
 * that never stalls would do. Idle stretches are skipped in one step up to the next tick that can
 * close a decision window, so catching up costs one window update per elapsed window, not one
 * step per 10 ms.
 * <p>
 * <b>Pacer.</b> Permits accrue continuously at the current rate up to a burst of
 * {@code max(rate * 0.1 s, 1)}. The bucket starts empty. When a tick changes the rate, the
 * permits accrued up to that tick are settled at the old rate first. Blocked callers wait in
 * first-in first-out order; only the head of the queue waits for its permit time, and a rate
 * increase wakes it early. A request for {@code n > 1} permits waits until
 * {@code min(n, burst)} permits are available and then takes all {@code n}, leaving the bucket in
 * debt, so large requests cannot starve. {@link #reservePermission(int)} takes permits on credit
 * the same way and is not ordered with blocked callers.
 * <p>
 * <b>Bounds.</b> The configured minimum and maximum rate clamp the pacer's rate, not the
 * controller. While the cap holds the rate down the controller measures a rate that is not fully
 * used and stops probing upward, so it does not wind up.
 * <p>
 * All state is guarded by one lock.
 */
public class TtpiAdaptiveRateLimiter implements AdaptiveRateLimiter {

    /** Controller tick interval. */
    static final long TICK_NANOS = 10_000_000L;

    private static final long NANOS_PER_SECOND = 1_000_000_000L;
    private static final long MIN_POLL_WAIT_NANOS = 100_000L;
    private static final Duration ONE_SECOND = Duration.ofSeconds(1);

    private final String name;
    private final Map<String, String> tags;
    private final Supplier<Long> nanoTimeSupplier;
    private final RateLimiterEventProcessor eventProcessor;
    private final ReentrantLock lock = new ReentrantLock();
    private final ArrayDeque<Waiter> queue = new ArrayDeque<>();
    private final AdaptiveMetrics metrics = new TtpiMetrics();

    private volatile AdaptiveRateLimiterConfig config;
    private volatile RateLimiterConfig rateLimiterConfig;
    private volatile int waitingThreads;

    // Guarded by lock. Times are relative to epochNanos.
    private TtpiController controller;
    private long epochNanos;
    private long lastNanos;
    private long lastUsedNanos;
    private long tickIndex;
    private long pendingOk;
    private long pendingThrottle;
    private long pendingSent;
    private long closedWindows;
    private double tokens;
    private double lastSec;
    private double pacerRate;

    public TtpiAdaptiveRateLimiter(String name, AdaptiveRateLimiterConfig config) {
        this(name, config, emptyMap());
    }

    public TtpiAdaptiveRateLimiter(String name, AdaptiveRateLimiterConfig config,
                                   Map<String, String> tags) {
        this(name, config, tags, System::nanoTime);
    }

    public TtpiAdaptiveRateLimiter(String name, AdaptiveRateLimiterConfig config,
                                   Map<String, String> tags, Supplier<Long> nanoTimeSupplier) {
        this.name = requireNonNull(name, "Name must not be null");
        this.config = requireNonNull(config, "Config must not be null");
        this.tags = requireNonNull(tags, "Tags must not be null");
        this.nanoTimeSupplier = requireNonNull(nanoTimeSupplier, "NanoTimeSupplier must not be null");
        this.rateLimiterConfig = toRateLimiterConfig(config);
        this.eventProcessor = new RateLimiterEventProcessor();
        reset(nanoTimeSupplier.get());
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public boolean acquirePermission(int permits) {
        checkPermits(permits);
        long timeoutNanos = config.getTimeoutDuration().toNanos();
        boolean acquired = false;
        lock.lock();
        try {
            long now = nowLocked();
            lastUsedNanos = now;
            if (queue.isEmpty() && tryTakeLocked(now, permits) == 0) {
                acquired = true;
            } else if (timeoutNanos > 0) {
                acquired = awaitLocked(now, permits, timeoutNanos);
            }
        } finally {
            lock.unlock();
        }
        publishAcquisitionEvent(acquired, permits);
        return acquired;
    }

    /**
     * {@inheritDoc}
     * <p>
     * The permits are taken on credit at once, so they count as dispatched when reserved.
     */
    @Override
    public long reservePermission(int permits) {
        checkPermits(permits);
        long timeoutNanos = config.getTimeoutDuration().toNanos();
        long nanosToWait;
        lock.lock();
        try {
            long now = nowLocked();
            lastUsedNanos = now;
            settleLocked(secondsOf(now));
            double need = Math.min(permits, burstOf(pacerRate));
            nanosToWait = tokens >= need ? 0L : nanosFor(need - tokens, pacerRate);
            if (nanosToWait <= timeoutNanos) {
                takeLocked(permits);
            } else {
                nanosToWait = -1L;
            }
        } finally {
            lock.unlock();
        }
        publishAcquisitionEvent(nanosToWait >= 0, permits);
        return nanosToWait;
    }

    /**
     * Drops the permits banked in the bucket. Permits owed by earlier multi-permit requests or
     * reservations stay owed.
     */
    @Override
    public void drainPermissions() {
        int drained;
        lock.lock();
        try {
            long now = nowLocked();
            settleLocked(secondsOf(now));
            drained = (int) Math.max(0.0, Math.floor(tokens));
            tokens = Math.min(tokens, 0.0);
        } finally {
            lock.unlock();
        }
        if (eventProcessor.hasConsumers()) {
            eventProcessor.consumeEvent(new RateLimiterOnDrainedEvent(name, drained));
        }
    }

    /**
     * Records a call that reached the server and was not throttled.
     */
    @Override
    public void onSuccess() {
        record(Outcome.OK);
    }

    /**
     * Records a call that returned {@code result}, classified with the throttle and ignore
     * result predicates of the configuration.
     *
     * @param result The result of the protected function
     */
    @Override
    public void onResult(Object result) {
        AdaptiveRateLimiterConfig current = config;
        if (current.getThrottleResultPredicate().test(result)) {
            record(Outcome.THROTTLE);
        } else if (current.getIgnoreResultPredicate().test(result)) {
            record(Outcome.IGNORED);
        } else {
            record(Outcome.OK);
        }
    }

    /**
     * Records a call that failed with {@code throwable}, classified with the throttle and success
     * exception predicates of the configuration. Other exceptions are ignored.
     *
     * @param throwable The throwable which must be recorded
     */
    @Override
    public void onError(Throwable throwable) {
        AdaptiveRateLimiterConfig current = config;
        if (current.getThrottleExceptionPredicate().test(throwable)) {
            record(Outcome.THROTTLE);
        } else if (current.getSuccessExceptionPredicate().test(throwable)) {
            record(Outcome.OK);
        } else {
            record(Outcome.IGNORED);
        }
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public void changeTimeoutDuration(Duration timeoutDuration) {
        lock.lock();
        try {
            updateConfigLocked(AdaptiveRateLimiterConfig.from(config)
                .timeoutDuration(timeoutDuration)
                .build());
        } finally {
            lock.unlock();
        }
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public void changeLimitForPeriod(int limitForPeriod) {
        if (limitForPeriod < 1) {
            throw new IllegalArgumentException("LimitForPeriod should be greater than 0");
        }
        lock.lock();
        try {
            AdaptiveRateLimiterConfig newConfig = AdaptiveRateLimiterConfig.from(config)
                .maxRate(limitForPeriod)
                .build();
            long now = nowLocked();
            updateConfigLocked(newConfig);
            applyRateLocked(secondsOf(now));
        } finally {
            lock.unlock();
        }
    }

    @Override
    public String getName() {
        return name;
    }

    @Override
    public AdaptiveRateLimiterConfig getAdaptiveRateLimiterConfig() {
        return config;
    }

    @Override
    public RateLimiterConfig getRateLimiterConfig() {
        return rateLimiterConfig;
    }

    @Override
    public Map<String, String> getTags() {
        return tags;
    }

    @Override
    public AdaptiveMetrics getMetrics() {
        return metrics;
    }

    @Override
    public EventPublisher getEventPublisher() {
        return eventProcessor;
    }

    @Override
    public String toString() {
        return "TtpiAdaptiveRateLimiter{" +
            "name='" + name + '\'' +
            ", config=" + config +
            "}";
    }

    /** Number of decision windows closed since the last reset. For tests. */
    long closedWindows() {
        lock.lock();
        try {
            nowLocked();
            return closedWindows;
        } finally {
            lock.unlock();
        }
    }

    /** Runs {@code action} on the controller after catching up. For tests. */
    <T> T withController(Function<TtpiController, T> action) {
        lock.lock();
        try {
            nowLocked();
            return action.apply(controller);
        } finally {
            lock.unlock();
        }
    }

    private static void checkPermits(int permits) {
        if (permits < 1) {
            throw new IllegalArgumentException("Permits should be greater than 0");
        }
    }

    private void record(Outcome outcome) {
        lock.lock();
        try {
            long now = nowLocked();
            lastUsedNanos = now;
            if (outcome == Outcome.OK) {
                pendingOk++;
            } else if (outcome == Outcome.THROTTLE) {
                pendingThrottle++;
            }
        } finally {
            lock.unlock();
        }
    }

    /**
     * Reads the clock, resets the state after a long idle period, and replays the ticks that fell
     * due. Returns the time in nanoseconds since the current epoch.
     */
    private long nowLocked() {
        long raw = nanoTimeSupplier.get();
        long now = Math.max(raw - epochNanos, lastNanos);
        if (queue.isEmpty() && now - lastUsedNanos >= config.getIdleResetTimeout().toNanos()) {
            reset(raw);
            return 0L;
        }
        lastNanos = now;
        advanceLocked(now);
        return now;
    }

    private void reset(long rawNanos) {
        AdaptiveRateLimiterConfig current = config;
        epochNanos = rawNanos;
        lastNanos = 0L;
        lastUsedNanos = 0L;
        tickIndex = 0L;
        pendingOk = 0L;
        pendingThrottle = 0L;
        pendingSent = 0L;
        closedWindows = 0L;
        controller = new TtpiController(current.getInitialRate(), current.getTargetThrottleRatio(),
            current.getAggressiveness(), 0.0);
        tokens = 0.0;
        lastSec = 0.0;
        pacerRate = boundedRate(controller.getRate(), current);
    }

    private void advanceLocked(long nowNanos) {
        long target = nowNanos / TICK_NANOS;
        while (tickIndex < target) {
            long next = tickIndex + 1;
            if (pendingOk != 0 || pendingThrottle != 0 || pendingSent != 0) {
                controller.addSamples(pendingOk, pendingThrottle, pendingSent);
                pendingOk = 0L;
                pendingThrottle = 0L;
                pendingSent = 0L;
                runTickLocked(next);
                continue;
            }
            // Ticks without new samples change nothing until one closes the window, and the
            // closing condition is monotonic in time, so binary search for that tick.
            if (!controller.closesAt(tickSeconds(target))) {
                controller.skipIdleTicksTo(tickSeconds(target));
                tickIndex = target;
                return;
            }
            long lo = next;
            long hi = target;
            while (lo < hi) {
                long mid = lo + (hi - lo) / 2;
                if (controller.closesAt(tickSeconds(mid))) {
                    hi = mid;
                } else {
                    lo = mid + 1;
                }
            }
            if (lo > next) {
                controller.skipIdleTicksTo(tickSeconds(lo - 1));
            }
            runTickLocked(lo);
        }
    }

    private void runTickLocked(long index) {
        tickIndex = index;
        double nowSec = tickSeconds(index);
        if (controller.tick(nowSec)) {
            closedWindows++;
            applyRateLocked(nowSec);
        }
    }

    /**
     * Applies the controller's rate within the configured bounds to the pacer at {@code nowSec},
     * settling the permits accrued so far at the old rate.
     */
    private void applyRateLocked(double nowSec) {
        double newRate = boundedRate(controller.getRate(), config);
        double oldRate = pacerRate;
        if (newRate == oldRate) {
            return;
        }
        if (nowSec > lastSec) {
            tokens = Math.min(tokens + (nowSec - lastSec) * oldRate, burstOf(oldRate));
            lastSec = nowSec;
        }
        pacerRate = newRate;
        if (newRate > oldRate) {
            Waiter head = queue.peekFirst();
            if (head != null) {
                head.condition.signal();
            }
        }
    }

    private static double boundedRate(double controllerRate, AdaptiveRateLimiterConfig config) {
        double rate = Math.max(TtpiController.MIN_R, controllerRate);
        if (Double.isNaN(rate) || Double.isInfinite(rate)) {
            rate = TtpiController.MIN_R;
        }
        return Math.min(config.getMaxRate(), Math.max(config.getMinRate(), rate));
    }

    private static double burstOf(double rate) {
        return Math.max(rate * TtpiController.BURST_S, 1.0);
    }

    private void settleLocked(double nowSec) {
        double at = Math.max(nowSec, lastSec);
        tokens = Math.min(tokens + (at - lastSec) * pacerRate, burstOf(pacerRate));
        lastSec = at;
    }

    private void takeLocked(int permits) {
        tokens -= permits;
        pendingSent += permits;
    }

    /**
     * Takes {@code permits} if available.
     *
     * @return 0 if the permits were taken, otherwise the nanoseconds until they should be
     */
    private long tryTakeLocked(long nowNanos, int permits) {
        settleLocked(secondsOf(nowNanos));
        double need = Math.min(permits, burstOf(pacerRate));
        if (tokens >= need) {
            takeLocked(permits);
            return 0L;
        }
        return Math.max(MIN_POLL_WAIT_NANOS, nanosFor(need - tokens, pacerRate));
    }

    private boolean awaitLocked(long now, int permits, long timeoutNanos) {
        Waiter waiter = new Waiter(lock.newCondition());
        queue.addLast(waiter);
        waitingThreads = queue.size();
        long deadline = now + Math.min(timeoutNanos, Long.MAX_VALUE - now);
        try {
            while (true) {
                long waitNanos = Long.MAX_VALUE;
                if (queue.peekFirst() == waiter) {
                    long untilPermit = tryTakeLocked(now, permits);
                    if (untilPermit == 0) {
                        lastUsedNanos = now;
                        return true;
                    }
                    waitNanos = untilPermit;
                }
                long remaining = deadline - now;
                if (remaining <= 0) {
                    return false;
                }
                try {
                    waiter.condition.awaitNanos(Math.min(waitNanos, remaining));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return false;
                }
                now = nowLocked();
            }
        } finally {
            boolean wasHead = queue.peekFirst() == waiter;
            queue.remove(waiter);
            waitingThreads = queue.size();
            if (wasHead) {
                Waiter next = queue.peekFirst();
                if (next != null) {
                    next.condition.signal();
                }
            }
        }
    }

    private void updateConfigLocked(AdaptiveRateLimiterConfig newConfig) {
        config = newConfig;
        rateLimiterConfig = toRateLimiterConfig(newConfig);
    }

    private static RateLimiterConfig toRateLimiterConfig(AdaptiveRateLimiterConfig config) {
        double maxRate = config.getMaxRate();
        int limitForPeriod = Double.isInfinite(maxRate)
            ? Integer.MAX_VALUE
            : (int) Math.min(Integer.MAX_VALUE, Math.max(1.0, Math.ceil(maxRate)));
        return RateLimiterConfig.custom()
            .timeoutDuration(config.getTimeoutDuration())
            .limitRefreshPeriod(ONE_SECOND)
            .limitForPeriod(limitForPeriod)
            .writableStackTraceEnabled(config.isWritableStackTraceEnabled())
            .build();
    }

    private static long nanosFor(double permits, double rate) {
        double nanos = Math.ceil(permits / rate * NANOS_PER_SECOND);
        return nanos >= Long.MAX_VALUE ? Long.MAX_VALUE : (long) nanos;
    }

    private static double tickSeconds(long index) {
        return secondsOf(index * TICK_NANOS);
    }

    /** Converts nanoseconds to seconds the same way as Go's {@code time.Duration.Seconds}. */
    static double secondsOf(long nanos) {
        long sec = nanos / NANOS_PER_SECOND;
        long nsec = nanos % NANOS_PER_SECOND;
        return (double) sec + (double) nsec / 1e9;
    }

    private void publishAcquisitionEvent(boolean permissionAcquired, int permits) {
        if (!eventProcessor.hasConsumers()) {
            return;
        }
        if (permissionAcquired) {
            eventProcessor.consumeEvent(new RateLimiterOnSuccessEvent(name, permits));
            return;
        }
        eventProcessor.consumeEvent(new RateLimiterOnFailureEvent(name, permits));
    }

    private enum Outcome {
        OK, THROTTLE, IGNORED
    }

    private static final class Waiter {

        private final Condition condition;

        private Waiter(Condition condition) {
            this.condition = condition;
        }
    }

    private final class TtpiMetrics implements AdaptiveMetrics {

        @Override
        public int getNumberOfWaitingThreads() {
            return waitingThreads;
        }

        /**
         * Returns the whole permits in the bucket now. Negative while permits are owed.
         */
        @Override
        public int getAvailablePermissions() {
            lock.lock();
            try {
                long now = nowLocked();
                settleLocked(secondsOf(now));
                return (int) Math.max(Integer.MIN_VALUE, Math.floor(tokens));
            } finally {
                lock.unlock();
            }
        }

        @Override
        public double getRate() {
            lock.lock();
            try {
                nowLocked();
                return pacerRate;
            } finally {
                lock.unlock();
            }
        }

        @Override
        public double getCapacityEstimate() {
            lock.lock();
            try {
                nowLocked();
                return controller.getCapacity();
            } finally {
                lock.unlock();
            }
        }

        @Override
        public double getLastWindowThrottleRatio() {
            lock.lock();
            try {
                nowLocked();
                return controller.getLastWindowRatio();
            } finally {
                lock.unlock();
            }
        }
    }
}
