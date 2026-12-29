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
package io.github.resilience4j.ratelimiter;

import io.github.resilience4j.ratelimiter.internal.TtpiAdaptiveRateLimiter;

import java.time.Duration;
import java.util.Map;
import java.util.function.Supplier;

import static java.util.Collections.emptyMap;

/**
 * A {@link RateLimiter} that finds its rate from the server's throttle signals instead of using a
 * fixed limit.
 * <p>
 * It uses TTPI (Throttle-Tracking PI): a per-limiter controller estimates the server's capacity
 * from the goodput it observes and runs a leaky PI loop on the share of throttled calls, holding
 * it near {@link AdaptiveRateLimiterConfig#getTargetThrottleRatio()}. It lowers the rate when the
 * server throttles and probes upward while calls go through and the rate is actually used.
 * Permits are handed out by a token bucket at the controller's rate (burst of
 * {@code max(rate * 0.1 s, 1)} permits, first-in first-out among waiting threads).
 * <p>
 * The limiter learns only from feedback. The decorators of {@link RateLimiter} report it through
 * {@link #onResult(Object)}, {@link #onSuccess()} and {@link #onError(Throwable)}; code that calls
 * {@link #acquirePermission()} directly must call one of them after each call. How results and
 * exceptions are classified is set in {@link AdaptiveRateLimiterConfig}.
 * <p>
 * All callers of one server-side limit in a process should share one instance. Independent
 * adaptive limiters on the same server-side limit each probe for capacity and together overshoot
 * the target throttle ratio.
 * <p>
 * The controller is advanced from the calling threads; there is no background thread. Time is
 * divided into 10 ms ticks, and ticks that passed while the limiter was not called are replayed
 * on the next call, so the result is the same as with a ticker that never stalls.
 */
public interface AdaptiveRateLimiter extends RateLimiter {

    /**
     * Creates an AdaptiveRateLimiter with a custom configuration.
     *
     * @param name   the name of the AdaptiveRateLimiter
     * @param config a custom AdaptiveRateLimiter configuration
     * @return The {@link AdaptiveRateLimiter}
     */
    static AdaptiveRateLimiter of(String name, AdaptiveRateLimiterConfig config) {
        return of(name, config, emptyMap());
    }

    /**
     * Creates an AdaptiveRateLimiter with a custom configuration.
     *
     * @param name   the name of the AdaptiveRateLimiter
     * @param config a custom AdaptiveRateLimiter configuration
     * @param tags   tags to assign to the AdaptiveRateLimiter
     * @return The {@link AdaptiveRateLimiter}
     */
    static AdaptiveRateLimiter of(String name, AdaptiveRateLimiterConfig config,
                                  Map<String, String> tags) {
        return new TtpiAdaptiveRateLimiter(name, config, tags);
    }

    /**
     * Creates an AdaptiveRateLimiter with a custom configuration.
     *
     * @param name             the name of the AdaptiveRateLimiter
     * @param config           a custom AdaptiveRateLimiter configuration
     * @param nanoTimeSupplier specify an other source than System.nanoTime(), useful for testing
     * @return The {@link AdaptiveRateLimiter}
     */
    static AdaptiveRateLimiter of(String name, AdaptiveRateLimiterConfig config,
                                  Supplier<Long> nanoTimeSupplier) {
        return of(name, config, emptyMap(), nanoTimeSupplier);
    }

    /**
     * Creates an AdaptiveRateLimiter with a custom configuration.
     *
     * @param name             the name of the AdaptiveRateLimiter
     * @param config           a custom AdaptiveRateLimiter configuration
     * @param tags             tags to assign to the AdaptiveRateLimiter
     * @param nanoTimeSupplier specify an other source than System.nanoTime(), useful for testing
     * @return The {@link AdaptiveRateLimiter}
     */
    static AdaptiveRateLimiter of(String name, AdaptiveRateLimiterConfig config,
                                  Map<String, String> tags, Supplier<Long> nanoTimeSupplier) {
        return new TtpiAdaptiveRateLimiter(name, config, tags, nanoTimeSupplier);
    }

    /**
     * Creates an AdaptiveRateLimiter with the default configuration.
     *
     * @param name the name of the AdaptiveRateLimiter
     * @return The {@link AdaptiveRateLimiter}
     */
    static AdaptiveRateLimiter ofDefaults(String name) {
        return of(name, AdaptiveRateLimiterConfig.ofDefaults());
    }

    /**
     * Get the AdaptiveRateLimiterConfig of this limiter.
     *
     * @return the current AdaptiveRateLimiterConfig
     */
    AdaptiveRateLimiterConfig getAdaptiveRateLimiterConfig();

    /**
     * Returns a {@link RateLimiterConfig} view of this limiter for code that only knows
     * {@link RateLimiter}: the timeout duration, a refresh period of one second, and a limit for
     * period equal to the rate cap rounded up ({@link Integer#MAX_VALUE} without a cap).
     *
     * @return a RateLimiterConfig view of the current configuration
     */
    @Override
    RateLimiterConfig getRateLimiterConfig();

    /**
     * Sets the rate cap to {@code limitForPeriod} permits per second, which is what the
     * one-second refresh period of {@link #getRateLimiterConfig()} means. The cap applies at
     * once to new and waiting calls; the learned state is kept.
     *
     * @param limitForPeriod the new cap in permits per second
     * @throws IllegalArgumentException if it is lower than 1 or than the configured minimum rate
     */
    @Override
    void changeLimitForPeriod(int limitForPeriod);

    /**
     * Changes the maximum time new calls wait for permission. Calls that are already waiting
     * keep their deadline.
     *
     * @param timeoutDuration new timeout duration
     */
    @Override
    void changeTimeoutDuration(Duration timeoutDuration);

    /**
     * Get the Metrics of this AdaptiveRateLimiter.
     *
     * @return the Metrics of this AdaptiveRateLimiter
     */
    @Override
    AdaptiveMetrics getMetrics();

    /**
     * Metrics of an {@link AdaptiveRateLimiter}.
     */
    interface AdaptiveMetrics extends Metrics {

        /**
         * Returns the rate permits are currently handed out at, in permits per second.
         *
         * @return the rate permits are currently handed out at, in permits per second
         */
        double getRate();

        /**
         * Returns the controller's current estimate of the server's capacity, in permits per
         * second.
         *
         * @return the controller's current estimate of the server's capacity, in permits per second
         */
        double getCapacityEstimate();

        /**
         * Returns the share of throttled calls in the controller's last decision window.
         *
         * @return the share of throttled calls in the controller's last decision window
         */
        double getLastWindowThrottleRatio();
    }
}
