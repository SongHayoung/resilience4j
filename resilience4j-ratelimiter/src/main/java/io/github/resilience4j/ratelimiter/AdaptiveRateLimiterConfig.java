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

import java.time.Duration;
import java.util.function.Predicate;

import static java.util.Objects.requireNonNull;

/**
 * Configuration of an {@link AdaptiveRateLimiter}.
 * <p>
 * An adaptive rate limiter does not take a fixed limit. It starts at {@link #getInitialRate()} and
 * moves its rate from the throttle signals the protected server sends back, holding the share of
 * throttled calls near {@link #getTargetThrottleRatio()}. The outcome of each call is classified
 * as follows:
 * <ul>
 * <li><b>throttle</b>: a result matching {@link #getThrottleResultPredicate()} or an exception
 * matching {@link #getThrottleExceptionPredicate()} (for example HTTP 429, or HTTP 503 with a
 * slow-down code).</li>
 * <li><b>success</b>: the call reached the server and was not throttled. This is every result not
 * classified as throttle or ignored, every {@link RateLimiter#onSuccess()}, and every exception
 * matching {@link #getSuccessExceptionPredicate()} (for example a client error such as HTTP 404
 * that a client library reports as an exception).</li>
 * <li><b>ignored</b>: a result matching {@link #getIgnoreResultPredicate()} and every other
 * exception. Transport errors and server errors that are not throttles say nothing about the
 * server's rate limit, so they are not fed to the controller.</li>
 * </ul>
 */
public class AdaptiveRateLimiterConfig {

    /** Default target throttle ratio (0.5%). */
    public static final double DEFAULT_TARGET_THROTTLE_RATIO = 0.005;
    /** Smallest allowed target throttle ratio. */
    public static final double MIN_TARGET_THROTTLE_RATIO = 0.004;
    /** Largest allowed target throttle ratio. */
    public static final double MAX_TARGET_THROTTLE_RATIO = 0.010;
    /** Default aggressiveness. */
    public static final double DEFAULT_AGGRESSIVENESS = 1.0;
    /** Smallest allowed aggressiveness. */
    public static final double MIN_AGGRESSIVENESS = 0.85;
    /** Largest allowed aggressiveness. */
    public static final double MAX_AGGRESSIVENESS = 1.15;
    /** Default initial rate in permits per second. */
    public static final double DEFAULT_INITIAL_RATE = 100.0;
    /** Default minimum rate in permits per second. */
    public static final double DEFAULT_MIN_RATE = 1.0;

    private static final String TIMEOUT_DURATION_MUST_NOT_BE_NULL = "TimeoutDuration must not be null";
    private static final String IDLE_RESET_TIMEOUT_MUST_NOT_BE_NULL = "IdleResetTimeout must not be null";
    private static final Duration DEFAULT_TIMEOUT_DURATION = Duration.ofSeconds(5);
    private static final Duration DEFAULT_IDLE_RESET_TIMEOUT = Duration.ofMinutes(15);

    private final Duration timeoutDuration;
    private final double initialRate;
    private final double minRate;
    private final double maxRate;
    private final double targetThrottleRatio;
    private final double aggressiveness;
    private final Duration idleResetTimeout;
    private final Predicate<Object> throttleResultPredicate;
    private final Predicate<Throwable> throttleExceptionPredicate;
    private final Predicate<Object> ignoreResultPredicate;
    private final Predicate<Throwable> successExceptionPredicate;
    private final boolean writableStackTraceEnabled;

    private AdaptiveRateLimiterConfig(Builder builder) {
        this.timeoutDuration = builder.timeoutDuration;
        this.initialRate = builder.initialRate;
        this.minRate = builder.minRate;
        this.maxRate = builder.maxRate;
        this.targetThrottleRatio = builder.targetThrottleRatio;
        this.aggressiveness = builder.aggressiveness;
        this.idleResetTimeout = builder.idleResetTimeout;
        this.throttleResultPredicate = builder.throttleResultPredicate;
        this.throttleExceptionPredicate = builder.throttleExceptionPredicate;
        this.ignoreResultPredicate = builder.ignoreResultPredicate;
        this.successExceptionPredicate = builder.successExceptionPredicate;
        this.writableStackTraceEnabled = builder.writableStackTraceEnabled;
    }

    /**
     * Returns a builder to create a custom AdaptiveRateLimiterConfig.
     *
     * @return a {@link AdaptiveRateLimiterConfig.Builder}
     */
    public static Builder custom() {
        return new Builder();
    }

    /**
     * Returns a builder to create a custom AdaptiveRateLimiterConfig using the specified config as
     * prototype.
     *
     * @param prototype A {@link AdaptiveRateLimiterConfig} prototype.
     * @return a {@link AdaptiveRateLimiterConfig.Builder}
     */
    public static Builder from(AdaptiveRateLimiterConfig prototype) {
        return new Builder(prototype);
    }

    /**
     * Creates a default AdaptiveRateLimiter configuration.
     *
     * @return a default AdaptiveRateLimiter configuration.
     */
    public static AdaptiveRateLimiterConfig ofDefaults() {
        return new Builder().build();
    }

    /**
     * Returns the maximum time a call waits for permission.
     *
     * @return the maximum time a call waits for permission
     */
    public Duration getTimeoutDuration() {
        return timeoutDuration;
    }

    /**
     * Returns the initial capacity estimate in permits per second.
     *
     * @return the initial capacity estimate in permits per second
     */
    public double getInitialRate() {
        return initialRate;
    }

    /**
     * Returns the lowest rate the limiter hands out permits at, in permits per second.
     *
     * @return the lowest rate the limiter hands out permits at, in permits per second
     */
    public double getMinRate() {
        return minRate;
    }

    /**
     * Returns the highest rate the limiter hands out permits at, in permits per second, or {@link
     * Double#POSITIVE_INFINITY} if there is no cap.
     *
     * @return the highest rate the limiter hands out permits at, in permits per second, or {@link
     * Double#POSITIVE_INFINITY} if there is no cap
     */
    public double getMaxRate() {
        return maxRate;
    }

    /**
     * Returns the share of throttled calls the controller aims for.
     *
     * @return the share of throttled calls the controller aims for
     */
    public double getTargetThrottleRatio() {
        return targetThrottleRatio;
    }

    /**
     * Returns the multiplier on the controller's probe slopes.
     *
     * @return the multiplier on the controller's probe slopes
     */
    public double getAggressiveness() {
        return aggressiveness;
    }

    /**
     * Returns the idle time after which the limiter forgets what it learned and restarts from the
     * initial rate.
     *
     * @return the idle time after which the limiter forgets what it learned and restarts from the
     * initial rate
     */
    public Duration getIdleResetTimeout() {
        return idleResetTimeout;
    }

    /**
     * Returns the predicate that marks a result as a throttle.
     *
     * @return the predicate that marks a result as a throttle
     */
    public Predicate<Object> getThrottleResultPredicate() {
        return throttleResultPredicate;
    }

    /**
     * Returns the predicate that marks an exception as a throttle.
     *
     * @return the predicate that marks an exception as a throttle
     */
    public Predicate<Throwable> getThrottleExceptionPredicate() {
        return throttleExceptionPredicate;
    }

    /**
     * Returns the predicate that marks a result as ignored.
     *
     * @return the predicate that marks a result as ignored
     */
    public Predicate<Object> getIgnoreResultPredicate() {
        return ignoreResultPredicate;
    }

    /**
     * Returns the predicate that marks an exception as a success.
     *
     * @return the predicate that marks an exception as a success
     */
    public Predicate<Throwable> getSuccessExceptionPredicate() {
        return successExceptionPredicate;
    }

    /**
     * Returns whether {@link RequestNotPermitted} has a writable stack trace.
     *
     * @return whether {@link RequestNotPermitted} has a writable stack trace
     */
    public boolean isWritableStackTraceEnabled() {
        return writableStackTraceEnabled;
    }

    @Override
    public String toString() {
        return "AdaptiveRateLimiterConfig{" +
            "timeoutDuration=" + timeoutDuration +
            ", initialRate=" + initialRate +
            ", minRate=" + minRate +
            ", maxRate=" + maxRate +
            ", targetThrottleRatio=" + targetThrottleRatio +
            ", aggressiveness=" + aggressiveness +
            ", idleResetTimeout=" + idleResetTimeout +
            ", writableStackTraceEnabled=" + writableStackTraceEnabled +
            "}";
    }

    private static double checkPositiveRate(double rate, String name) {
        if (Double.isNaN(rate) || rate <= 0) {
            throw new IllegalArgumentException(name + " must be greater than 0");
        }
        return rate;
    }

    private static double checkFinite(double value, String name) {
        if (Double.isNaN(value) || Double.isInfinite(value)) {
            throw new IllegalArgumentException(name + " must be finite");
        }
        return value;
    }

    private static Duration checkDuration(Duration duration, String nullMessage, String name) {
        requireNonNull(duration, nullMessage);
        if (duration.isNegative()) {
            throw new IllegalArgumentException(name + " must not be negative");
        }
        try {
            return Duration.ofNanos(duration.toNanos()); // make sure there is no long overflow
        } catch (ArithmeticException e) {
            throw new IllegalArgumentException(name + " too large", e);
        }
    }

    public static class Builder {

        private Duration timeoutDuration = DEFAULT_TIMEOUT_DURATION;
        private double initialRate = DEFAULT_INITIAL_RATE;
        private double minRate = DEFAULT_MIN_RATE;
        private double maxRate = Double.POSITIVE_INFINITY;
        private double targetThrottleRatio = DEFAULT_TARGET_THROTTLE_RATIO;
        private double aggressiveness = DEFAULT_AGGRESSIVENESS;
        private Duration idleResetTimeout = DEFAULT_IDLE_RESET_TIMEOUT;
        private Predicate<Object> throttleResultPredicate = result -> false;
        private Predicate<Throwable> throttleExceptionPredicate = throwable -> false;
        private Predicate<Object> ignoreResultPredicate = result -> false;
        private Predicate<Throwable> successExceptionPredicate = throwable -> false;
        private boolean writableStackTraceEnabled = true;

        public Builder() {
        }

        public Builder(AdaptiveRateLimiterConfig prototype) {
            this.timeoutDuration = prototype.timeoutDuration;
            this.initialRate = prototype.initialRate;
            this.minRate = prototype.minRate;
            this.maxRate = prototype.maxRate;
            this.targetThrottleRatio = prototype.targetThrottleRatio;
            this.aggressiveness = prototype.aggressiveness;
            this.idleResetTimeout = prototype.idleResetTimeout;
            this.throttleResultPredicate = prototype.throttleResultPredicate;
            this.throttleExceptionPredicate = prototype.throttleExceptionPredicate;
            this.ignoreResultPredicate = prototype.ignoreResultPredicate;
            this.successExceptionPredicate = prototype.successExceptionPredicate;
            this.writableStackTraceEnabled = prototype.writableStackTraceEnabled;
        }

        /**
         * Builds an AdaptiveRateLimiterConfig.
         *
         * @return the AdaptiveRateLimiterConfig
         * @throws IllegalArgumentException if the minimum rate is greater than the maximum rate
         */
        public AdaptiveRateLimiterConfig build() {
            if (minRate > maxRate) {
                throw new IllegalArgumentException("MinRate must not be greater than MaxRate");
            }
            return new AdaptiveRateLimiterConfig(this);
        }

        /**
         * Configures the maximum time a call waits for permission. Default value is 5 seconds.
         *
         * @param timeoutDuration the maximum wait for permission
         * @return the AdaptiveRateLimiterConfig.Builder
         */
        public Builder timeoutDuration(Duration timeoutDuration) {
            this.timeoutDuration = checkDuration(timeoutDuration, TIMEOUT_DURATION_MUST_NOT_BE_NULL,
                "TimeoutDuration");
            return this;
        }

        /**
         * Configures the initial capacity estimate in permits per second. The limiter starts at
         * {@code initialRate * (1 + targetThrottleRatio)} and adapts from there. Pick the rate the
         * server is expected to sustain for this client. Default value is 100.
         *
         * @param initialRate the initial capacity estimate, greater than 0
         * @return the AdaptiveRateLimiterConfig.Builder
         */
        public Builder initialRate(double initialRate) {
            this.initialRate = checkFinite(checkPositiveRate(initialRate, "InitialRate"), "InitialRate");
            return this;
        }

        /**
         * Configures the lowest rate permits are handed out at, in permits per second. The
         * controller never goes below 1 permit per second by itself; a higher floor keeps that
         * rate even while the server keeps throttling. Default value is 1.
         *
         * @param minRate the minimum rate, greater than 0
         * @return the AdaptiveRateLimiterConfig.Builder
         */
        public Builder minRate(double minRate) {
            this.minRate = checkFinite(checkPositiveRate(minRate, "MinRate"), "MinRate");
            return this;
        }

        /**
         * Configures a cap on the rate permits are handed out at, in permits per second. While
         * the cap holds the rate down, the controller sees an under-used rate and stops probing
         * upward, so it does not wind up above the cap. Default value is no cap.
         *
         * @param maxRate the maximum rate, greater than 0; {@link Double#POSITIVE_INFINITY} for
         *                no cap
         * @return the AdaptiveRateLimiterConfig.Builder
         */
        public Builder maxRate(double maxRate) {
            this.maxRate = checkPositiveRate(maxRate, "MaxRate");
            return this;
        }

        /**
         * Configures the share of throttled calls the controller aims for. Default value is
         * 0.005 (0.5%).
         *
         * @param targetThrottleRatio a ratio in [0.004, 0.010]
         * @return the AdaptiveRateLimiterConfig.Builder
         */
        public Builder targetThrottleRatio(double targetThrottleRatio) {
            if (Double.isNaN(targetThrottleRatio)
                || targetThrottleRatio < MIN_TARGET_THROTTLE_RATIO
                || targetThrottleRatio > MAX_TARGET_THROTTLE_RATIO) {
                throw new IllegalArgumentException("TargetThrottleRatio must be in ["
                    + MIN_TARGET_THROTTLE_RATIO + ", " + MAX_TARGET_THROTTLE_RATIO + "]");
            }
            this.targetThrottleRatio = targetThrottleRatio;
            return this;
        }

        /**
         * Configures how fast the controller probes for more capacity. It multiplies the probe
         * slopes. Default value is 1.0.
         *
         * @param aggressiveness a multiplier in [0.85, 1.15]
         * @return the AdaptiveRateLimiterConfig.Builder
         */
        public Builder aggressiveness(double aggressiveness) {
            if (Double.isNaN(aggressiveness)
                || aggressiveness < MIN_AGGRESSIVENESS
                || aggressiveness > MAX_AGGRESSIVENESS) {
                throw new IllegalArgumentException("Aggressiveness must be in ["
                    + MIN_AGGRESSIVENESS + ", " + MAX_AGGRESSIVENESS + "]");
            }
            this.aggressiveness = aggressiveness;
            return this;
        }

        /**
         * Configures how long the limiter may go unused before it forgets what it learned and
         * restarts from the initial rate. Default value is 15 minutes.
         *
         * @param idleResetTimeout the idle time before a reset, greater than 0
         * @return the AdaptiveRateLimiterConfig.Builder
         */
        public Builder idleResetTimeout(Duration idleResetTimeout) {
            Duration checked = checkDuration(idleResetTimeout, IDLE_RESET_TIMEOUT_MUST_NOT_BE_NULL,
                "IdleResetTimeout");
            if (checked.isZero()) {
                throw new IllegalArgumentException("IdleResetTimeout must be greater than 0");
            }
            this.idleResetTimeout = checked;
            return this;
        }

        /**
         * Configures a predicate that returns true for a result that means the server throttled
         * the call, for example a response with HTTP status 429. Default: no result is a
         * throttle.
         *
         * @param throttleResultPredicate the predicate, tested with the call's result (may be null)
         * @return the AdaptiveRateLimiterConfig.Builder
         */
        public Builder throttleResultPredicate(Predicate<Object> throttleResultPredicate) {
            this.throttleResultPredicate = requireNonNull(throttleResultPredicate,
                "ThrottleResultPredicate must not be null");
            return this;
        }

        /**
         * Configures a predicate that returns true for an exception that means the server
         * throttled the call. Default: no exception is a throttle.
         *
         * @param throttleExceptionPredicate the predicate
         * @return the AdaptiveRateLimiterConfig.Builder
         */
        public Builder throttleExceptionPredicate(Predicate<Throwable> throttleExceptionPredicate) {
            this.throttleExceptionPredicate = requireNonNull(throttleExceptionPredicate,
                "ThrottleExceptionPredicate must not be null");
            return this;
        }

        /**
         * Configures a predicate that returns true for a result that says nothing about the
         * server's rate limit, for example a response with a 5xx status that is not a throttle.
         * Such results are not fed to the controller. It is tested after the throttle result
         * predicate. Default: every non-throttle result is a success.
         *
         * @param ignoreResultPredicate the predicate, tested with the call's result (may be null)
         * @return the AdaptiveRateLimiterConfig.Builder
         */
        public Builder ignoreResultPredicate(Predicate<Object> ignoreResultPredicate) {
            this.ignoreResultPredicate = requireNonNull(ignoreResultPredicate,
                "IgnoreResultPredicate must not be null");
            return this;
        }

        /**
         * Configures a predicate that returns true for an exception that still means the call
         * reached the server and was not throttled, for example a client library's exception
         * for HTTP 404. It is tested after the throttle exception predicate. Default: every
         * non-throttle exception is ignored.
         *
         * @param successExceptionPredicate the predicate
         * @return the AdaptiveRateLimiterConfig.Builder
         */
        public Builder successExceptionPredicate(Predicate<Throwable> successExceptionPredicate) {
            this.successExceptionPredicate = requireNonNull(successExceptionPredicate,
                "SuccessExceptionPredicate must not be null");
            return this;
        }

        /**
         * Enables writable stack traces. When set to false, {@link Exception#getStackTrace()}
         * of {@link RequestNotPermitted} returns a zero length array.
         *
         * @param writableStackTraceEnabled flag to control if stack trace is writable
         * @return the AdaptiveRateLimiterConfig.Builder
         */
        public Builder writableStackTraceEnabled(boolean writableStackTraceEnabled) {
            this.writableStackTraceEnabled = writableStackTraceEnabled;
            return this;
        }
    }
}
