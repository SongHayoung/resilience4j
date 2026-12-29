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

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.util.function.Predicate;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.BDDAssertions.then;

class AdaptiveRateLimiterConfigTest {

    private static final Predicate<Object> THROTTLE_RESULT = result -> "429".equals(result);
    private static final Predicate<Throwable> THROTTLE_EXCEPTION = IllegalStateException.class::isInstance;
    private static final Predicate<Object> IGNORE_RESULT = result -> "500".equals(result);
    private static final Predicate<Throwable> SUCCESS_EXCEPTION = IllegalArgumentException.class::isInstance;

    @Test
    void defaults() {
        AdaptiveRateLimiterConfig config = AdaptiveRateLimiterConfig.ofDefaults();

        then(config.getTimeoutDuration()).isEqualTo(Duration.ofSeconds(5));
        then(config.getInitialRate()).isEqualTo(100.0);
        then(config.getMinRate()).isEqualTo(1.0);
        then(config.getMaxRate()).isEqualTo(Double.POSITIVE_INFINITY);
        then(config.getTargetThrottleRatio()).isEqualTo(0.005);
        then(config.getAggressiveness()).isEqualTo(1.0);
        then(config.getIdleResetTimeout()).isEqualTo(Duration.ofMinutes(15));
        then(config.isWritableStackTraceEnabled()).isTrue();
        then(config.getThrottleResultPredicate().test("anything")).isFalse();
        then(config.getThrottleExceptionPredicate().test(new RuntimeException())).isFalse();
        then(config.getIgnoreResultPredicate().test("anything")).isFalse();
        then(config.getSuccessExceptionPredicate().test(new RuntimeException())).isFalse();
    }

    @Test
    void builderPositive() {
        AdaptiveRateLimiterConfig config = custom();

        then(config.getTimeoutDuration()).isEqualTo(Duration.ofMillis(200));
        then(config.getInitialRate()).isEqualTo(2800.0);
        then(config.getMinRate()).isEqualTo(10.0);
        then(config.getMaxRate()).isEqualTo(5000.0);
        then(config.getTargetThrottleRatio()).isEqualTo(0.008);
        then(config.getAggressiveness()).isEqualTo(0.9);
        then(config.getIdleResetTimeout()).isEqualTo(Duration.ofMinutes(3));
        then(config.isWritableStackTraceEnabled()).isFalse();
        then(config.getThrottleResultPredicate()).isSameAs(THROTTLE_RESULT);
        then(config.getThrottleExceptionPredicate()).isSameAs(THROTTLE_EXCEPTION);
        then(config.getIgnoreResultPredicate()).isSameAs(IGNORE_RESULT);
        then(config.getSuccessExceptionPredicate()).isSameAs(SUCCESS_EXCEPTION);
    }

    @Test
    void fromCopiesEverything() {
        AdaptiveRateLimiterConfig prototype = custom();

        AdaptiveRateLimiterConfig copy = AdaptiveRateLimiterConfig.from(prototype).build();

        then(copy).usingRecursiveComparison().isEqualTo(prototype);
    }

    @Test
    void rangeBoundsAreInclusive() {
        AdaptiveRateLimiterConfig config = AdaptiveRateLimiterConfig.custom()
            .targetThrottleRatio(0.004)
            .aggressiveness(1.15)
            .build();
        then(config.getTargetThrottleRatio()).isEqualTo(0.004);
        then(config.getAggressiveness()).isEqualTo(1.15);

        config = AdaptiveRateLimiterConfig.custom()
            .targetThrottleRatio(0.010)
            .aggressiveness(0.85)
            .minRate(7)
            .maxRate(7)
            .build();
        then(config.getTargetThrottleRatio()).isEqualTo(0.010);
        then(config.getAggressiveness()).isEqualTo(0.85);
    }

    @ParameterizedTest
    @ValueSource(doubles = {0.0039, 0.0101, 0.0, -0.005, Double.NaN})
    void targetThrottleRatioOutOfRange(double ratio) {
        assertThatThrownBy(() -> AdaptiveRateLimiterConfig.custom().targetThrottleRatio(ratio))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessage("TargetThrottleRatio must be in [0.004, 0.01]");
    }

    @ParameterizedTest
    @ValueSource(doubles = {0.84, 1.16, 0.0, Double.NaN})
    void aggressivenessOutOfRange(double aggressiveness) {
        assertThatThrownBy(() -> AdaptiveRateLimiterConfig.custom().aggressiveness(aggressiveness))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessage("Aggressiveness must be in [0.85, 1.15]");
    }

    @ParameterizedTest
    @ValueSource(doubles = {0.0, -1.0, Double.NaN, Double.POSITIVE_INFINITY})
    void invalidInitialRate(double rate) {
        assertThatThrownBy(() -> AdaptiveRateLimiterConfig.custom().initialRate(rate))
            .isInstanceOf(IllegalArgumentException.class);
    }

    @ParameterizedTest
    @ValueSource(doubles = {0.0, -1.0, Double.NaN, Double.POSITIVE_INFINITY})
    void invalidMinRate(double rate) {
        assertThatThrownBy(() -> AdaptiveRateLimiterConfig.custom().minRate(rate))
            .isInstanceOf(IllegalArgumentException.class);
    }

    @ParameterizedTest
    @ValueSource(doubles = {0.0, -1.0, Double.NaN})
    void invalidMaxRate(double rate) {
        assertThatThrownBy(() -> AdaptiveRateLimiterConfig.custom().maxRate(rate))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessage("MaxRate must be greater than 0");
    }

    @Test
    void minRateAboveMaxRate() {
        assertThatThrownBy(() -> AdaptiveRateLimiterConfig.custom().minRate(10).maxRate(5).build())
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessage("MinRate must not be greater than MaxRate");
    }

    @Test
    void invalidTimeoutDuration() {
        assertThatThrownBy(() -> AdaptiveRateLimiterConfig.custom().timeoutDuration(null))
            .isInstanceOf(NullPointerException.class)
            .hasMessage("TimeoutDuration must not be null");
        assertThatThrownBy(() -> AdaptiveRateLimiterConfig.custom().timeoutDuration(Duration.ofNanos(-1)))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessage("TimeoutDuration must not be negative");
        assertThatThrownBy(() -> AdaptiveRateLimiterConfig.custom().timeoutDuration(Duration.ofDays(Long.MAX_VALUE / 86400)))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessage("TimeoutDuration too large");
    }

    @Test
    void invalidIdleResetTimeout() {
        assertThatThrownBy(() -> AdaptiveRateLimiterConfig.custom().idleResetTimeout(null))
            .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> AdaptiveRateLimiterConfig.custom().idleResetTimeout(Duration.ZERO))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessage("IdleResetTimeout must be greater than 0");
    }

    @Test
    void predicatesMustNotBeNull() {
        AdaptiveRateLimiterConfig.Builder builder = AdaptiveRateLimiterConfig.custom();

        assertThatThrownBy(() -> builder.throttleResultPredicate(null)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> builder.throttleExceptionPredicate(null)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> builder.ignoreResultPredicate(null)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> builder.successExceptionPredicate(null)).isInstanceOf(NullPointerException.class);
    }

    private static AdaptiveRateLimiterConfig custom() {
        return AdaptiveRateLimiterConfig.custom()
            .timeoutDuration(Duration.ofMillis(200))
            .initialRate(2800)
            .minRate(10)
            .maxRate(5000)
            .targetThrottleRatio(0.008)
            .aggressiveness(0.9)
            .idleResetTimeout(Duration.ofMinutes(3))
            .writableStackTraceEnabled(false)
            .throttleResultPredicate(THROTTLE_RESULT)
            .throttleExceptionPredicate(THROTTLE_EXCEPTION)
            .ignoreResultPredicate(IGNORE_RESULT)
            .successExceptionPredicate(SUCCESS_EXCEPTION)
            .build();
    }
}
