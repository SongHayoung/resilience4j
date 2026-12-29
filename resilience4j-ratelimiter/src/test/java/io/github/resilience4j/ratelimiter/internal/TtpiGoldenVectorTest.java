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

import io.github.resilience4j.ratelimiter.AdaptiveRateLimiterConfig;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.zip.GZIPInputStream;

import static java.util.Collections.emptyMap;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;

/**
 * Replays the TTPI conformance vectors.
 * <p>
 * The vectors in {@code src/test/resources/ttpi-vectors} are the published TTPI conformance
 * vectors ({@code spec/vectors/*.json} of the TTPI reference, gzip-compressed). They are generated
 * from the reference implementation and must not be edited by hand. Each scenario lists, per
 * 10 ms step: the outcome counts to add, whether the tick happens, the expected controller state
 * if the decision window closes, and how many of {@code calls} acquisitions succeed.
 * <ul>
 * <li>{@link #controllerConformance} is the conformance procedure of the TTPI specification: the
 * controller is ticked at the exact step times and drives the reference's discrete token bucket.
 * Every value must match within a relative error of 1e-9, flags and acquisition counts exactly.</li>
 * <li>{@link #limiterReplay} feeds the same steps through {@link TtpiAdaptiveRateLimiter} with a
 * fake clock, so the lazy 10 ms tick grid, the feedback hooks and the real pacer are exercised.
 * The real pacer settles accrued permits at the old rate when the rate changes, while the
 * reference bucket accrues at the new one, so acquisition counts may differ by a bounded amount
 * at rate changes and the controller's utilization input differs accordingly. Tick times come
 * from integer nanoseconds ({@code k * 10 ms}) instead of the vectors' {@code k * 0.01}, which
 * differ by an ulp at some steps; this flips the strict {@code now < rebUntil} comparison when a
 * rebound ends exactly on a tick, after which the trajectories legitimately part. The replay
 * therefore checks every closed window within 1e-9 up to that point, asserts that a divergence
 * has no other cause, and checks the cumulative acquisitions within 5e-4 over the whole
 * scenario.</li>
 * </ul>
 */
class TtpiGoldenVectorTest {

    private static final double TOLERANCE = 1e-9;
    private static final String[] FILES = {"single", "noisy_multi", "stall"};
    private static final Object OK_RESULT = new Object();
    private static final Object THROTTLE_RESULT = new Object();
    private static final Map<String, String> SUMMARY = new ConcurrentHashMap<>();

    static List<Scenario> scenarios() {
        List<Scenario> all = new ArrayList<>();
        for (String file : FILES) {
            all.addAll(load(file));
        }
        assertThat(all).hasSize(7);
        return all;
    }

    @AfterAll
    static void printSummary() {
        SUMMARY.keySet().stream().sorted()
            .forEach(key -> System.out.println("[ttpi-golden] " + key + " " + SUMMARY.get(key)));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("scenarios")
    void controllerConformance(Scenario scenario) {
        TtpiController ctl = new TtpiController(scenario.c0, scenario.tg, scenario.aggressiveness, 0.0);
        double tokens = 0.0;
        double last = 0.0;
        int windows = 0;
        int stallWindows = 0;
        long acquired = 0;
        double maxDiff = 0.0;

        for (int i = 0; i < scenario.steps.size(); i++) {
            Step step = scenario.steps.get(i);
            ctl.addSamples(step.ok, step.th, 0);
            if (!step.skip) {
                boolean closed = ctl.tick(step.t);
                if (step.out == null) {
                    assertThat(closed).as(where(scenario, i, "window must stay open")).isFalse();
                } else {
                    assertThat(closed).as(where(scenario, i, "window must close")).isTrue();
                    windows++;
                    if (step.out.missed > 0) {
                        stallWindows++;
                    }
                    maxDiff = Math.max(maxDiff, checkClosedWindow(scenario, i, ctl, step.out));
                }
            }
            int got = 0;
            for (int c = 0; c < step.calls; c++) {
                double r = ctl.getRate();
                tokens = Math.min(tokens + (step.t - last) * r, Math.max(r * TtpiController.BURST_S, 1.0));
                last = step.t;
                if (tokens >= 1.0) {
                    tokens -= 1.0;
                    ctl.addSamples(0, 0, 1);
                    got++;
                }
            }
            assertThat(got).as(where(scenario, i, "acquired")).isEqualTo(step.acq);
            acquired += got;
        }
        if (scenario.name.endsWith("_stall")) {
            assertThat(stallWindows).as("stall windows checked").isGreaterThanOrEqualTo(2);
        }
        SUMMARY.put("conformance " + scenario.name, String.format(
            "steps=%d windows=%d stallWindows=%d acquired=%d maxRelDiff=%.3e",
            scenario.steps.size(), windows, stallWindows, acquired, maxDiff));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("scenarios")
    void limiterReplay(Scenario scenario) {
        if (scenario.hasSkips()) {
            // A missed tick cannot happen with the lazy tick grid; the controller's stall
            // handling is covered by controllerConformance.
            SUMMARY.put("replay " + scenario.name, "skipped (simulated ticker stalls)");
            return;
        }
        long base = 1_000_000_000_000L;
        AtomicLong clock = new AtomicLong(base);
        AdaptiveRateLimiterConfig config = AdaptiveRateLimiterConfig.custom()
            .initialRate(scenario.c0)
            .targetThrottleRatio(scenario.tg)
            .aggressiveness(scenario.aggressiveness)
            .timeoutDuration(Duration.ZERO)
            .idleResetTimeout(Duration.ofDays(1))
            .throttleResultPredicate(result -> result == THROTTLE_RESULT)
            .build();
        TtpiAdaptiveRateLimiter limiter = new TtpiAdaptiveRateLimiter("golden", config, emptyMap(),
            clock::get);

        assertThat(scenario.steps.get(0).ok + scenario.steps.get(0).th).isZero();
        long closedBefore = 0;
        int windows = 0;
        int strictWindows = 0;
        int firstDivergence = -1;
        boolean prevWantInReb = false;
        double maxStrictDiff = 0.0;
        long wantTotal = 0;
        long gotTotal = 0;
        double prevRate = limiter.getMetrics().getRate();

        for (int i = 0; i < scenario.steps.size(); i++) {
            Step step = scenario.steps.get(i);
            clock.set(base + step.k * TtpiAdaptiveRateLimiter.TICK_NANOS);
            long closedNow = limiter.closedWindows();
            boolean closed = closedNow > closedBefore;
            closedBefore = closedNow;
            assertThat(closed).as(where(scenario, i, "window close")).isEqualTo(step.out != null);
            double rate = limiter.getMetrics().getRate();

            if (closed) {
                windows++;
                if (firstDivergence < 0) {
                    double diff = limiter.withController(ctl -> divergence(ctl, step.out));
                    if (diff <= TOLERANCE) {
                        strictWindows++;
                        maxStrictDiff = Math.max(maxStrictDiff, diff);
                    } else {
                        // The only accepted cause: the vector's rebound ends exactly at this tick
                        // (now < rebUntil fails at t = k * 0.01), while the tick time derived from
                        // integer nanoseconds is one ulp smaller and the rebound is still active.
                        double tickTime = TtpiAdaptiveRateLimiter.secondsOf(
                            step.k * TtpiAdaptiveRateLimiter.TICK_NANOS);
                        boolean inRebNow = limiter.withController(TtpiController::isLastInReb);
                        assertThat(prevWantInReb && !step.out.inReb && inRebNow && tickTime < step.t)
                            .as(where(scenario, i, "diverged (rel diff " + diff + ") for a reason "
                                + "other than the rebound-end time quantization"))
                            .isTrue();
                        firstDivergence = i;
                    }
                }
                prevWantInReb = step.out.inReb;
            }

            int got = 0;
            for (int c = 0; c < step.calls; c++) {
                if (limiter.acquirePermission()) {
                    got++;
                }
            }
            if (firstDivergence < 0) {
                // Settling at the old rate instead of the new one shifts at most
                // |newRate - oldRate| * 10 ms permits, plus one for the fractional carry.
                long bound = (long) Math.ceil(Math.abs(rate - prevRate) * 0.01) + 1;
                assertThat((long) Math.abs(got - step.acq))
                    .as(where(scenario, i, "acquired " + got + " vs " + step.acq))
                    .isLessThanOrEqualTo(bound);
            }
            prevRate = rate;
            wantTotal += step.acq;
            gotTotal += got;

            if (i + 1 < scenario.steps.size()) {
                Step next = scenario.steps.get(i + 1);
                for (int n = 0; n < next.ok; n++) {
                    limiter.onResult(OK_RESULT);
                }
                for (int n = 0; n < next.th; n++) {
                    limiter.onResult(THROTTLE_RESULT);
                }
            }
        }

        double totalDrift = Math.abs(gotTotal - wantTotal) / (double) Math.max(1, wantTotal);
        SUMMARY.put("replay " + scenario.name, String.format(
            "steps=%d windows=%d strictWindows=%d firstDivergenceStep=%d maxStrictRelDiff=%.3e "
                + "acquired=%d want=%d drift=%.3e",
            scenario.steps.size(), windows, strictWindows, firstDivergence, maxStrictDiff,
            gotTotal, wantTotal, totalDrift));
        assertThat(totalDrift).as("cumulative acquisition drift").isLessThanOrEqualTo(5e-4);
    }

    private static double checkClosedWindow(Scenario scenario, int i, TtpiController ctl, Out want) {
        double diff = 0.0;
        diff = Math.max(diff, check(scenario, i, "r", ctl.getRate(), want.r));
        diff = Math.max(diff, check(scenario, i, "C", ctl.getCapacity(), want.capacity));
        diff = Math.max(diff, check(scenario, i, "u", ctl.getControlU(), want.u));
        diff = Math.max(diff, check(scenario, i, "ps", ctl.getProbeScale(), want.ps));
        diff = Math.max(diff, check(scenario, i, "missed", ctl.getLastMissed(), want.missed));
        diff = Math.max(diff, check(scenario, i, "m_sc", ctl.getLastMSc(), want.mSc));
        diff = Math.max(diff, check(scenario, i, "clean_s", ctl.getCleanSeconds(), want.cleanS));
        assertThat(ctl.isCeilingValid()).as(where(scenario, i, "cm_valid")).isEqualTo(want.cmValid);
        if (want.cmValid) {
            diff = Math.max(diff, check(scenario, i, "cm", ctl.getCeiling(), want.cm));
        }
        assertThat(ctl.isLastInBand()).as(where(scenario, i, "in_band")).isEqualTo(want.inBand);
        assertThat(ctl.isLastVrec()).as(where(scenario, i, "vrec")).isEqualTo(want.vrec);
        assertThat(ctl.isLastInReb()).as(where(scenario, i, "in_reb")).isEqualTo(want.inReb);
        assertThat(ctl.isLastPShock()).as(where(scenario, i, "p_shock")).isEqualTo(want.pShock);
        assertThat(ctl.isLastPrShock()).as(where(scenario, i, "pr_shock")).isEqualTo(want.prShock);
        return diff;
    }

    /** Largest relative difference of the closed window, or +Inf if a flag differs. */
    private static double divergence(TtpiController ctl, Out want) {
        if (ctl.isCeilingValid() != want.cmValid || ctl.isLastInBand() != want.inBand
            || ctl.isLastVrec() != want.vrec || ctl.isLastInReb() != want.inReb
            || ctl.isLastPShock() != want.pShock || ctl.isLastPrShock() != want.prShock) {
            return Double.POSITIVE_INFINITY;
        }
        double diff = relDiff(ctl.getRate(), want.r);
        diff = Math.max(diff, relDiff(ctl.getCapacity(), want.capacity));
        diff = Math.max(diff, relDiff(ctl.getControlU(), want.u));
        diff = Math.max(diff, relDiff(ctl.getProbeScale(), want.ps));
        diff = Math.max(diff, relDiff(ctl.getCleanSeconds(), want.cleanS));
        if (want.cmValid) {
            diff = Math.max(diff, relDiff(ctl.getCeiling(), want.cm));
        }
        return diff;
    }

    private static double check(Scenario scenario, int i, String field, double got, double want) {
        double diff = relDiff(got, want);
        if (!(diff <= TOLERANCE)) {
            fail(where(scenario, i, field) + ": got " + got + ", want " + want + ", rel diff " + diff);
        }
        return diff;
    }

    static double relDiff(double got, double want) {
        if (Double.isNaN(got) || Double.isNaN(want) || Double.isInfinite(got) || Double.isInfinite(want)) {
            return Double.POSITIVE_INFINITY;
        }
        return Math.abs(got - want) / Math.max(1.0, Math.abs(want));
    }

    private static String where(Scenario scenario, int i, String what) {
        Step step = scenario.steps.get(i);
        return scenario.name + " step " + i + " (t=" + step.t + "): " + what;
    }

    @SuppressWarnings("unchecked")
    private static List<Scenario> load(String file) {
        String resource = "/ttpi-vectors/" + file + ".json.gz";
        String json;
        try (InputStream raw = TtpiGoldenVectorTest.class.getResourceAsStream(resource)) {
            if (raw == null) {
                throw new IllegalStateException("missing " + resource);
            }
            try (InputStream in = new GZIPInputStream(raw)) {
                ByteArrayOutputStream out = new ByteArrayOutputStream();
                in.transferTo(out);
                json = out.toString(StandardCharsets.UTF_8);
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        Map<String, Object> bundle = (Map<String, Object>) MiniJson.parse(json);
        List<Scenario> scenarios = new ArrayList<>();
        for (Object item : (List<Object>) bundle.get("scenarios")) {
            scenarios.add(Scenario.of((Map<String, Object>) item));
        }
        return scenarios;
    }

    static final class Scenario {

        final String name;
        final double c0;
        final double tg;
        final double aggressiveness;
        final List<Step> steps;

        private Scenario(String name, double c0, double tg, double aggressiveness, List<Step> steps) {
            this.name = name;
            this.c0 = c0;
            this.tg = tg;
            this.aggressiveness = aggressiveness;
            this.steps = steps;
        }

        @SuppressWarnings("unchecked")
        static Scenario of(Map<String, Object> json) {
            Map<String, Object> config = (Map<String, Object>) json.get("config");
            List<Step> steps = new ArrayList<>();
            for (Object step : (List<Object>) json.get("steps")) {
                steps.add(Step.of((Map<String, Object>) step));
            }
            return new Scenario((String) json.get("scenario"), num(config, "c0"), num(config, "tg"),
                num(config, "aggressiveness"), steps);
        }

        boolean hasSkips() {
            return steps.stream().anyMatch(step -> step.skip);
        }

        @Override
        public String toString() {
            return name;
        }
    }

    static final class Step {

        final long k;
        final double t;
        final int ok;
        final int th;
        final boolean skip;
        final int calls;
        final int acq;
        final Out out;

        private Step(long k, double t, int ok, int th, boolean skip, int calls, int acq, Out out) {
            this.k = k;
            this.t = t;
            this.ok = ok;
            this.th = th;
            this.skip = skip;
            this.calls = calls;
            this.acq = acq;
            this.out = out;
        }

        @SuppressWarnings("unchecked")
        static Step of(Map<String, Object> json) {
            Object out = json.get("out");
            return new Step((long) num(json, "k"), num(json, "t"), (int) num(json, "ok"),
                (int) num(json, "th"), (Boolean) json.get("skip"), (int) num(json, "calls"),
                (int) num(json, "acq"), out == null ? null : Out.of((Map<String, Object>) out));
        }
    }

    static final class Out {

        final double r;
        final double capacity;
        final double u;
        final double ps;
        final boolean cmValid;
        final double cm;
        final double missed;
        final double mSc;
        final double cleanS;
        final boolean inBand;
        final boolean vrec;
        final boolean inReb;
        final boolean pShock;
        final boolean prShock;

        private Out(Map<String, Object> json) {
            r = num(json, "r");
            capacity = num(json, "C");
            u = num(json, "u");
            ps = num(json, "ps");
            cmValid = (Boolean) json.get("cm_valid");
            cm = json.get("cm") == null ? 0.0 : num(json, "cm");
            missed = num(json, "missed");
            mSc = num(json, "m_sc");
            cleanS = num(json, "clean_s");
            inBand = (Boolean) json.get("in_band");
            vrec = (Boolean) json.get("vrec");
            inReb = (Boolean) json.get("in_reb");
            pShock = (Boolean) json.get("p_shock");
            prShock = (Boolean) json.get("pr_shock");
        }

        static Out of(Map<String, Object> json) {
            return new Out(json);
        }
    }

    private static double num(Map<String, Object> json, String key) {
        Object value = json.get(key);
        if (!(value instanceof Double)) {
            throw new IllegalArgumentException("missing number " + key);
        }
        return (Double) value;
    }
}
