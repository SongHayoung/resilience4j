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

/**
 * Single-threaded TTPI (Throttle-Tracking PI) rate controller.
 * <p>
 * This is a line-by-line port of the TTPI reference controller. It owns no clock and no lock: the
 * caller adds outcome and dispatch counts with {@link #addSamples(long, long, long)} and calls
 * {@link #tick(double)} with a monotonic time in seconds since the controller was created. A tick
 * closes a decision window only when the window rules allow it; otherwise it only does stall
 * accounting. The send rate is {@link #getRate()}.
 * <p>
 * All constants, the order of operations and the floating point expressions follow the reference
 * implementation exactly, so that the published conformance vectors replay within 1e-9. Do not
 * change a constant or reorder an expression here without regenerating those vectors from the
 * reference first. {@link StrictMath} is used so the results do not depend on the JVM's intrinsics.
 * <p>
 * Instances are not thread-safe; {@link TtpiAdaptiveRateLimiter} guards them with its lock.
 */
final class TtpiController {

    // Base rate, target throttle ratio, local burst width, and minimum floor rate.
    static final double BURST_S = 0.1;    // [s] token-bucket burst allowance
    static final double MIN_R = 1.0;      // [rps] minimum floor rate

    // Decision window bounds and scheduler stall guard.
    static final double WIN_S = 0.1;      // [s] minimum decision window length
    static final double MAX_WIN_S = 2.0;  // [s] maximum low-traffic decision window length
    static final long MIN_N = 50;         // [count] samples needed to close a throttle-free window early
    static final double MAX_GAP_S = 0.2;  // [s] tick gap above which time counts as stalled
    static final double REF_S = 0.5;      // [s] reference window for time-normalized EMAs
    static final double CALPHA = 0.7;     // [ratio] capacity EMA weight per reference window

    // Capacity measurement clamping and integral de-biasing.
    static final double INFL_PAD = 1.05;  // [x] cap on bunched completions in throttled windows
    static final double UDEB_OFF = 0.15;  // offset on u before capacity de-biasing engages
    static final double UDEB_LOSS = 0.10; // [ratio] max throttle ratio for de-biasing

    // One-shot trough rebound detector.
    static final double TAU_FAST = 1.5;   // [s] fast goodput EMA
    static final double TAU_SLOW = 6.0;   // [s] sustained goodput EMA
    static final double TAU_PEAK = 300.0; // [s] peak goodput decay
    static final double PEAK_MIN = 50.0;  // [rps] minimum peak before arming
    static final double DROP_F = 0.65;    // [ratio] sustained drop threshold vs peak
    static final double RISE_F = 1.35;    // [ratio] rebound threshold vs trough
    static final double REB_S = 3.2;      // [s] rebound hold duration
    static final double TG_REB = 0.015;   // [ratio] target throttle ratio during a rebound
    static final double REB_LOSS = 0.018; // [ratio] loss tolerated without resetting clean time in a rebound
    static final double LOW_LOSS = 0.02;  // [ratio] max ratio for peak update and rebound fire

    // Additive probing, ceiling band and probe scale.
    static final double GA_MIN = 400.0;       // [rps/s] minimum probe slope
    static final double GA_MAX = 1000.0;      // [rps/s] maximum probe slope
    static final double GA_INV_K = 720000.0;  // [rps^2/s] inverse-rate probe numerator
    static final double BAND = 0.10;          // [ratio] ceiling band half-width
    static final double G_FLOOR = 0.225;      // [ratio] probe damping inside the band
    static final double WARM_SH_S = 1.5;      // [s] warm-up before shock damping
    static final double R_SH = 0.048;         // [ratio] minimum ratio for a significant shock
    static final double Z_SH = 2.5;           // [sigma] Poisson margin for shock significance
    static final double MIN_SH = 2.0;         // [count] minimum throttles for a shock
    static final double MIN_MU = 0.25;        // [count] floor on expected throttles
    static final double PS_MIN = 0.135;       // [ratio] baseline probe scale floor
    static final double PS_MUL = 0.635;       // [ratio] probe scale backoff on shock
    static final double TAU_UP = 2.55;        // [s] probe scale recovery
    static final double WARM_L_S = 5.0;       // [s] warm-up before overheat tracking
    static final double TAU_L = 3.5;          // [s] long-term ok/throttle rate EMA
    static final double MIN_L_RPS = 15.0;     // [rps] minimum throughput for the long-term ratio
    static final double R_OV = 0.055;         // [ratio] overheat threshold
    static final double PS_FLOOR_MIN = 0.02;  // [ratio] extreme overheat probe scale floor
    static final double OV_SLOPE = 4.0;       // [1/ratio] floor slope above R_OV
    static final double OV_DECAY = 20.0;      // [1/(s*ratio)] decay rate above R_OV

    // Verified clean recovery.
    static final double VREC_S = 0.5;     // [s] clean time required
    static final int VREC_CNT = 4;        // [windows] consecutive clean windows required
    static final double VREC_U = -0.22;   // minimum u for non-rebound recovery
    static final double VREC_K = 0.28;    // [1/s] proportional recovery rate

    // Contention probing and self-lock breaker.
    static final double TAU_N = 1.0;      // [s] window sample count EMA
    static final double TAU_P = 0.95;     // [s] throttled-window incidence EMA
    static final double PSH_R = 0.015;    // [ratio] self-lock breaker ratio threshold
    static final double PSH_N = 14.0;     // [count] self-lock breaker count threshold
    static final double PSH_MUL = 0.20;   // [ratio] reset factor on the incidence EMA
    static final double PT_LO = 0.85;     // [ratio] lower clamp on the contention trigger
    static final double PT_HI = 0.95;     // [ratio] upper clamp on the contention trigger
    static final double PT_PAD = 0.05;    // [ratio] margin over the expected incidence
    static final double PT_SPAN = 0.06;   // [ratio] minimum span of the contention weight ramp
    static final double GC_R = 0.05;      // [ratio] max ratio for contention probing
    static final double GC_MIN = 1250.0;  // [rps/s] minimum contention probe slope

    // Leaky PI, utilization gates and burst brake.
    static final double KP = 0.25;        // proportional gain
    static final double KI = 3.0;         // [1/s] integral gain
    static final double LEAK = 0.3;       // [1/s] integrator leak
    static final double U_MIN = -1.5;     // lower clamp on u
    static final double U_MAX = 0.3;      // upper clamp on u
    static final double USED_IDLE = 0.50; // [ratio] utilization below which positive du is dropped
    static final double USED_ACT = 0.85;  // [ratio] active utilization
    static final double USED_FULL = 0.90; // [ratio] saturated utilization
    static final double BURST_K = 2.2;    // [x] excess loss amplification
    static final double BURST_R = 0.025;  // [ratio] burst brake threshold
    static final double BURST_U = -0.15;  // minimum u for the burst brake
    static final double BURST_P = 0.70;   // [ratio] max incidence for the burst brake

    // Configuration and scaled probe constants.
    private final double tg;
    private final double psMin;
    private final double gFloor;
    private final double gaMin;
    private final double gaMax;
    private final double gaInvK;
    private final double gcMin;

    // Core dynamic state.
    private double capacity;
    private double u;
    private double r;

    // Window and clock tracking.
    private final double t0;
    private double tlast;
    private double prevTick;
    private double missed;
    private long ok;
    private long thr;
    private long sent;

    // Optional state.
    private boolean cmValid;
    private double cm;
    private boolean eprevValid;
    private double eprev;
    private boolean troughValid;
    private double trough;

    // Estimators and meta-control state.
    private double cleanS;
    private int cleanN;
    private double pThr;
    private double ps;
    private double nEma;
    private double okL;
    private double thL;
    private double avgOk;
    private double susOk;
    private double peakOk;
    private double rebUntil;
    private double lastRatio;

    // Diagnostics of the last closed window (for conformance tests).
    private double lastMissed;
    private double lastMSc;
    private boolean lastInBand;
    private boolean lastVrec;
    private boolean lastInReb;
    private boolean lastPShock;
    private boolean lastPrShock;

    /**
     * @param c0             initial capacity estimate in permits per second
     * @param tg             target throttle ratio
     * @param aggressiveness multiplier on the probe slopes
     * @param nowSec         creation time in seconds
     */
    TtpiController(double c0, double tg, double aggressiveness, double nowSec) {
        this.tg = tg;
        this.psMin = PS_MIN;
        this.gFloor = G_FLOOR;
        this.gaMin = GA_MIN * aggressiveness;
        this.gaMax = GA_MAX * aggressiveness;
        this.gaInvK = GA_INV_K * aggressiveness;
        this.gcMin = GC_MIN * aggressiveness;
        this.capacity = c0;
        this.u = 0.0;
        this.r = Math.max(MIN_R, c0 * (1.0 + tg));
        this.t0 = nowSec;
        this.tlast = nowSec;
        this.prevTick = nowSec;
        this.ps = 1.0;
        this.nEma = (double) MIN_N;
        this.rebUntil = -1.0;
    }

    /**
     * Adds counts observed since the previous tick.
     *
     * @param okCount       requests that reached the server and were not throttled
     * @param throttleCount requests the server throttled
     * @param sentCount     permits handed out by the pacer
     */
    void addSamples(long okCount, long throttleCount, long sentCount) {
        ok += okCount;
        thr += throttleCount;
        sent += sentCount;
    }

    /**
     * Reports whether a tick at {@code nowSec} with the counts added so far would close the
     * decision window. It has no side effects and is monotonic in {@code nowSec}.
     */
    boolean closesAt(double nowSec) {
        double el = nowSec - tlast;
        long n = ok + thr;
        return !(el < WIN_S - 1e-9 || !(n >= MIN_N || thr > 0 || el >= MAX_WIN_S));
    }

    /**
     * Moves the tick reference to {@code nowSec} without running a tick. This is exactly what a
     * run of sample-free, non-closing ticks spaced below {@link #MAX_GAP_S} leaves behind, and
     * lets a caller skip over idle ticks in one step.
     */
    void skipIdleTicksTo(double nowSec) {
        prevTick = nowSec;
    }

    /**
     * Runs one tick at {@code nowSec}.
     *
     * @return {@code true} if the decision window closed and the rate was recomputed
     */
    boolean tick(double nowSec) {
        missed += Math.max(0.0, nowSec - prevTick - MAX_GAP_S);
        prevTick = nowSec;
        double el = nowSec - tlast;
        long n = ok + thr;
        if (el < WIN_S - 1e-9 || !(n >= MIN_N || thr > 0 || el >= MAX_WIN_S)) {
            return false;
        }

        long nDenom = n < 1 ? 1 : n;
        double ratio = (double) thr / (double) nDenom;
        double okr = (double) ok / el;
        double usedf = (double) sent / Math.max(1e-9, r * el);
        double nCnt = Math.max(1.0, (double) n);
        double thCnt = nCnt * ratio;

        double preMissed = missed;
        ok = 0;
        thr = 0;
        sent = 0;
        tlast = nowSec;
        el = Math.max(el, 1e-3);

        double okrE = okr;
        if (ratio > 0) {
            okrE = Math.min(okr, Math.max(r * INFL_PAD, capacity));
        }

        double bn = StrictMath.exp(-el / TAU_N);
        nEma = bn * nEma + (1.0 - bn) * nCnt;

        if (nowSec - t0 >= WARM_L_S) {
            double bl = StrictMath.exp(-el / TAU_L);
            okL = bl * okL + (1.0 - bl) * ((nCnt - thCnt) / el);
            thL = bl * thL + (1.0 - bl) * (thCnt / el);
        }
        double rLong = 0.0;
        if (okL + thL >= MIN_L_RPS) {
            rLong = thL / Math.max(1.0, okL + thL);
        }

        // [A] One-shot trough rebound detection.
        avgOk += -StrictMath.expm1(-el / TAU_FAST) * (okrE - avgOk);
        susOk += -StrictMath.expm1(-el / TAU_SLOW) * (okrE - susOk);
        double decayedPeak = peakOk * StrictMath.exp(-el / TAU_PEAK);
        if (ratio < LOW_LOSS) {
            peakOk = Math.max(susOk, decayedPeak);
        } else {
            peakOk = decayedPeak;
        }

        if (usedf < USED_ACT) {
            troughValid = false;
        } else if (peakOk > PEAK_MIN && susOk > 0.0 && susOk < DROP_F * peakOk) {
            if (!troughValid) {
                trough = avgOk;
                troughValid = true;
            } else {
                trough = Math.min(trough, avgOk);
            }
        }
        if (troughValid && ratio < LOW_LOSS && avgOk > RISE_F * trough) {
            rebUntil = nowSec + REB_S;
            troughValid = false;
        }
        boolean inReb = nowSec < rebUntil;
        double tgE = inReb ? TG_REB : tg;

        // [B] Integral de-biased capacity measurement.
        double cMeas;
        if (ratio > 0) {
            if (ratio < UDEB_LOSS) {
                cMeas = okrE / StrictMath.exp(Math.min(u + UDEB_OFF, 0.0));
            } else {
                cMeas = okrE;
            }
            cm = okrE;
            cmValid = true;
        } else {
            cMeas = okrE;
        }

        // [C] Self-lock breaker and probe scale.
        double muTh = Math.max(MIN_MU, nCnt * tg);
        boolean pShock = (ratio >= PSH_R) && (thCnt >= PSH_N);
        boolean prShock = (nowSec - t0 >= WARM_SH_S) && (ratio >= R_SH)
            && (thCnt >= Math.max(MIN_SH, muTh + Z_SH * StrictMath.sqrt(muTh)));
        double bp = StrictMath.exp(-el / TAU_P);
        if (pShock) {
            pThr = pThr * PSH_MUL;
        } else {
            double hasLoss = ratio > 0 ? 1.0 : 0.0;
            pThr = bp * pThr + (1.0 - bp) * hasLoss;
        }

        double psFl = Math.max(PS_FLOOR_MIN, psMin - OV_SLOPE * Math.max(0.0, rLong - R_OV));
        if (prShock) {
            ps = Math.max(psFl, ps * PS_MUL);
        } else if (rLong > R_OV) {
            ps = Math.max(psFl, ps * StrictMath.exp(-OV_DECAY * (rLong - R_OV) * el));
        } else {
            ps = Math.min(1.0, ps + (1.0 - ps) * (1.0 - StrictMath.exp(-el / TAU_UP)));
        }

        // [D] Verified clean recovery and ceiling band.
        if ((ratio > 0 && !(inReb && ratio < REB_LOSS)) || usedf < USED_FULL) {
            cleanS = 0.0;
            cleanN = 0;
        } else {
            cleanS += Math.max(0.0, el - missed);
            cleanN++;
        }
        boolean vrec = (ratio == 0) && (cleanS >= VREC_S - 1e-9) && (cleanN >= VREC_CNT)
            && (inReb || u > VREC_U);
        if (vrec || inReb) {
            ps = 1.0;
        }
        boolean inBand = (!inReb) && cmValid
            && (Math.abs(capacity / Math.max(cm, 1.0) - 1.0) < BAND);
        double gaInv = Math.min(gaMax, Math.max(gaMin, gaInvK / Math.max(r, 1.0)));
        double mSc = 1.0;
        if (missed != 0.0) {
            mSc = Math.max(0.0, 1.0 - missed / el);
        }

        double gaC;
        if (vrec) {
            if (inBand) {
                gaC = gaMax * gFloor;
            } else {
                double refCap = capacity;
                if (inReb && peakOk > refCap) {
                    refCap = peakOk;
                }
                gaC = Math.max(gaMax, VREC_K * refCap);
            }
        } else {
            double scale = inBand ? gFloor : ps;
            gaC = gaInv * scale;
        }

        // [E] Feedforward capacity update.
        double a = 1.0 - StrictMath.pow(1.0 - CALPHA, el / REF_S);
        double pTr = Math.max(PT_LO,
            Math.min(PT_HI, 1.0 - StrictMath.exp(-Math.max(1.0, nEma) * tg) + PT_PAD));
        if (ratio > 0) {
            capacity = a * cMeas + (1.0 - a) * capacity;
            if (pThr > pTr && !pShock && ratio < GC_R && usedf >= USED_ACT) {
                double w = Math.min(1.0, (pThr - pTr) / Math.max(PT_SPAN, PT_HI - pTr));
                capacity += Math.max(gcMin, gaInv) * w * mSc * el;
            }
        } else {
            double capUp = capacity * StrictMath.pow((1.0 + tgE) * StrictMath.exp(Math.max(u, 0.0)),
                el / REF_S);
            double addProbe = 0.0;
            if (usedf >= USED_FULL) {
                addProbe = gaC * mSc * el;
            }
            capacity = Math.max(capacity, Math.min(okrE, capUp)) + addProbe;
        }

        // [F] Velocity-form leaky PI and rate output.
        double pr = ratio;
        if (!inReb && u > BURST_U && pThr < BURST_P) {
            pr = Math.min(1.0, ratio + BURST_K * Math.max(0.0, ratio - BURST_R));
        }
        double e = pr - tgE;
        double de = 0.0;
        if (eprevValid) {
            de = e - eprev;
        }
        eprev = e;
        eprevValid = true;

        double du = -(KP * de + KI * e * el);
        if (du > 0.0 && usedf < USED_IDLE) {
            du = 0.0;
        }
        u = Math.max(U_MIN, Math.min(U_MAX, u * StrictMath.exp(-LEAK * el) + du));

        double nextR = Math.max(MIN_R, capacity * (1.0 + tgE) * StrictMath.exp(u));
        if (Double.isNaN(nextR) || Double.isInfinite(nextR)) {
            nextR = MIN_R;
        }
        r = nextR;
        missed = 0.0;
        lastRatio = ratio;

        lastMissed = preMissed;
        lastMSc = mSc;
        lastInBand = inBand;
        lastVrec = vrec;
        lastInReb = inReb;
        lastPShock = pShock;
        lastPrShock = prShock;
        return true;
    }

    /** Current send rate in permits per second. */
    double getRate() {
        return r;
    }

    /** Current capacity estimate {@code C} in permits per second. */
    double getCapacity() {
        return capacity;
    }

    /** Current PI state {@code u}. */
    double getControlU() {
        return u;
    }

    /** Throttle ratio of the last closed window. */
    double getLastWindowRatio() {
        return lastRatio;
    }

    double getProbeScale() {
        return ps;
    }

    boolean isCeilingValid() {
        return cmValid;
    }

    double getCeiling() {
        return cm;
    }

    double getCleanSeconds() {
        return cleanS;
    }

    double getLastMissed() {
        return lastMissed;
    }

    double getLastMSc() {
        return lastMSc;
    }

    boolean isLastInBand() {
        return lastInBand;
    }

    boolean isLastVrec() {
        return lastVrec;
    }

    boolean isLastInReb() {
        return lastInReb;
    }

    boolean isLastPShock() {
        return lastPShock;
    }

    boolean isLastPrShock() {
        return lastPrShock;
    }
}
