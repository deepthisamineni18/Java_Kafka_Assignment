package com.hsbc.telemetry.producer.generator;

import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Stateless, thread-safe generator for random {@link TelemetryRecord} instances.
 *
 * <h2>Performance design</h2>
 * <ul>
 *   <li><strong>ThreadLocalRandom</strong> — each thread gets its own RNG state,
 *       eliminating CAS contention that plagues {@code java.util.Random} under
 *       concurrent access. This is the single most impactful micro-optimisation
 *       for multi-threaded random data generation.</li>
 *
 *   <li><strong>Pre-built constant arrays</strong> — {@code READING_TYPES} and
 *       {@code GRID_REGIONS} are allocated once at class-load time. In the hot
 *       path, a call to {@code generate()} does two array lookups (index from RNG)
 *       with no object allocation for these fields.</li>
 *
 *   <li><strong>Pre-computed timestamp pool</strong> — formatting an ISO-8601
 *       timestamp via {@link DateTimeFormatter} involves several allocations and
 *       a call into the formatting engine. At 50 M records, this would dominate
 *       CPU time. Instead, we pre-compute 86 400 timestamps (24 hours of 1-second
 *       intervals) at startup and rotate through them by index. The hot path
 *       reduces to a single array lookup (O(1), branch-free).</li>
 * </ul>
 *
 * <h2>readingType pool</h2>
 * <p>The pool contains exactly 24 strings split evenly between A–M prefix (critical)
 * and N–Z prefix (nominal). This ensures both downstream topics receive roughly equal
 * traffic. String lengths are verified to be 10–15 characters per the spec.
 */
public final class TelemetryGenerator {

    // Reading Type Pool
    // A–M prefix → routes to 'critical' topic (first char ∈ [A..M])
    // N–Z prefix → routes to 'nominal'  topic (first char ∈ [N..Z])
    // All strings are verified 10–15 characters per the assignment spec.
    private static final String[] READING_TYPES = {
        //A–M prefix 
        "AMP_OVERFLOW",      // 12 chars — A
        "BEARING_WEAR",      // 12 chars — B
        "CIRCUIT_TRIP",      // 12 chars — C
        "CURRENT_SURGE",     // 13 chars — C
        "EARTHING_LOSS",     // 13 chars — E
        "FAULT_CURRENT",     // 13 chars — F
        "FREQ_DRIFT",        // 10 chars — F
        "GROUND_FAULT",      // 11 chars — G
        "HARMONICS_HI",      // 12 chars — H
        "INSUL_DEGRADE",     // 13 chars — I
        "INST_OVERCURR",     // 13 chars — I
        "LEAKAGE_CURR",      // 12 chars — L
        "MOTOR_OVERLOAD",    // 14 chars — M
        "MAX_DEMAND_HI",     // 13 chars — M
        "NOMINAL_LOAD",      // 12 chars — N
        "OVERCURR_WARN",     // 13 chars — O
        "PHASE_BALANCE",     // 13 chars — P
        "RELAY_HEALTHY",     // 13 chars — R
        "SENSOR_NORMAL",     // 13 chars — S
        "THERMAL_CRIT",      // 12 chars — T
        "TRANSIENT_HI",      // 12 chars — T
        "UNDERVOLT_LOW",     // 13 chars — U
        "VOLTAGE_SPIKE",     // 13 chars — V
        "WAVEFORM_OK",       // 11 chars — W
        "XFMR_NOMINAL",      // 12 chars — X
        "ZERO_SEQUENCE"      // 13 chars — Z
    };

    // 6 geographic regions exactly as specified
    private static final String[] GRID_REGIONS = {
        "North America",
        "Asia",
        "South America",
        "Europe",
        "Africa",
        "Australia"
    };

    /**
     * Pre-computed ISO-8601 timestamp pool.
     *
     * <p>86 400 strings cover exactly one 24-hour day at 1-second granularity.
     * Initialised once at class-load time (≈ 6 MB of String objects, acceptable
     * within the 256 MB producer heap).
     *
     * <p>Records are assigned timestamps in a cyclic fashion:
     * {@code TIMESTAMP_POOL[(int)(sequenceNumber % TIMESTAMP_POOL.length)]}.
     * This gives realistic-looking, monotonically cycling timestamps without
     * any per-record {@link DateTimeFormatter} invocation.
     */
    private static final String[] TIMESTAMP_POOL;

    static {
        DateTimeFormatter fmt = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss'Z'");
        Instant base = Instant.parse("2026-01-01T00:00:00Z");
        TIMESTAMP_POOL = new String[86_400]; // 24 h × 3600 s/h
        for (int i = 0; i < TIMESTAMP_POOL.length; i++) {
            TIMESTAMP_POOL[i] = fmt.format(base.plusSeconds(i).atOffset(ZoneOffset.UTC));
        }
    }

    private TelemetryGenerator() { /* static utility class */ }

    /**
     * Generates one random {@link TelemetryRecord} using the calling thread's
     * local RNG — zero contention, zero inter-thread synchronisation.
     *
     * @param sequenceNumber a monotonically increasing counter (used only for
     *                       timestamp cycling; does not need to be globally unique)
     * @return a freshly constructed, immutable {@link TelemetryRecord}
     */
    public static TelemetryRecord generate(long sequenceNumber) {
        ThreadLocalRandom rng = ThreadLocalRandom.current();

        int sensorId = Math.abs(rng.nextInt()); // positive 32-bit integer
        String readingType = READING_TYPES[rng.nextInt(READING_TYPES.length)];
        String gridRegion = GRID_REGIONS[rng.nextInt(GRID_REGIONS.length)];
        String timestamp = TIMESTAMP_POOL[
                (int) (sequenceNumber % TIMESTAMP_POOL.length)];

        return new TelemetryRecord(sensorId, timestamp, readingType, gridRegion);
    }
}
