package com.thesis.operators;

import com.thesis.model.StreamingEvent;

import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

/**
 * Unified continual-counting operator following Algorithm 3/4/5 in the paper.
 *
 * This operator keeps a single coherent state machine for:
 * 1) User truncation + add-back
 * 2) SVT-based tau estimation
 * 3) Event-DP binary-tree counting
 *
 * It avoids branch divergence between multiple operator pipelines by handling
 * all steps in one place.
 */
public class FcntUserDPOperator
        extends KeyedProcessFunction<String, StreamingEvent, FcntUserDPOperator.DPRelease> {

    public static class DPRelease {
        public String queryKey;
        public long t;
        public double noisyCount;
        public long tau;
        public int svtEpochI;
        public long exactCount;
        public long effectiveCount;
        public long cumulativeTruncatedCount;
        public long kappaDt;
        public long avgEmitTs;

        public DPRelease() {
        }

        public DPRelease(String queryKey, long t, double noisyCount, long tau,
                         int svtEpochI, long exactCount, long effectiveCount,
                         long cumulativeTruncatedCount, long kappaDt) {
            this.queryKey = queryKey;
            this.t = t;
            this.noisyCount = noisyCount;
            this.tau = tau;
            this.svtEpochI = svtEpochI;
            this.exactCount = exactCount;
            this.effectiveCount = effectiveCount;
            this.cumulativeTruncatedCount = cumulativeTruncatedCount;
            this.kappaDt = kappaDt;
            this.avgEmitTs = 0L;
        }

        public DPRelease(String queryKey, long t, double noisyCount, long tau,
                         int svtEpochI, long exactCount, long effectiveCount,
                         long cumulativeTruncatedCount, long kappaDt, long avgEmitTs) {
            this.queryKey = queryKey;
            this.t = t;
            this.noisyCount = noisyCount;
            this.tau = tau;
            this.svtEpochI = svtEpochI;
            this.exactCount = exactCount;
            this.effectiveCount = effectiveCount;
            this.cumulativeTruncatedCount = cumulativeTruncatedCount;
            this.kappaDt = kappaDt;
            this.avgEmitTs = avgEmitTs;
        }

        @Override
        public String toString() {
            return "DPRelease{" +
                    "queryKey='" + queryKey + '\'' +
                    ", " +
                    "t=" + t +
                    ", noisyCount=" + String.format("%.0f", noisyCount) +
                    ", tau=" + tau +
                    ", svtEpochI=" + svtEpochI +
                    ", exactCount=" + exactCount +
                    ", effectiveCount=" + effectiveCount +
                    ", cumulativeTruncatedCount=" + cumulativeTruncatedCount +
                    ", kappaDt=" + kappaDt +
                    ", avgEmitTs=" + avgEmitTs +
                    '}';
        }
    }

    private final double epsSvt;
    private final double epsTree;
    private final double beta;
    private final double theta;
    private final long initialTau;
    private final long releaseEvery;

    // Global stream clock (true time steps in D_t)
    private transient ValueState<Long> rawTState;

    // Last emitted noisy count value
    private transient ValueState<Double> lastNoisyCountState;

    // Cumulative accepted + add-back events used as tree signal
    private transient ValueState<Long> cumulativeEffectiveCountState;

    // Cumulative events truncated because user total exceeded tau
    private transient ValueState<Long> cumulativeTruncatedCountState;

    // Hardness metric kappa(D_t): max items from any single user up to time t.
    private transient ValueState<Long> kappaState;

    // Latency tracking: sum of emitTs and count for averaging
    private transient ValueState<Long> emitTsSumState;
    private transient ValueState<Long> batchCountState;

    private transient SVTUserContributionOperator svtEngine;
    private transient UserTrackingOperator userTrackingEngine;
    private transient EventDPBinaryTreeOperator treeEngine;

    public FcntUserDPOperator(double epsSvt, double epsTree, double beta, double theta, long initialTau, long releaseEvery) {
        this.epsSvt = epsSvt;
        this.epsTree = epsTree;
        this.beta = beta;
        this.theta = theta;
        this.initialTau = initialTau;
        this.releaseEvery = releaseEvery;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        rawTState = getRuntimeContext().getState(new ValueStateDescriptor<>("raw-t", Types.LONG));
        lastNoisyCountState = getRuntimeContext().getState(new ValueStateDescriptor<>("last-noisy", Types.DOUBLE));
        cumulativeEffectiveCountState = getRuntimeContext().getState(
            new ValueStateDescriptor<>("cum-effective-count", Types.LONG));
        cumulativeTruncatedCountState = getRuntimeContext().getState(
            new ValueStateDescriptor<>("cum-truncated-count", Types.LONG));
        kappaState = getRuntimeContext().getState(
            new ValueStateDescriptor<>("kappa-dt", Types.LONG));
        emitTsSumState = getRuntimeContext().getState(new ValueStateDescriptor<>("emitTs-sum", Types.LONG));
        batchCountState = getRuntimeContext().getState(new ValueStateDescriptor<>("batch-count", Types.LONG));

        svtEngine = new SVTUserContributionOperator(epsSvt, beta, theta);
        svtEngine.open(getRuntimeContext());

        userTrackingEngine = new UserTrackingOperator();
        userTrackingEngine.open(getRuntimeContext());

        treeEngine = new EventDPBinaryTreeOperator(epsTree, theta);
        treeEngine.open(getRuntimeContext());
    }

    @Override
    public void processElement(StreamingEvent event, Context ctx, Collector<DPRelease> out) throws Exception {
        long t = valueOrDefault(rawTState.value(), 0L) + 1L;
        rawTState.update(t);

        if (t % 1_000L == 0L) {
            System.out.printf("Processed %,d events%n", t);
        }

        long emitTsSum = valueOrDefault(emitTsSumState.value(), 0L) + event.emitTs;
        long batchCount = valueOrDefault(batchCountState.value(), 0L) + 1L;
        emitTsSumState.update(emitTsSum);
        batchCountState.update(batchCount);

        SVTUserContributionOperator.SVTState svtState = svtEngine.loadOrInitialize(initialTau);
        int svtI = svtState.svtI;
        long tau = svtState.tau;
        long usersOverTau = svtState.usersOverTau;
        double noisyThreshold = svtState.noisyThreshold;

        UserTrackingOperator.UserUpdateResult userUpdate =
                userTrackingEngine.processEvent(event.userId, tau, usersOverTau);
        long acceptedCount = userUpdate.acceptedCount;
        usersOverTau = userUpdate.usersOverTau;
        long truncatedIncrement = userUpdate.truncatedIncrement;

        long kappaDt = Math.max(valueOrDefault(kappaState.value(), 0L), userUpdate.userTotalAfterEvent);
        kappaState.update(kappaDt);

        long addBackCount = 0L;

        while (svtEngine.shouldTriggerSvt(usersOverTau, t, svtI, noisyThreshold)) {
            long oldTau = tau;
            tau = oldTau * 2L;
            svtI += 1;

            addBackCount += userTrackingEngine.releaseAddBackOnTauIncrease(oldTau, tau);
            usersOverTau = userTrackingEngine.recomputeUsersOverTau(tau);
            noisyThreshold = svtEngine.generateNoisyThresholdForIndex(svtI);
        }
        svtEngine.updateState(svtI, tau, usersOverTau, noisyThreshold);

        long effectiveCount = acceptedCount + addBackCount;

        long cumulativeEffectiveCount = valueOrDefault(cumulativeEffectiveCountState.value(), 0L) + effectiveCount;
        cumulativeEffectiveCountState.update(cumulativeEffectiveCount);

        long cumulativeTruncatedCount = valueOrDefault(cumulativeTruncatedCountState.value(), 0L) + truncatedIncrement;
        cumulativeTruncatedCountState.update(cumulativeTruncatedCount);

        Double lastNoisy = lastNoisyCountState.value();
        if (lastNoisy == null) {
            lastNoisy = 0.0;
        }

        if (effectiveCount > 0) {
            lastNoisy = treeEngine.advanceTreeAndGetNoisyCount(effectiveCount, svtI, tau);
            lastNoisyCountState.update(lastNoisy);
        }

        if (releaseEvery <= 1L || (t % releaseEvery == 0L)) {
            long avgEmitTs = batchCount > 0 ? emitTsSum / batchCount : 0L;
            double integerNoisyCount = Math.rint(lastNoisy);
            out.collect(new DPRelease(
                    ctx.getCurrentKey(),
                    t,
                integerNoisyCount,
                    tau,
                    svtI,
                    t,
                    cumulativeEffectiveCount,
                    cumulativeTruncatedCount,
                    kappaDt,
                    avgEmitTs));
            emitTsSumState.clear();
            batchCountState.clear();
        }
    }

    private static long valueOrDefault(Long value, long fallback) {
        return value == null ? fallback : value;
    }

}
