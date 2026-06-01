package com.thesis.operators;

import com.thesis.dp.LaplaceMechanism;

import org.apache.flink.api.common.functions.RuntimeContext;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;

/**
 * FCNT Event-DP binary-tree counting engine.
 *
 * Maintains O(log t) active nodes and emits a noisy running estimate.
 */
public class EventDPBinaryTreeOperator {

    private final double epsilon;
    private final double theta;

    private transient ValueState<Long> treeTState;
    private transient ValueState<Integer> ellState;
    private transient ValueState<Double> fCntBaseState;
    private transient MapState<Integer, Long> alphaState;
    private transient MapState<Integer, Double> alphaTildState;
    private transient int cachedSvtI = -1;
    private transient long cachedTau = -1;
    private transient double cachedNodeEps;

    public EventDPBinaryTreeOperator(double epsilon, double theta) {
        this.epsilon = epsilon;
        this.theta = theta;
    }

    public void open(RuntimeContext runtimeContext) {
        treeTState = runtimeContext.getState(new ValueStateDescriptor<>("tree-t", Types.LONG));
        ellState = runtimeContext.getState(new ValueStateDescriptor<>("tree-ell", Types.INT));
        fCntBaseState = runtimeContext.getState(new ValueStateDescriptor<>("tree-base", Types.DOUBLE));
        alphaState = runtimeContext.getMapState(new MapStateDescriptor<>("tree-alpha", Types.INT, Types.LONG));
        alphaTildState = runtimeContext.getMapState(new MapStateDescriptor<>("tree-alpha-tilde", Types.INT, Types.DOUBLE));
    }

    private void ensureCachedValues(int svtI, long tau) {
        if (svtI == cachedSvtI && tau == cachedTau) {
            return;
        }
        this.cachedSvtI = svtI;
        this.cachedTau = tau;

        this.cachedNodeEps = treeNodeEpsilon(svtI, tau);
    }

    public double advanceTreeAndGetNoisyCount(long eventCount, int svtI, long tau) throws Exception {
        ensureCachedValues(svtI, tau);
        long t = valueOrDefault(treeTState.value(), 0L) + 1L;
        int ell = valueOrDefault(ellState.value(), 0);
        double fCntBase = valueOrDefault(fCntBaseState.value(), 0.0);

        // Detect period transition [2^ell, 2^(ell+1)-1] using integer bit arithmetic.
        int requiredEll = 63 - Long.numberOfLeadingZeros(t);
        if (requiredEll > ell) {
            // Roll up final noisy node of the completed period into the base accumulator.
            if (alphaTildState.contains(ell)) {
                fCntBase += alphaTildState.get(ell);
            }
            alphaState.clear();
            alphaTildState.clear();
            ell = requiredEll;
        }

        long currentPeriodStart = (1L << ell);
        long k = t - currentPeriodStart + 1;

        // Tree update level i is the index of the least-significant 1-bit in k.
        int i = Long.numberOfTrailingZeros(k);

        // Compute exact partial sum alpha_i (eventCount may include add-back bulk).
        long alphaI = eventCount;
        for (int j = 0; j < i; j++) {
            if (alphaState.contains(j)) {
                alphaI += alphaState.get(j);
            }
        }
        alphaState.put(i, alphaI);

        // Add Laplace noise with node-scale epsilon_i / tau.
        double nodeEpsilon = cachedNodeEps;
        double noisy = alphaI + LaplaceMechanism.generateLaplaceNoise(1.0 / nodeEpsilon);
        alphaTildState.put(i, noisy);

        // Lower levels are consumed by level i merge.
        for (int j = 0; j < i; j++) {
            alphaState.remove(j);
            alphaTildState.remove(j);
        }

        // Reconstruct current noisy estimate from base + active nodes selected by bits of k.
        double currentNoisyEstimate = fCntBase;
        for (int j = 0; j <= ell; j++) {
            if ((k & (1L << j)) != 0 && alphaTildState.contains(j)) { // if the j-th bit of k is 1
                currentNoisyEstimate += alphaTildState.get(j);
            }
        }

        treeTState.update(t);
        ellState.update(ell);
        fCntBaseState.update(fCntBase);

        return currentNoisyEstimate;
    }

    private double treeNodeEpsilon(int svtI, long tau) {
        // `epsilon` here is already the tree budget (passed from the top-level operator).
        double treeBudget = epsilon;
        double epsI = treeBudget * theta * Math.pow(3.0, theta) / Math.pow(svtI + 4.0, 1.0 + theta);
        return epsI / (double) tau;
    }

    private static long valueOrDefault(Long value, long fallback) {
        return value == null ? fallback : value;
    }

    private static int valueOrDefault(Integer value, int fallback) {
        return value == null ? fallback : value;
    }

    private static double valueOrDefault(Double value, double fallback) {
        return value == null ? fallback : value;
    }
}
