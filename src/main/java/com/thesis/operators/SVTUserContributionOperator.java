package com.thesis.operators;

import com.thesis.dp.LaplaceMechanism;

import org.apache.flink.api.common.functions.RuntimeContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;

/**
 * FCNT SVT engine implementing the Sparse Vector trigger used for tau doubling.
 *
 * Tracks:
 * 1) SVT index i
 * 2) Current tau
 * 3) Users currently over tau
 * 4) Noisy threshold (eta-tilde)
 */
public class SVTUserContributionOperator {

    private final double epsilon;
    private final double beta;
    private final double theta;

    private transient ValueState<Integer> svtIndexState;
    private transient ValueState<Long> tauState;
    private transient ValueState<Long> usersOverTauState;
    private transient ValueState<Double> noisyThresholdState;
    private transient int cachedSvtI = -1;
    private transient double cachedEpsI;
    private transient double cachedDiscount1;

    public SVTUserContributionOperator(double epsilon, double beta, double theta) {
        this.epsilon = epsilon;
        this.beta = beta;
        this.theta = theta;
    }

    public void open(RuntimeContext runtimeContext) {
        svtIndexState = runtimeContext.getState(new ValueStateDescriptor<>("svt-i", Types.INT));
        tauState = runtimeContext.getState(new ValueStateDescriptor<>("tau", Types.LONG));
        usersOverTauState = runtimeContext.getState(new ValueStateDescriptor<>("users-over-tau", Types.LONG));
        noisyThresholdState = runtimeContext.getState(new ValueStateDescriptor<>("svt-threshold", Types.DOUBLE));
    }

    public SVTState loadOrInitialize(long initialTau) throws Exception {
        int svtI = valueOrDefault(svtIndexState.value(), 0);
        long tau = valueOrDefault(tauState.value(), initialTau);
        long usersOverTau = valueOrDefault(usersOverTauState.value(), 0L);

        Double savedThreshold = noisyThresholdState.value();
        // New SVT instance starts with threshold noise Laplace(2 / eps_i).
        double noisyThreshold = savedThreshold == null
                ? LaplaceMechanism.generateLaplaceNoise(2.0 / svtEpsilonI(svtI))
                : savedThreshold;

        if (savedThreshold == null) {
            noisyThresholdState.update(noisyThreshold);
            svtIndexState.update(svtI);
            tauState.update(tau);
            usersOverTauState.update(usersOverTau);
        }

        return new SVTState(svtI, tau, usersOverTau, noisyThreshold);
    }

    private void ensureCachedValues(int svtI) {
        if (svtI == cachedSvtI) {
            return;
        }
        this.cachedSvtI = svtI;
        this.cachedEpsI = svtEpsilonI(svtI);
        double betaI = svtBetaI(svtI);
        this.cachedDiscount1 = (6.0 / cachedEpsI) * Math.log(2.0 / betaI);

    }

    public boolean shouldTriggerSvt(long usersOverTau, long t, int svtI, double noisyThreshold) {
        ensureCachedValues(svtI);// we do this to reduce the number of pow and log calls, which are expensive.

        // Equation (1) discounts from the paper.
        double epsI = cachedEpsI;
        double discount1 = cachedDiscount1;
        double discount2 = (8.0 / epsI) * Math.log(t + 1.0);

        // Query noise Laplace(4 / eps_i) as in Algorithm 4.
        double noisyQuery = (usersOverTau - discount1 - discount2) + LaplaceMechanism.generateLaplaceNoise(4.0 / epsI);

        return noisyQuery > noisyThreshold;
    }

    public double generateNoisyThresholdForIndex(int svtI) {
        ensureCachedValues(svtI);
        return LaplaceMechanism.generateLaplaceNoise(2.0 / svtEpsilonI(svtI));
    }

    public void updateState(int svtI, long tau, long usersOverTau, double noisyThreshold) throws Exception {
        svtIndexState.update(svtI);
        tauState.update(tau);
        usersOverTauState.update(usersOverTau);
        noisyThresholdState.update(noisyThreshold);
    }

    private double svtEpsilonI(int i) {
        // Appendix C.A practical budget split for i-th SVT instance.
        // Shift in the values because we use 0-based i in code but the paper describes 1-based i.
        // `epsilon` here is already the SVT budget (passed from the top-level operator).
        double svtBudget = epsilon;
        return svtBudget * theta * Math.pow(3.0, theta) / Math.pow(i + 4.0, 1.0 + theta);
    }

    private double svtBetaI(int i) {
        // beta_i = (beta / 2) / (i + 2)^2 with 0-based i.
        double svtBeta = beta / 2.0;
        return svtBeta / Math.pow(i + 2.0, 2.0);
    }

    private static long valueOrDefault(Long value, long fallback) {
        return value == null ? fallback : value;
    }

    private static int valueOrDefault(Integer value, int fallback) {
        return value == null ? fallback : value;
    }

    public static class SVTState {
        public final int svtI;
        public final long tau;
        public final long usersOverTau;
        public final double noisyThreshold;

        public SVTState(int svtI, long tau, long usersOverTau, double noisyThreshold) {
            this.svtI = svtI;
            this.tau = tau;
            this.usersOverTau = usersOverTau;
            this.noisyThreshold = noisyThreshold;
        }
    }
}