package com.thesis.dp;

import java.util.concurrent.ThreadLocalRandom;

public class LaplaceMechanism implements NoiseMechanism {

    private final double epsilon;

    public LaplaceMechanism(double epsilon) {
        this.epsilon = epsilon;
    }

    @Override
    public double addNoise(double trueValue, double sensitivity) {
        double scale = sensitivity / this.epsilon;

        return trueValue + generateLaplaceNoise(scale);
    }

    @Override
    public double getEpsilon() {
        return epsilon;
    }

    /**
     * Helper method to generate purely the noise value based on a specific scale.
     * 
     * @param scale The scale parameter (beta) for the Laplace distribution.
     * @return A random sample drawn from Lap(scale).
     */
    public static double generateLaplaceNoise(double scale) {
        if (scale <= 0.0) {
            return 0.0;
        }

        // Use ThreadLocalRandom to avoid object allocation and synchronization overhead
        double u = ThreadLocalRandom.current().nextDouble();
        // Exclude 0.0 to prevent Math.log(0) = -Infinity
        while (u == 0.0) {
            u = ThreadLocalRandom.current().nextDouble();
        }

        // Direct implementation of the Laplace Inverse Cumulative Distribution Function
        // This replaces 'new LaplaceDistribution().sample()'
        if (u < 0.5) {
            // Lap(0, b) = b * ln(2u) for u < 0.5
            return scale * Math.log(2.0 * u);
        } else {
            // Lap(0, b) = -b * ln(2 - 2u) for u >= 0.5
            return -scale * Math.log(2.0 - 2.0 * u);
        }
    }
}