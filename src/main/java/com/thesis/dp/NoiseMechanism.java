package com.thesis.dp;

import java.io.Serializable;

public interface NoiseMechanism extends Serializable {

    
    /**
    * Adds noise to the true value based on the sensitivity and the instance's epsilon.
    * @param trueValue The exact, un-noised aggregate.
    * @param sensitivity The global sensitivity of the query.
    * @return The DP-protected value.
    */
    double addNoise(double trueValue, double sensitivity);

    
    /**
    * Retrieves the epsilon value used by this mechanism.
    * @return The epsilon privacy budget.
    */
    double getEpsilon();
}