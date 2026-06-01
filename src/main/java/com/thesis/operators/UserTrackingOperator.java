package com.thesis.operators;

import org.apache.flink.api.common.functions.RuntimeContext;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;

/**
 * FCNT user-tracking engine.
 *
 * Responsibilities:
 * 1) Keep per-user total/truncated counts
 * 2) Apply truncation against current tau
 * 3) Release buffered events when tau doubles (add-back)
 */
public class UserTrackingOperator {

    private transient MapState<String, Long> totalEventsByUser;
    private transient MapState<String, Long> truncatedEventsByUser;

    public void open(RuntimeContext runtimeContext) {
        totalEventsByUser = runtimeContext.getMapState(
                new MapStateDescriptor<>("total-by-user", Types.STRING, Types.LONG));
        truncatedEventsByUser = runtimeContext.getMapState(
                new MapStateDescriptor<>("trunc-by-user", Types.STRING, Types.LONG));
    }

    public UserUpdateResult processEvent(String userId, long tau, long usersOverTau) throws Exception {
        long userTotal = valueOrDefault(totalEventsByUser.get(userId), 0L) + 1L;
        long userTruncated = valueOrDefault(truncatedEventsByUser.get(userId), 0L);

        long acceptedCount = 0L;
        long truncatedIncrement = 0L;
        if (userTotal <= tau) {
            // User still under threshold: this event is accepted by the tree counter.
            acceptedCount = 1L;
        } else {
            // User exceeded tau: buffer as truncated and signal first exceedance via usersOverTau.
            userTruncated += 1L;
            truncatedIncrement = 1L;
            if (userTotal == tau + 1L) {
                usersOverTau += 1L;
            }
        }

        totalEventsByUser.put(userId, userTotal);
        truncatedEventsByUser.put(userId, userTruncated);

        return new UserUpdateResult(acceptedCount, usersOverTau, truncatedIncrement, userTotal);
    }

    public long releaseAddBackOnTauIncrease(long oldTau, long newTau) throws Exception {
        long addBackCount = 0L;
        // New tau gives each user additional room that can be released from their buffer.
        long headroom = newTau - oldTau;

        java.util.List<String> usersSnapshot = new java.util.ArrayList<>();
        for (String uid : truncatedEventsByUser.keys()) {
            usersSnapshot.add(uid);
        }

        for (String uid : usersSnapshot) {
            long trunc = valueOrDefault(truncatedEventsByUser.get(uid), 0L);
            if (trunc <= 0L) {
                continue;
            }

            long release = Math.min(headroom, trunc);
            if (release > 0L) {
                addBackCount += release;
                long remaining = trunc - release;
                if (remaining > 0L) {
                    truncatedEventsByUser.put(uid, remaining);
                } else {
                    truncatedEventsByUser.remove(uid);
                }
            }
        }

        return addBackCount;
    }

    public long recomputeUsersOverTau(long tau) throws Exception {
        // Recompute from totals to stay consistent after tau changes and bulk add-back.
        long count = 0L;
        for (String uid : totalEventsByUser.keys()) {
            long total = valueOrDefault(totalEventsByUser.get(uid), 0L);
            if (total > tau) {
                count += 1L;
            }
        }
        return count;
    }

    private static long valueOrDefault(Long value, long fallback) {
        return value == null ? fallback : value;
    }

    public static class UserUpdateResult {
        public final long acceptedCount;
        public final long usersOverTau;
        public final long truncatedIncrement;
        public final long userTotalAfterEvent;

        public UserUpdateResult(long acceptedCount, long usersOverTau, long truncatedIncrement,
                                long userTotalAfterEvent) {
            this.acceptedCount = acceptedCount;
            this.usersOverTau = usersOverTau;
            this.truncatedIncrement = truncatedIncrement;
            this.userTotalAfterEvent = userTotalAfterEvent;
        }
    }
}
