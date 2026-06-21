/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.profile;

import java.io.Serializable;

public class AnomalyDurationTracker implements Serializable {

    private static final long serialVersionUID = 1L;

    private final double anomalyThreshold;

    private long totalAnomalyDurationMs = 0;
    private int anomalyEventCount = 0;
    private long anomalyCount = 0;
    private double maxAnomalyScore = 0.0;
    private long maxAnomalyStartTime = 0;

    private boolean inAnomaly = false;
    private long currentAnomalyStartTime = 0;
    private long currentAnomalyMaxScoreTime = 0;
    private double currentAnomalyMaxScore = 0.0;
    private long lastEventTime = 0;

    public AnomalyDurationTracker(double anomalyThreshold) {
        this.anomalyThreshold = anomalyThreshold;
    }

    public void processEvent(double score, long eventTime) {
        if (eventTime < lastEventTime) {
            handleOutOfOrderEvent(score, eventTime);
            return;
        }

        lastEventTime = eventTime;

        if (score > maxAnomalyScore) {
            maxAnomalyScore = score;
            maxAnomalyStartTime = eventTime;
        }

        boolean isAnomaly = score >= anomalyThreshold;

        if (isAnomaly) {
            anomalyCount++;

            if (!inAnomaly) {
                inAnomaly = true;
                currentAnomalyStartTime = eventTime;
                currentAnomalyMaxScore = score;
                currentAnomalyMaxScoreTime = eventTime;
                anomalyEventCount++;
            } else {
                if (score > currentAnomalyMaxScore) {
                    currentAnomalyMaxScore = score;
                    currentAnomalyMaxScoreTime = eventTime;
                }
            }
        } else {
            if (inAnomaly) {
                totalAnomalyDurationMs += (eventTime - currentAnomalyStartTime);
                inAnomaly = false;
                currentAnomalyMaxScore = 0.0;
                currentAnomalyMaxScoreTime = 0;
            }
        }
    }

    private void handleOutOfOrderEvent(double score, long eventTime) {
        boolean isAnomaly = score >= anomalyThreshold;
        if (isAnomaly) {
            anomalyCount++;
        }
        if (score > maxAnomalyScore) {
            maxAnomalyScore = score;
            maxAnomalyStartTime = eventTime;
        }
    }

    public void finalizeWindow(long windowEndTime) {
        if (inAnomaly) {
            totalAnomalyDurationMs += (windowEndTime - currentAnomalyStartTime);
            inAnomaly = false;
        }
    }

    public long getTotalAnomalyDurationMs() {
        return totalAnomalyDurationMs;
    }

    public int getAnomalyEventCount() {
        return anomalyEventCount;
    }

    public long getAnomalyCount() {
        return anomalyCount;
    }

    public double getMaxAnomalyScore() {
        return maxAnomalyScore;
    }

    public long getMaxAnomalyStartTime() {
        return maxAnomalyStartTime;
    }

    public double getAnomalyRatio(long totalCount) {
        return totalCount > 0 ? (double) anomalyCount / totalCount : 0.0;
    }

    public boolean isInAnomaly() {
        return inAnomaly;
    }

    public long getCurrentAnomalyStartTime() {
        return currentAnomalyStartTime;
    }

    public double getCurrentAnomalyMaxScore() {
        return currentAnomalyMaxScore;
    }

    public void merge(AnomalyDurationTracker other) {
        this.totalAnomalyDurationMs += other.totalAnomalyDurationMs;
        this.anomalyEventCount += other.anomalyEventCount;
        this.anomalyCount += other.anomalyCount;

        if (other.maxAnomalyScore > this.maxAnomalyScore) {
            this.maxAnomalyScore = other.maxAnomalyScore;
            this.maxAnomalyStartTime = other.maxAnomalyStartTime;
        }

        if (other.inAnomaly) {
            if (!this.inAnomaly) {
                this.inAnomaly = true;
                this.currentAnomalyStartTime = other.currentAnomalyStartTime;
                this.currentAnomalyMaxScore = other.currentAnomalyMaxScore;
                this.currentAnomalyMaxScoreTime = other.currentAnomalyMaxScoreTime;
            } else {
                if (other.currentAnomalyStartTime < this.currentAnomalyStartTime) {
                    this.currentAnomalyStartTime = other.currentAnomalyStartTime;
                }
                if (other.currentAnomalyMaxScore > this.currentAnomalyMaxScore) {
                    this.currentAnomalyMaxScore = other.currentAnomalyMaxScore;
                    this.currentAnomalyMaxScoreTime = other.currentAnomalyMaxScoreTime;
                }
            }
        }

        if (other.lastEventTime > this.lastEventTime) {
            this.lastEventTime = other.lastEventTime;
        }
    }
}
