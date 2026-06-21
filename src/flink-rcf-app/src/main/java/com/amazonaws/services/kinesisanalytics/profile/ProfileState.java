/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.profile;

import java.io.Serializable;

public class ProfileState implements Serializable {

    private static final long serialVersionUID = 1L;

    private StatisticsCalculator scoreStats;
    private AnomalyDurationTracker durationTracker;

    private long windowStart;
    private long windowEnd;
    private boolean windowClosed;

    public ProfileState() {
    }

    public ProfileState(double anomalyThreshold, long windowStart, long windowEnd) {
        this.scoreStats = new StatisticsCalculator();
        this.durationTracker = new AnomalyDurationTracker(anomalyThreshold);
        this.windowStart = windowStart;
        this.windowEnd = windowEnd;
        this.windowClosed = false;
    }

    public void add(AnomalyScoreEvent event) {
        scoreStats.add(event.getAnomalyScore());
        durationTracker.processEvent(event.getAnomalyScore(), event.getEventTime());
    }

    public StatisticsCalculator getScoreStats() {
        return scoreStats;
    }

    public void setScoreStats(StatisticsCalculator scoreStats) {
        this.scoreStats = scoreStats;
    }

    public AnomalyDurationTracker getDurationTracker() {
        return durationTracker;
    }

    public void setDurationTracker(AnomalyDurationTracker durationTracker) {
        this.durationTracker = durationTracker;
    }

    public long getWindowStart() {
        return windowStart;
    }

    public void setWindowStart(long windowStart) {
        this.windowStart = windowStart;
    }

    public long getWindowEnd() {
        return windowEnd;
    }

    public void setWindowEnd(long windowEnd) {
        this.windowEnd = windowEnd;
    }

    public boolean isWindowClosed() {
        return windowClosed;
    }

    public void setWindowClosed(boolean windowClosed) {
        this.windowClosed = windowClosed;
    }

    public void merge(ProfileState other) {
        if (other == null) {
            return;
        }
        this.scoreStats.merge(other.scoreStats);
        this.durationTracker.merge(other.durationTracker);
        if (other.windowStart < this.windowStart) {
            this.windowStart = other.windowStart;
        }
        if (other.windowEnd > this.windowEnd) {
            this.windowEnd = other.windowEnd;
        }
        this.windowClosed = this.windowClosed && other.windowClosed;
    }
}
