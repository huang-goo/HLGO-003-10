/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.profile;

import java.util.HashMap;
import java.util.Map;
import java.util.TreeMap;

public class AnomalyProfile {
    private String profileKey;
    private String granularity;
    private String factory;
    private String entityId;
    private String measureGroup;
    private long windowStart;
    private long windowEnd;

    private long count;
    private double sum;
    private double min;
    private double max;
    private double mean;
    private double variance;
    private double stdDev;

    private double p50;
    private double p75;
    private double p90;
    private double p95;
    private double p99;

    private double skewness;
    private double kurtosis;

    private long anomalyCount;
    private double anomalyRatio;
    private long totalAnomalyDurationMs;
    private int anomalyEventCount;
    private double maxAnomalyScore;
    private long maxAnomalyStartTime;

    private Map<Double, Long> scoreDistribution;
    private Map<String, Double> measureStats;

    public AnomalyProfile() {
        this.scoreDistribution = new TreeMap<>();
        this.measureStats = new HashMap<>();
        this.min = Double.MAX_VALUE;
        this.max = Double.MIN_VALUE;
    }

    public String getProfileKey() {
        return profileKey;
    }

    public void setProfileKey(String profileKey) {
        this.profileKey = profileKey;
    }

    public String getGranularity() {
        return granularity;
    }

    public void setGranularity(String granularity) {
        this.granularity = granularity;
    }

    public String getFactory() {
        return factory;
    }

    public void setFactory(String factory) {
        this.factory = factory;
    }

    public String getEntityId() {
        return entityId;
    }

    public void setEntityId(String entityId) {
        this.entityId = entityId;
    }

    public String getMeasureGroup() {
        return measureGroup;
    }

    public void setMeasureGroup(String measureGroup) {
        this.measureGroup = measureGroup;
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

    public long getCount() {
        return count;
    }

    public void setCount(long count) {
        this.count = count;
    }

    public double getSum() {
        return sum;
    }

    public void setSum(double sum) {
        this.sum = sum;
    }

    public double getMin() {
        return min;
    }

    public void setMin(double min) {
        this.min = min;
    }

    public double getMax() {
        return max;
    }

    public void setMax(double max) {
        this.max = max;
    }

    public double getMean() {
        return mean;
    }

    public void setMean(double mean) {
        this.mean = mean;
    }

    public double getVariance() {
        return variance;
    }

    public void setVariance(double variance) {
        this.variance = variance;
    }

    public double getStdDev() {
        return stdDev;
    }

    public void setStdDev(double stdDev) {
        this.stdDev = stdDev;
    }

    public double getP50() {
        return p50;
    }

    public void setP50(double p50) {
        this.p50 = p50;
    }

    public double getP75() {
        return p75;
    }

    public void setP75(double p75) {
        this.p75 = p75;
    }

    public double getP90() {
        return p90;
    }

    public void setP90(double p90) {
        this.p90 = p90;
    }

    public double getP95() {
        return p95;
    }

    public void setP95(double p95) {
        this.p95 = p95;
    }

    public double getP99() {
        return p99;
    }

    public void setP99(double p99) {
        this.p99 = p99;
    }

    public double getSkewness() {
        return skewness;
    }

    public void setSkewness(double skewness) {
        this.skewness = skewness;
    }

    public double getKurtosis() {
        return kurtosis;
    }

    public void setKurtosis(double kurtosis) {
        this.kurtosis = kurtosis;
    }

    public long getAnomalyCount() {
        return anomalyCount;
    }

    public void setAnomalyCount(long anomalyCount) {
        this.anomalyCount = anomalyCount;
    }

    public double getAnomalyRatio() {
        return anomalyRatio;
    }

    public void setAnomalyRatio(double anomalyRatio) {
        this.anomalyRatio = anomalyRatio;
    }

    public long getTotalAnomalyDurationMs() {
        return totalAnomalyDurationMs;
    }

    public void setTotalAnomalyDurationMs(long totalAnomalyDurationMs) {
        this.totalAnomalyDurationMs = totalAnomalyDurationMs;
    }

    public int getAnomalyEventCount() {
        return anomalyEventCount;
    }

    public void setAnomalyEventCount(int anomalyEventCount) {
        this.anomalyEventCount = anomalyEventCount;
    }

    public double getMaxAnomalyScore() {
        return maxAnomalyScore;
    }

    public void setMaxAnomalyScore(double maxAnomalyScore) {
        this.maxAnomalyScore = maxAnomalyScore;
    }

    public long getMaxAnomalyStartTime() {
        return maxAnomalyStartTime;
    }

    public void setMaxAnomalyStartTime(long maxAnomalyStartTime) {
        this.maxAnomalyStartTime = maxAnomalyStartTime;
    }

    public Map<Double, Long> getScoreDistribution() {
        return scoreDistribution;
    }

    public void setScoreDistribution(Map<Double, Long> scoreDistribution) {
        this.scoreDistribution = scoreDistribution;
    }

    public Map<String, Double> getMeasureStats() {
        return measureStats;
    }

    public void setMeasureStats(Map<String, Double> measureStats) {
        this.measureStats = measureStats;
    }
}
