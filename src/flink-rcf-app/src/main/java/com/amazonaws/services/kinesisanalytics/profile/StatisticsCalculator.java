/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.profile;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

public class StatisticsCalculator implements Serializable {

    private static final long serialVersionUID = 1L;

    private long count = 0;
    private double min = Double.MAX_VALUE;
    private double max = Double.MIN_VALUE;
    private double sum = 0.0;

    private double mean = 0.0;
    private double m2 = 0.0;
    private double m3 = 0.0;
    private double m4 = 0.0;

    private final ReservoirSampler reservoirSampler;

    public StatisticsCalculator() {
        this(10000);
    }

    public StatisticsCalculator(int reservoirSize) {
        this.reservoirSampler = new ReservoirSampler(reservoirSize);
    }

    public void add(double value) {
        count++;
        sum += value;

        if (value < min) {
            min = value;
        }
        if (value > max) {
            max = value;
        }

        double delta = value - mean;
        double deltaN = delta / count;
        double deltaN2 = deltaN * deltaN;
        double term1 = delta * deltaN * (count - 1);

        mean += deltaN;

        m4 += term1 * deltaN2 * (count * count - 3 * count + 3)
                + 6 * deltaN2 * m2
                - 4 * deltaN * m3;

        m3 += term1 * deltaN * (count - 2)
                - 3 * deltaN * m2;

        m2 += term1;

        reservoirSampler.add(value);
    }

    public long getCount() {
        return count;
    }

    public double getSum() {
        return sum;
    }

    public double getMin() {
        return count > 0 ? min : 0.0;
    }

    public double getMax() {
        return count > 0 ? max : 0.0;
    }

    public double getMean() {
        return mean;
    }

    public double getVariance() {
        return count > 1 ? m2 / (count - 1) : 0.0;
    }

    public double getPopulationVariance() {
        return count > 0 ? m2 / count : 0.0;
    }

    public double getStdDev() {
        return Math.sqrt(getVariance());
    }

    public double getSkewness() {
        if (count < 3 || m2 == 0) {
            return 0.0;
        }
        return (count * m3) / ((count - 1) * (count - 2) * Math.pow(m2 / count, 1.5));
    }

    public double getKurtosis() {
        if (count < 4 || m2 == 0) {
            return 0.0;
        }
        double variance = m2 / count;
        return (count * (count + 1) * m4) /
                ((count - 1) * (count - 2) * (count - 3) * variance * variance)
                - (3.0 * (count - 1) * (count - 1)) /
                ((count - 2) * (count - 3));
    }

    public double getPercentile(double percentile) {
        List<Double> samples = reservoirSampler.getSamples();
        if (samples.isEmpty()) {
            return 0.0;
        }
        Collections.sort(samples);
        int index = (int) Math.ceil(percentile / 100.0 * samples.size()) - 1;
        if (index < 0) {
            index = 0;
        }
        if (index >= samples.size()) {
            index = samples.size() - 1;
        }
        return samples.get(index);
    }

    public double getP50() {
        return getPercentile(50);
    }

    public double getP75() {
        return getPercentile(75);
    }

    public double getP90() {
        return getPercentile(90);
    }

    public double getP95() {
        return getPercentile(95);
    }

    public double getP99() {
        return getPercentile(99);
    }

    public void merge(StatisticsCalculator other) {
        if (other.count == 0) {
            return;
        }
        if (this.count == 0) {
            this.count = other.count;
            this.min = other.min;
            this.max = other.max;
            this.sum = other.sum;
            this.mean = other.mean;
            this.m2 = other.m2;
            this.m3 = other.m3;
            this.m4 = other.m4;
            this.reservoirSampler.merge(other.reservoirSampler);
            return;
        }

        long totalCount = this.count + other.count;
        double delta = other.mean - this.mean;
        double delta2 = delta * delta;
        double delta3 = delta2 * delta;
        double delta4 = delta2 * delta2;

        double newMean = (this.count * this.mean + other.count * other.mean) / totalCount;

        double newM2 = this.m2 + other.m2
                + delta2 * this.count * other.count / totalCount;

        double newM3 = this.m3 + other.m3
                + delta3 * this.count * other.count * (this.count - other.count) / (totalCount * totalCount)
                + 3 * delta * (this.count * other.m2 - other.count * this.m2) / totalCount;

        double newM4 = this.m4 + other.m4
                + delta4 * this.count * other.count * (this.count * this.count - this.count * other.count + other.count * other.count)
                / (totalCount * totalCount * totalCount)
                + 6 * delta2 * (this.count * this.count * other.m2 + other.count * other.count * this.m2)
                / (totalCount * totalCount)
                + 4 * delta * (this.count * other.m3 - other.count * this.m3) / totalCount;

        this.count = totalCount;
        this.sum += other.sum;
        this.min = Math.min(this.min, other.min);
        this.max = Math.max(this.max, other.max);
        this.mean = newMean;
        this.m2 = newM2;
        this.m3 = newM3;
        this.m4 = newM4;
        this.reservoirSampler.merge(other.reservoirSampler);
    }

    private static class ReservoirSampler implements Serializable {
        private static final long serialVersionUID = 1L;
        private final List<Double> samples;
        private final int capacity;
        private long count = 0;

        public ReservoirSampler(int capacity) {
            this.capacity = capacity;
            this.samples = new ArrayList<>(capacity);
        }

        public void add(double value) {
            count++;
            if (samples.size() < capacity) {
                samples.add(value);
            } else {
                long j = (long) (Math.random() * count);
                if (j < capacity) {
                    samples.set((int) j, value);
                }
            }
        }

        public List<Double> getSamples() {
            return new ArrayList<>(samples);
        }

        public void merge(ReservoirSampler other) {
            for (double sample : other.samples) {
                add(sample);
            }
        }
    }
}
