/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.profile;

import com.amazonaws.services.timestream.TimestreamPoint;
import com.amazonaws.services.timestreamwrite.model.MeasureValueType;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.configuration.Configuration;

import java.util.ArrayList;
import java.util.List;

@SuppressWarnings("serial")
public class AnomalyProfileToTimestreamFn extends RichMapFunction<AnomalyProfile, List<TimestreamPoint>> {

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
    }

    @Override
    public List<TimestreamPoint> map(AnomalyProfile profile) throws Exception {
        List<TimestreamPoint> points = new ArrayList<>();

        long time = profile.getWindowEnd();

        TimestreamPoint basePoint = new TimestreamPoint();
        basePoint.setTime(time);
        basePoint.setTimeUnit("MILLISECONDS");
        basePoint.addDimension("profile_key", profile.getProfileKey());
        basePoint.addDimension("granularity", profile.getGranularity() != null ? profile.getGranularity() : "device");
        basePoint.addDimension("factory", profile.getFactory() != null ? profile.getFactory() : "test-factory-1");
        basePoint.addDimension("measure_group", profile.getMeasureGroup() != null ? profile.getMeasureGroup() : "unknown");

        addMeasure(points, basePoint, "count", String.valueOf(profile.getCount()), MeasureValueType.BIGINT);
        addMeasure(points, basePoint, "sum", String.valueOf(profile.getSum()), MeasureValueType.DOUBLE);
        addMeasure(points, basePoint, "min", String.valueOf(profile.getMin()), MeasureValueType.DOUBLE);
        addMeasure(points, basePoint, "max", String.valueOf(profile.getMax()), MeasureValueType.DOUBLE);
        addMeasure(points, basePoint, "mean", String.valueOf(profile.getMean()), MeasureValueType.DOUBLE);
        addMeasure(points, basePoint, "variance", String.valueOf(profile.getVariance()), MeasureValueType.DOUBLE);
        addMeasure(points, basePoint, "stddev", String.valueOf(profile.getStdDev()), MeasureValueType.DOUBLE);

        addMeasure(points, basePoint, "p50", String.valueOf(profile.getP50()), MeasureValueType.DOUBLE);
        addMeasure(points, basePoint, "p75", String.valueOf(profile.getP75()), MeasureValueType.DOUBLE);
        addMeasure(points, basePoint, "p90", String.valueOf(profile.getP90()), MeasureValueType.DOUBLE);
        addMeasure(points, basePoint, "p95", String.valueOf(profile.getP95()), MeasureValueType.DOUBLE);
        addMeasure(points, basePoint, "p99", String.valueOf(profile.getP99()), MeasureValueType.DOUBLE);

        addMeasure(points, basePoint, "skewness", String.valueOf(profile.getSkewness()), MeasureValueType.DOUBLE);
        addMeasure(points, basePoint, "kurtosis", String.valueOf(profile.getKurtosis()), MeasureValueType.DOUBLE);

        addMeasure(points, basePoint, "anomaly_count", String.valueOf(profile.getAnomalyCount()), MeasureValueType.BIGINT);
        addMeasure(points, basePoint, "anomaly_ratio", String.valueOf(profile.getAnomalyRatio()), MeasureValueType.DOUBLE);
        addMeasure(points, basePoint, "total_anomaly_duration_ms", String.valueOf(profile.getTotalAnomalyDurationMs()), MeasureValueType.BIGINT);
        addMeasure(points, basePoint, "anomaly_event_count", String.valueOf(profile.getAnomalyEventCount()), MeasureValueType.BIGINT);
        addMeasure(points, basePoint, "max_anomaly_score", String.valueOf(profile.getMaxAnomalyScore()), MeasureValueType.DOUBLE);

        addMeasure(points, basePoint, "window_start", String.valueOf(profile.getWindowStart()), MeasureValueType.BIGINT);
        addMeasure(points, basePoint, "window_end", String.valueOf(profile.getWindowEnd()), MeasureValueType.BIGINT);

        return points;
    }

    private void addMeasure(List<TimestreamPoint> points, TimestreamPoint basePoint,
                            String measureName, String measureValue, MeasureValueType valueType) {
        TimestreamPoint point = new TimestreamPoint(basePoint, measureName, measureValue, valueType);
        points.add(point);
    }
}
