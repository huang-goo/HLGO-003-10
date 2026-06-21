/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.profile;

import java.util.HashMap;
import java.util.Map;

public class AnomalyScoreEvent {
    private long eventTime;
    private String deviceId;
    private String sectionId;
    private String factory;
    private double anomalyScore;
    private String measureGroup;
    private Map<String, Double> measures;

    public AnomalyScoreEvent() {
        this.measures = new HashMap<>();
    }

    public AnomalyScoreEvent(long eventTime, String deviceId, String sectionId, String factory,
                             double anomalyScore, String measureGroup, Map<String, Double> measures) {
        this.eventTime = eventTime;
        this.deviceId = deviceId;
        this.sectionId = sectionId;
        this.factory = factory;
        this.anomalyScore = anomalyScore;
        this.measureGroup = measureGroup;
        this.measures = measures != null ? measures : new HashMap<>();
    }

    public long getEventTime() {
        return eventTime;
    }

    public void setEventTime(long eventTime) {
        this.eventTime = eventTime;
    }

    public String getDeviceId() {
        return deviceId;
    }

    public void setDeviceId(String deviceId) {
        this.deviceId = deviceId;
    }

    public String getSectionId() {
        return sectionId;
    }

    public void setSectionId(String sectionId) {
        this.sectionId = sectionId;
    }

    public String getFactory() {
        return factory;
    }

    public void setFactory(String factory) {
        this.factory = factory;
    }

    public double getAnomalyScore() {
        return anomalyScore;
    }

    public void setAnomalyScore(double anomalyScore) {
        this.anomalyScore = anomalyScore;
    }

    public String getMeasureGroup() {
        return measureGroup;
    }

    public void setMeasureGroup(String measureGroup) {
        this.measureGroup = measureGroup;
    }

    public Map<String, Double> getMeasures() {
        return measures;
    }

    public void setMeasures(Map<String, Double> measures) {
        this.measures = measures;
    }

    public String getKey(String granularity) {
        switch (granularity.toLowerCase()) {
            case "device":
                return factory + "_" + deviceId + "_" + measureGroup;
            case "section":
                return factory + "_" + sectionId + "_" + measureGroup;
            default:
                return factory + "_" + deviceId + "_" + measureGroup;
        }
    }
}
