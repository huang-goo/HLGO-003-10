/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.profile;

import com.amazonaws.services.kinesisanalytics.StreamingJob;
import com.google.gson.Gson;
import com.google.gson.JsonElement;
import com.google.gson.reflect.TypeToken;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Map;

@SuppressWarnings("serial")
public class AnomalyScoreEventFlatMapFn extends RichFlatMapFunction<String, AnomalyScoreEvent> {

    private static final Logger logger = LoggerFactory.getLogger(AnomalyScoreEventFlatMapFn.class);

    private final ParameterTool parameter;
    private transient Gson gson;

    private transient StreamingJob runner1;
    private transient StreamingJob runner2;
    private transient StreamingJob runner3;

    public AnomalyScoreEventFlatMapFn(ParameterTool parameter) {
        this.parameter = parameter;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        gson = new Gson();
        runner1 = new StreamingJob(parameter);
        runner2 = new StreamingJob(parameter);
        runner3 = new StreamingJob(parameter);
    }

    @Override
    public void flatMap(String jsonString, Collector<AnomalyScoreEvent> out) throws Exception {
        HashMap<String, Object> map = gson.fromJson(jsonString,
                new TypeToken<HashMap<String, JsonElement>>() {
                }.getType());

        long eventTime = extractEventTime(map);
        String factory = "test-factory-1";
        String deviceId = "device-001";
        String sectionId = "section-001";

        Map<String, Double> allMeasures = new HashMap<>();
        for (Map.Entry<String, Object> entry : map.entrySet()) {
            String key = entry.getKey();
            try {
                double value = Double.parseDouble(entry.getValue().toString());
                allMeasures.put(key, value);
            } catch (NumberFormatException e) {
            }
        }

        ArrayList<String> group1 = getGroupVariables("stream6");
        ArrayList<String> group2 = getGroupVariables("stream9");
        ArrayList<String> group3 = getGroupVariables("stream11");

        Map<String, String> analyzedMeasures1 = new HashMap<>();
        Map<String, String> analyzedMeasures2 = new HashMap<>();
        Map<String, String> analyzedMeasures3 = new HashMap<>();

        for (Map.Entry<String, Object> entry : map.entrySet()) {
            String key = entry.getKey();
            String value = entry.getValue().toString();
            if (group1.contains(key)) {
                analyzedMeasures1.put(key, value);
            }
            if (group2.contains(key)) {
                analyzedMeasures2.put(key, value);
            }
            if (group3.contains(key)) {
                analyzedMeasures3.put(key, value);
            }
        }

        Double[] measureDoubleValues1 = toDoubleArray(analyzedMeasures1);
        if (measureDoubleValues1 != null && measureDoubleValues1.length > 0) {
            java.util.List<String> anomalyScore1 = runner1.run(measureDoubleValues1);
            double score = parseScore(anomalyScore1);
            Map<String, Double> groupMeasures = toDoubleMap(analyzedMeasures1);
            AnomalyScoreEvent event = new AnomalyScoreEvent(
                    eventTime, deviceId, sectionId, factory,
                    score, "anomaly_score_stream6", groupMeasures
            );
            out.collect(event);
        }

        Double[] measureDoubleValues2 = toDoubleArray(analyzedMeasures2);
        if (measureDoubleValues2 != null && measureDoubleValues2.length > 0) {
            java.util.List<String> anomalyScore2 = runner2.run(measureDoubleValues2);
            double score = parseScore(anomalyScore2);
            Map<String, Double> groupMeasures = toDoubleMap(analyzedMeasures2);
            AnomalyScoreEvent event = new AnomalyScoreEvent(
                    eventTime, deviceId, sectionId, factory,
                    score, "anomaly_score_stream9", groupMeasures
            );
            out.collect(event);
        }

        Double[] measureDoubleValues3 = toDoubleArray(analyzedMeasures3);
        if (measureDoubleValues3 != null && measureDoubleValues3.length > 0) {
            java.util.List<String> anomalyScore3 = runner3.run(measureDoubleValues3);
            double score = parseScore(anomalyScore3);
            Map<String, Double> groupMeasures = toDoubleMap(analyzedMeasures3);
            AnomalyScoreEvent event = new AnomalyScoreEvent(
                    eventTime, deviceId, sectionId, factory,
                    score, "anomaly_score_stream_11", groupMeasures
            );
            out.collect(event);
        }
    }

    private long extractEventTime(Map<String, Object> map) {
        Object timeObj = map.get("timestamp");
        if (timeObj != null) {
            try {
                return Long.parseLong(timeObj.toString());
            } catch (NumberFormatException e) {
                try {
                    return Instant.parse(timeObj.toString()).toEpochMilli();
                } catch (Exception ex) {
                }
            }
        }
        Object timeObj2 = map.get("time");
        if (timeObj2 != null) {
            try {
                return Long.parseLong(timeObj2.toString());
            } catch (NumberFormatException e) {
                try {
                    return Instant.parse(timeObj2.toString()).toEpochMilli();
                } catch (Exception ex) {
                }
            }
        }
        return System.currentTimeMillis();
    }

    private ArrayList<String> getGroupVariables(String group) {
        ArrayList<String> vars = new ArrayList<>();
        switch (group) {
            case "stream6":
                for (int i = 6; i <= 9; i++) {
                    vars.add("xmeas_" + i);
                }
                break;
            case "stream9":
                for (int i = 10; i <= 13; i++) {
                    vars.add("xmeas_" + i);
                }
                break;
            case "stream11":
                for (int i = 15; i <= 19; i++) {
                    vars.add("xmeas_" + i);
                }
                break;
            default:
                break;
        }
        return vars;
    }

    private Double[] toDoubleArray(Map<String, String> measures) {
        if (measures == null || measures.isEmpty()) {
            return null;
        }
        Double[] result = new Double[measures.size()];
        int i = 0;
        for (String value : measures.values()) {
            try {
                result[i] = Double.parseDouble(value);
                i++;
            } catch (NumberFormatException e) {
            }
        }
        if (i == 0) {
            return null;
        }
        if (i < measures.size()) {
            Double[] trimmed = new Double[i];
            System.arraycopy(result, 0, trimmed, 0, i);
            return trimmed;
        }
        return result;
    }

    private Map<String, Double> toDoubleMap(Map<String, String> measures) {
        Map<String, Double> result = new HashMap<>();
        for (Map.Entry<String, String> entry : measures.entrySet()) {
            try {
                result.put(entry.getKey(), Double.parseDouble(entry.getValue()));
            } catch (NumberFormatException e) {
            }
        }
        return result;
    }

    private double parseScore(java.util.List<String> scores) {
        if (scores == null || scores.isEmpty()) {
            return 0.0;
        }
        try {
            return Double.parseDouble(scores.get(0));
        } catch (NumberFormatException e) {
            return 0.0;
        }
    }
}
