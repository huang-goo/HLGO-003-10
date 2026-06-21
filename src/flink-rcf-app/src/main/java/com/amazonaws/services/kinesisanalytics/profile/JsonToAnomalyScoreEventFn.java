/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.profile;

import com.google.gson.Gson;
import com.google.gson.JsonElement;
import com.google.gson.reflect.TypeToken;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.configuration.Configuration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Map;

@SuppressWarnings("serial")
public class JsonToAnomalyScoreEventFn extends RichMapFunction<String, java.util.List<AnomalyScoreEvent>> {

    private static final Logger logger = LoggerFactory.getLogger(JsonToAnomalyScoreEventFn.class);

    private final ParameterTool parameter;
    private transient Gson gson;

    public JsonToAnomalyScoreEventFn(ParameterTool parameter) {
        this.parameter = parameter;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        gson = new Gson();
    }

    @Override
    public java.util.List<AnomalyScoreEvent> map(String jsonString) throws Exception {
        HashMap<String, Object> map = gson.fromJson(jsonString,
                new TypeToken<HashMap<String, JsonElement>>() {
                }.getType());

        long eventTime = extractEventTime(map);
        String factory = "test-factory-1";
        String deviceId = "device-001";
        String sectionId = "section-001";

        ArrayList<AnomalyScoreEvent> events = new ArrayList<>();

        Map<String, Double> allMeasures = new HashMap<>();
        for (Map.Entry<String, Object> entry : map.entrySet()) {
            String key = entry.getKey();
            try {
                double value = Double.parseDouble(entry.getValue().toString());
                allMeasures.put(key, value);
            } catch (NumberFormatException e) {
            }
        }

        String[] measureGroups = {
                "anomaly_score_stream6",
                "anomaly_score_stream9",
                "anomaly_score_stream_11"
        };

        for (String group : measureGroups) {
            Double score = allMeasures.get(group);
            if (score != null) {
                Map<String, Double> groupMeasures = getGroupMeasures(group, allMeasures);
                AnomalyScoreEvent event = new AnomalyScoreEvent(
                        eventTime,
                        deviceId,
                        sectionId,
                        factory,
                        score,
                        group,
                        groupMeasures
                );
                events.add(event);
            }
        }

        if (events.isEmpty()) {
            double overallScore = calculateOverallScore(allMeasures);
            AnomalyScoreEvent event = new AnomalyScoreEvent(
                    eventTime,
                    deviceId,
                    sectionId,
                    factory,
                    overallScore,
                    "overall",
                    allMeasures
            );
            events.add(event);
        }

        return events;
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

    private Map<String, Double> getGroupMeasures(String group, Map<String, Double> allMeasures) {
        Map<String, Double> groupMeasures = new HashMap<>();
        String[] vars;
        switch (group) {
            case "anomaly_score_stream6":
                vars = new String[]{"xmeas_6", "xmeas_7", "xmeas_8", "xmeas_9"};
                break;
            case "anomaly_score_stream9":
                vars = new String[]{"xmeas_10", "xmeas_11", "xmeas_12", "xmeas_13"};
                break;
            case "anomaly_score_stream_11":
                vars = new String[]{"xmeas_15", "xmeas_16", "xmeas_17", "xmeas_18", "xmeas_19"};
                break;
            default:
                vars = new String[]{};
        }
        for (String var : vars) {
            Double val = allMeasures.get(var);
            if (val != null) {
                groupMeasures.put(var, val);
            }
        }
        return groupMeasures;
    }

    private double calculateOverallScore(Map<String, Double> allMeasures) {
        double sum = 0;
        int count = 0;
        for (Double val : allMeasures.values()) {
            if (val != null && !val.isNaN()) {
                sum += val;
                count++;
            }
        }
        return count > 0 ? sum / count : 0.0;
    }
}
