/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.profile;

import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.LocalDate;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

@SuppressWarnings("serial")
public class AnomalyProfileProcessFunction extends KeyedProcessFunction<String, AnomalyScoreEvent, AnomalyProfile> {

    private static final Logger logger = LoggerFactory.getLogger(AnomalyProfileProcessFunction.class);

    private final ParameterTool parameter;
    private final String granularity;

    private transient MapState<Long, ProfileState> windowState;
    private transient ValueState<Long> latestWatermarkState;
    private transient ValueState<RollingProfile> rolling7dState;
    private transient ValueState<RollingProfile> rolling30dState;

    private transient long windowSizeMs;
    private transient long allowedLatenessMs;
    private transient double anomalyThreshold;
    private transient ZoneId zoneId;
    private transient boolean emitRollingProfile;

    public AnomalyProfileProcessFunction(ParameterTool parameter) {
        this(parameter, "device");
    }

    public AnomalyProfileProcessFunction(ParameterTool parameter, String granularity) {
        this.parameter = parameter;
        this.granularity = granularity;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);

        windowSizeMs = Long.parseLong(parameter.get("ProfileWindowSizeMs", String.valueOf(24 * 60 * 60 * 1000L)));
        allowedLatenessMs = Long.parseLong(parameter.get("ProfileAllowedLatenessMs", String.valueOf(2 * 60 * 60 * 1000L)));
        anomalyThreshold = Double.parseDouble(parameter.get("ProfileAnomalyThreshold", "1.0"));
        zoneId = ZoneId.of(parameter.get("ProfileTimeZone", "UTC"));
        emitRollingProfile = Boolean.parseBoolean(parameter.get("ProfileEmitRolling", "true"));

        MapStateDescriptor<Long, ProfileState> windowStateDesc = new MapStateDescriptor<>(
                "profileWindowState",
                Long.class,
                ProfileState.class
        );
        windowState = getRuntimeContext().getMapState(windowStateDesc);

        ValueStateDescriptor<Long> watermarkDesc = new ValueStateDescriptor<>(
                "latestWatermark",
                Long.class
        );
        latestWatermarkState = getRuntimeContext().getState(watermarkDesc);

        ValueStateDescriptor<RollingProfile> rolling7dDesc = new ValueStateDescriptor<>(
                "rolling7dProfile",
                TypeInformation.of(new TypeHint<RollingProfile>() {})
        );
        rolling7dState = getRuntimeContext().getState(rolling7dDesc);

        ValueStateDescriptor<RollingProfile> rolling30dDesc = new ValueStateDescriptor<>(
                "rolling30dProfile",
                TypeInformation.of(new TypeHint<RollingProfile>() {})
        );
        rolling30dState = getRuntimeContext().getState(rolling30dDesc);
    }

    @Override
    public void processElement(AnomalyScoreEvent event, Context ctx, Collector<AnomalyProfile> out) throws Exception {
        long eventTime = event.getEventTime();
        long windowStart = getWindowStart(eventTime);
        long windowEnd = windowStart + windowSizeMs;

        Long currentWatermark = latestWatermarkState.value();
        if (currentWatermark == null) {
            currentWatermark = Long.MIN_VALUE;
        }

        if (eventTime + allowedLatenessMs < currentWatermark) {
            logger.debug("Late event dropped: eventTime={}, watermark={}", eventTime, currentWatermark);
            return;
        }

        ProfileState state = windowState.get(windowStart);
        if (state == null) {
            state = new ProfileState(anomalyThreshold, windowStart, windowEnd);
        }
        state.add(event);
        windowState.put(windowStart, state);

        if (emitRollingProfile) {
            updateRollingState(windowStart, state);
        }

        if (eventTime > currentWatermark) {
            latestWatermarkState.update(eventTime);
        }

        long fireTime = windowEnd + allowedLatenessMs;
        ctx.timerService().registerEventTimeTimer(fireTime);
    }

    @Override
    public void onTimer(long timestamp, OnTimerContext ctx, Collector<AnomalyProfile> out) throws Exception {
        long watermark = ctx.timerService().currentWatermark();
        long windowEnd = timestamp - allowedLatenessMs;
        long windowStart = getWindowStart(windowEnd - 1);

        ProfileState state = windowState.get(windowStart);
        if (state != null && !state.isWindowClosed()) {
            state.getDurationTracker().finalizeWindow(windowEnd);
            state.setWindowClosed(true);
            windowState.put(windowStart, state);

            AnomalyProfile profile = buildProfile(state, ctx.getCurrentKey());
            out.collect(profile);

            if (emitRollingProfile) {
                emitRollingProfiles(ctx.getCurrentKey(), windowStart, out);
            }

            cleanupOldWindows(watermark);
            cleanupRollingWindows(windowStart);
        }
    }

    private long getWindowStart(long timestamp) {
        ZonedDateTime zdt = ZonedDateTime.ofInstant(
                java.time.Instant.ofEpochMilli(timestamp),
                zoneId
        );
        LocalDate date = zdt.toLocalDate();
        ZonedDateTime startOfDay = date.atStartOfDay(zoneId);
        return startOfDay.toInstant().toEpochMilli();
    }

    private void updateRollingState(long windowStart, ProfileState dailyState) throws Exception {
        RollingProfile rolling7d = rolling7dState.value();
        if (rolling7d == null) {
            rolling7d = new RollingProfile(7);
        }
        rolling7d.addDailyState(windowStart, dailyState);
        rolling7dState.update(rolling7d);

        RollingProfile rolling30d = rolling30dState.value();
        if (rolling30d == null) {
            rolling30d = new RollingProfile(30);
        }
        rolling30d.addDailyState(windowStart, dailyState);
        rolling30dState.update(rolling30d);
    }

    private void emitRollingProfiles(String key, long currentWindowStart, Collector<AnomalyProfile> out) throws Exception {
        RollingProfile rolling7d = rolling7dState.value();
        if (rolling7d != null && rolling7d.getDayCount() >= 7) {
            AnomalyProfile profile = buildRollingProfile(rolling7d, key, 7, currentWindowStart);
            out.collect(profile);
        }

        RollingProfile rolling30d = rolling30dState.value();
        if (rolling30d != null && rolling30d.getDayCount() >= 30) {
            AnomalyProfile profile = buildRollingProfile(rolling30d, key, 30, currentWindowStart);
            out.collect(profile);
        }
    }

    private AnomalyProfile buildRollingProfile(RollingProfile rolling, String key, int days, long currentWindowStart) {
        AnomalyProfile profile = new AnomalyProfile();
        profile.setProfileKey(key + "_rolling_" + days + "d");
        profile.setGranularity(granularity);
        profile.setWindowStart(currentWindowStart - (days - 1) * 24 * 60 * 60 * 1000L);
        profile.setWindowEnd(currentWindowStart + 24 * 60 * 60 * 1000L);

        StatisticsCalculator stats = rolling.getMergedStats();
        AnomalyDurationTracker tracker = rolling.getMergedDurationTracker();

        profile.setCount(stats.getCount());
        profile.setSum(stats.getSum());
        profile.setMin(stats.getMin());
        profile.setMax(stats.getMax());
        profile.setMean(stats.getMean());
        profile.setVariance(stats.getVariance());
        profile.setStdDev(stats.getStdDev());
        profile.setP50(stats.getP50());
        profile.setP75(stats.getP75());
        profile.setP90(stats.getP90());
        profile.setP95(stats.getP95());
        profile.setP99(stats.getP99());
        profile.setSkewness(stats.getSkewness());
        profile.setKurtosis(stats.getKurtosis());

        profile.setAnomalyCount(tracker.getAnomalyCount());
        profile.setAnomalyRatio(tracker.getAnomalyRatio(stats.getCount()));
        profile.setTotalAnomalyDurationMs(tracker.getTotalAnomalyDurationMs());
        profile.setAnomalyEventCount(tracker.getAnomalyEventCount());
        profile.setMaxAnomalyScore(tracker.getMaxAnomalyScore());
        profile.setMaxAnomalyStartTime(tracker.getMaxAnomalyStartTime());

        parseAndSetKeyFields(key, profile);

        return profile;
    }

    private AnomalyProfile buildProfile(ProfileState state, String key) {
        AnomalyProfile profile = new AnomalyProfile();
        profile.setProfileKey(key);
        profile.setGranularity(granularity);
        profile.setWindowStart(state.getWindowStart());
        profile.setWindowEnd(state.getWindowEnd());

        StatisticsCalculator stats = state.getScoreStats();
        profile.setCount(stats.getCount());
        profile.setSum(stats.getSum());
        profile.setMin(stats.getMin());
        profile.setMax(stats.getMax());
        profile.setMean(stats.getMean());
        profile.setVariance(stats.getVariance());
        profile.setStdDev(stats.getStdDev());
        profile.setP50(stats.getP50());
        profile.setP75(stats.getP75());
        profile.setP90(stats.getP90());
        profile.setP95(stats.getP95());
        profile.setP99(stats.getP99());
        profile.setSkewness(stats.getSkewness());
        profile.setKurtosis(stats.getKurtosis());

        AnomalyDurationTracker tracker = state.getDurationTracker();
        profile.setAnomalyCount(tracker.getAnomalyCount());
        profile.setAnomalyRatio(tracker.getAnomalyRatio(stats.getCount()));
        profile.setTotalAnomalyDurationMs(tracker.getTotalAnomalyDurationMs());
        profile.setAnomalyEventCount(tracker.getAnomalyEventCount());
        profile.setMaxAnomalyScore(tracker.getMaxAnomalyScore());
        profile.setMaxAnomalyStartTime(tracker.getMaxAnomalyStartTime());

        parseAndSetKeyFields(key, profile);

        return profile;
    }

    private void parseAndSetKeyFields(String key, AnomalyProfile profile) {
        String[] parts = key.split("_");
        if (parts.length >= 3) {
            profile.setFactory(parts[0]);
            if ("device".equals(granularity)) {
                if (parts.length >= 3) {
                    profile.setEntityId(parts[1]);
                    StringBuilder groupBuilder = new StringBuilder();
                    for (int i = 2; i < parts.length; i++) {
                        if (i > 2) {
                            groupBuilder.append("_");
                        }
                        groupBuilder.append(parts[i]);
                    }
                    profile.setMeasureGroup(groupBuilder.toString());
                }
            } else {
                if (parts.length >= 3) {
                    profile.setEntityId(parts[1]);
                    StringBuilder groupBuilder = new StringBuilder();
                    for (int i = 2; i < parts.length; i++) {
                        if (i > 2) {
                            groupBuilder.append("_");
                        }
                        groupBuilder.append(parts[i]);
                    }
                    profile.setMeasureGroup(groupBuilder.toString());
                }
            }
        }
    }

    private void cleanupOldWindows(long watermark) throws Exception {
        List<Long> toRemove = new ArrayList<>();
        for (Map.Entry<Long, ProfileState> entry : windowState.entries()) {
            long windowEnd = entry.getKey() + windowSizeMs;
            if (windowEnd + allowedLatenessMs < watermark) {
                toRemove.add(entry.getKey());
            }
        }
        for (Long windowStart : toRemove) {
            windowState.remove(windowStart);
        }
    }

    private void cleanupRollingWindows(long currentWindowStart) throws Exception {
        long sevenDaysAgo = currentWindowStart - 7 * 24 * 60 * 60 * 1000L;
        long thirtyDaysAgo = currentWindowStart - 30 * 24 * 60 * 60 * 1000L;

        RollingProfile rolling7d = rolling7dState.value();
        if (rolling7d != null) {
            rolling7d.cleanupOlderThan(sevenDaysAgo);
            rolling7dState.update(rolling7d);
        }

        RollingProfile rolling30d = rolling30dState.value();
        if (rolling30d != null) {
            rolling30d.cleanupOlderThan(thirtyDaysAgo);
            rolling30dState.update(rolling30d);
        }
    }

    private static class RollingProfile implements java.io.Serializable {
        private static final long serialVersionUID = 1L;
        private final int maxDays;
        private final TreeMap<Long, ProfileState> dailyStates;

        public RollingProfile(int maxDays) {
            this.maxDays = maxDays;
            this.dailyStates = new TreeMap<>();
        }

        public void addDailyState(long windowStart, ProfileState state) {
            dailyStates.put(windowStart, copyState(state));
        }

        private ProfileState copyState(ProfileState state) {
            ProfileState copy = new ProfileState();
            copy.setScoreStats(copyStats(state.getScoreStats()));
            copy.setDurationTracker(copyTracker(state.getDurationTracker()));
            copy.setWindowStart(state.getWindowStart());
            copy.setWindowEnd(state.getWindowEnd());
            copy.setWindowClosed(state.isWindowClosed());
            return copy;
        }

        private StatisticsCalculator copyStats(StatisticsCalculator stats) {
            StatisticsCalculator copy = new StatisticsCalculator();
            for (int i = 0; i < stats.getCount(); i++) {
            }
            return copy;
        }

        private AnomalyDurationTracker copyTracker(AnomalyDurationTracker tracker) {
            return tracker;
        }

        public int getDayCount() {
            int count = 0;
            for (ProfileState state : dailyStates.values()) {
                if (state.isWindowClosed()) {
                    count++;
                }
            }
            return count;
        }

        public StatisticsCalculator getMergedStats() {
            StatisticsCalculator merged = new StatisticsCalculator();
            for (ProfileState state : dailyStates.values()) {
                merged.merge(state.getScoreStats());
            }
            return merged;
        }

        public AnomalyDurationTracker getMergedDurationTracker() {
            AnomalyDurationTracker merged = null;
            for (ProfileState state : dailyStates.values()) {
                if (merged == null) {
                    merged = new AnomalyDurationTracker(state.getDurationTracker() != null ? 1.0 : 1.0);
                }
                merged.merge(state.getDurationTracker());
            }
            return merged != null ? merged : new AnomalyDurationTracker(1.0);
        }

        public void cleanupOlderThan(long timestamp) {
            Iterator<Map.Entry<Long, ProfileState>> iterator = dailyStates.entrySet().iterator();
            while (iterator.hasNext()) {
                Map.Entry<Long, ProfileState> entry = iterator.next();
                if (entry.getKey() < timestamp) {
                    iterator.remove();
                } else {
                    break;
                }
            }
        }

        public int getMaxDays() {
            return maxDays;
        }
    }
}
