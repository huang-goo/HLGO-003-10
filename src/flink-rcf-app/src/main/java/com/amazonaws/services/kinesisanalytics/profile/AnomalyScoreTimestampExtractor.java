/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.profile;

import org.apache.flink.streaming.api.functions.timestamps.BoundedOutOfOrdernessTimestampExtractor;
import org.apache.flink.streaming.api.windowing.time.Time;

@SuppressWarnings("serial")
public class AnomalyScoreTimestampExtractor extends BoundedOutOfOrdernessTimestampExtractor<AnomalyScoreEvent> {

    public AnomalyScoreTimestampExtractor(Time maxOutOfOrderness) {
        super(maxOutOfOrderness);
    }

    @Override
    public long extractTimestamp(AnomalyScoreEvent element) {
        return element.getEventTime();
    }
}
