package com.tasraft.flinkprocessingservice;

import com.tasraft.flinkprocessingservice.models.ConsumptionRecord;
import com.tasraft.flinkprocessingservice.models.Alert;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

public class AnomalyDetector extends ProcessWindowFunction<ConsumptionRecord, Alert, String, TimeWindow> {
    @Override
    public void process(String farmerId, Context context, Iterable<ConsumptionRecord> records, Collector<Alert> out) {
        for (ConsumptionRecord record : records) {
            if (record.getUsage() > 1000.0) {
                Alert alert = new Alert(
                        farmerId,
                        record.getTimestamp(),
                        "HIGH_CONSUMPTION",
                        record.getUsage(),
                        String.format("High water usage detected: %.2fL", record.getUsage())
                );
                out.collect(alert);
            }
        }
    }
}