package com.tasraft.flinkprocessingservice;

import com.tasraft.flinkprocessingservice.models.ConsumptionRecord;
import org.apache.flink.api.common.functions.AggregateFunction;

public class ConsumptionAggregator implements AggregateFunction<ConsumptionRecord, Double, Double> {
    @Override
    public Double createAccumulator() {
        return 0.0;
    }

    @Override
    public Double add(ConsumptionRecord record, Double accumulator) {
        return accumulator + record.getUsage();
    }

    @Override
    public Double getResult(Double accumulator) {
        return accumulator;
    }

    @Override
    public Double merge(Double a, Double b) {
        return a + b;
    }
}