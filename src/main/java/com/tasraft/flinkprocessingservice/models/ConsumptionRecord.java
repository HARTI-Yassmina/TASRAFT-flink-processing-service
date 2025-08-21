package com.tasraft.flinkprocessingservice.models;

import java.io.Serializable;
import java.time.LocalDateTime;

public class ConsumptionRecord implements Serializable {
    private String farmerId;
    private LocalDateTime timestamp;
    private Double usage;
    private String source;
    private Boolean isHeartbeat;

    // Constructor
    public ConsumptionRecord() {}

    public ConsumptionRecord(String farmerId, LocalDateTime timestamp, Double usage, String source, Boolean isHeartbeat) {
        this.farmerId = farmerId;
        this.timestamp = timestamp;
        this.usage = usage;
        this.source = source;
        this.isHeartbeat = isHeartbeat;
    }

    // Getters and Setters
    public String getFarmerId() {
        return farmerId;
    }

    public void setFarmerId(String farmerId) {
        this.farmerId = farmerId;
    }

    public LocalDateTime getTimestamp() {
        return timestamp;
    }

    public void setTimestamp(LocalDateTime timestamp) {
        this.timestamp = timestamp;
    }

    public Double getUsage() {
        return usage;
    }

    public void setUsage(Double usage) {
        this.usage = usage;
    }

    public String getSource() {
        return source;
    }

    public void setSource(String source) {
        this.source = source;
    }

    public Boolean getIsHeartbeat() {
        return isHeartbeat;
    }

    public void setIsHeartbeat(Boolean isHeartbeat) {
        this.isHeartbeat = isHeartbeat;
    }

    @Override
    public String toString() {
        return "ConsumptionRecord{" +
                "farmerId='" + farmerId + '\'' +
                ", timestamp=" + timestamp +
                ", usage=" + usage +
                ", source='" + source + '\'' +
                ", isHeartbeat=" + isHeartbeat +
                '}';
    }
}