package com.tasraft.flinkprocessingservice.models;

import java.io.Serializable;
import java.time.LocalDateTime;
import java.util.UUID;

public class Alert implements Serializable {
    private String alertId;
    private String farmerId;
    private LocalDateTime timestamp;
    private String alertType;
    private Double value;
    private String message;

    public Alert() {}

    public Alert(String farmerId, LocalDateTime timestamp, String alertType, Double value, String message) {
        this.alertId = UUID.randomUUID().toString();
        this.farmerId = farmerId;
        this.timestamp = timestamp;
        this.alertType = alertType;
        this.value = value;
        this.message = message;
    }

    public String getAlertId() { return alertId; }
    public void setAlertId(String alertId) { this.alertId = alertId; }
    public String getFarmerId() { return farmerId; }
    public void setFarmerId(String farmerId) { this.farmerId = farmerId; }
    public LocalDateTime getTimestamp() { return timestamp; }
    public void setTimestamp(LocalDateTime timestamp) { this.timestamp = timestamp; }
    public String getAlertType() { return alertType; }
    public void setAlertType(String alertType) { this.alertType = alertType; }
    public Double getValue() { return value; }
    public void setValue(Double value) { this.value = value; }
    public String getMessage() { return message; }
    public void setMessage(String message) { this.message = message; }

    @Override
    public String toString() {
        return "Alert{" +
                "alertId='" + alertId + '\'' +
                ", farmerId='" + farmerId + '\'' +
                ", timestamp=" + timestamp +
                ", alertType='" + alertType + '\'' +
                ", value=" + value +
                ", message='" + message + '\'' +
                '}';
    }
}