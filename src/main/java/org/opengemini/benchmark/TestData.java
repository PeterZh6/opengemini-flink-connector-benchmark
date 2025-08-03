package org.opengemini.benchmark;

import java.io.Serializable;

public class TestData implements Serializable {
    private long timestamp;
    private String sensorId;
    private String region;
    private double temperature;
    private double humidity;
    private double pressure;
    
    // Constructors
    public TestData() {}
    
    public TestData(long timestamp, String sensorId, String region, 
                   double temperature, double humidity, double pressure) {
        this.timestamp = timestamp;
        this.sensorId = sensorId;
        this.region = region;
        this.temperature = temperature;
        this.humidity = humidity;
        this.pressure = pressure;
    }
    
    // Getters
    public long getTimestamp() {
        return timestamp;
    }
    
    public String getSensorId() {
        return sensorId;
    }
    
    public String getRegion() {
        return region;
    }
    
    public double getTemperature() {
        return temperature;
    }
    
    public double getHumidity() {
        return humidity;
    }
    
    public double getPressure() {
        return pressure;
    }
    
    // Setters
    public void setTimestamp(long timestamp) {
        this.timestamp = timestamp;
    }
    
    public void setSensorId(String sensorId) {
        this.sensorId = sensorId;
    }
    
    public void setRegion(String region) {
        this.region = region;
    }
    
    public void setTemperature(double temperature) {
        this.temperature = temperature;
    }
    
    public void setHumidity(double humidity) {
        this.humidity = humidity;
    }
    
    public void setPressure(double pressure) {
        this.pressure = pressure;
    }
    
    // Static factory method
    public static TestData random(String sensorId, String region) {
        TestData data = new TestData();
        data.timestamp = System.currentTimeMillis();
        data.sensorId = sensorId;
        data.region = region;
        data.temperature = 20 + Math.random() * 10;
        data.humidity = 40 + Math.random() * 20;
        data.pressure = 1000 + Math.random() * 50;
        return data;
    }
    
    @Override
    public String toString() {
        return String.format("TestData{sensor=%s, region=%s, temp=%.2f, humidity=%.2f, pressure=%.2f}", 
            sensorId, region, temperature, humidity, pressure);
    }
}