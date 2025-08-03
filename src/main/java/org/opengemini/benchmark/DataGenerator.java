package org.opengemini.benchmark;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.source.RichParallelSourceFunction;
import org.apache.flink.streaming.api.functions.source.SourceFunction;

public class DataGenerator extends RichParallelSourceFunction<TestData> {
    private volatile boolean running = true;
    private final int numSensors;

    // Metrics
    private transient long totalGenerated;
    private transient long startTime;

    public DataGenerator(long recordsPerSecond, int numSensors) {
        this.recordsPerSecond = recordsPerSecond;
        this.numSensors = numSensors;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        totalGenerated = 0;
        startTime = System.currentTimeMillis();
    }

    @Override
    public void run(SourceContext<TestData> ctx) throws Exception {
        int taskIndex = getRuntimeContext().getIndexOfThisSubtask();


        String[] regions = { "us-east", "us-west", "eu-central", "asia-pacific" };
        int counter = 0;

        while (running) {

            String sensorId = String.format("sensor_%d_%d", taskIndex, counter % numSensors);
            String region = regions[counter % regions.length];

            TestData data = TestData.random(sensorId, region);
            ctx.collect(data);
            totalGenerated++;
            counter++;

            if (totalGenerated % 100000 == 0) { 
                long duration = System.currentTimeMillis() - startTime;
                double rate = totalGenerated * 1000.0 / duration;
                double mbps = rate * 120 / 1024 / 1024;
                System.out.printf("Task %d: Generated %d records, rate: %.2f/s, throughput: %.2f MB/s%n",
                        taskIndex, totalGenerated, rate, mbps);
            }
        }
    }

    @Override
    public void cancel() {
        running = false;
    }
}