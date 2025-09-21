package org.opengemini.benchmark;

import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.opengemini.flink.sink.*;
import org.apache.flink.util.function.SerializableFunction;

import java.util.concurrent.TimeUnit;

public class BenchmarkJobLineProtocol {
    
    public static void main(String[] args) throws Exception {

        ParameterTool params = ParameterTool.fromArgs(args);
        

        long recordsPerSecond = params.getLong("rps", 100000);
        int numSensors = params.getInt("sensors", 1000);
        int sourceParallelism = params.getInt("source.parallelism", 4);
        int sinkParallelism = params.getInt("sink.parallelism", 4);
        

        String host = params.get("opengemini.host", "localhost");
        int port = params.getInt("opengemini.port", 8086);
        String database = params.get("opengemini.database", "benchmark");
        String measurement = params.get("opengemini.measurement", "sensor_data");
        int batchSize = params.getInt("batch.size", 5000);
        long flushInterval = params.getLong("flush.interval", 500);
        

        long checkpointInterval = params.getLong("checkpoint.interval", 60000);
        


        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        

        env.enableCheckpointing(checkpointInterval);
        env.getCheckpointConfig().setCheckpointingMode(CheckpointingMode.AT_LEAST_ONCE);
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(5000);
        env.getCheckpointConfig().setCheckpointTimeout(60000);
        
        
        DataStream<TestData> source = env
            .addSource(new DataGenerator(recordsPerSecond, numSensors))
            .name("Data Generator")
            .setParallelism(sourceParallelism);
        

        OpenGeminiLineProtocolConverter<TestData> converter = new OpenGeminiLineProtocolConverter<TestData>() {
            private final SimpleOpenGeminiLineProtocolConverter<TestData> protocolConverter = 
                SimpleOpenGeminiLineProtocolConverter.<TestData>builder()
                    .addTag("sensor_id", new SerializableFunction<TestData, String>() {
                        @Override
                        public String apply(TestData data) {
                            return data.getSensorId();
                        }
                    })
                    .addTag("region", new SerializableFunction<TestData, String>() {
                        @Override
                        public String apply(TestData data) {
                            return data.getRegion();
                        }
                    })
                    .addField("temperature", new SerializableFunction<TestData, Object>() {
                        @Override
                        public Object apply(TestData data) {
                            return data.getTemperature();
                        }
                    })
                    .addField("humidity", new SerializableFunction<TestData, Object>() {
                        @Override
                        public Object apply(TestData data) {
                            return data.getHumidity();
                        }
                    })
                    .addField("pressure", new SerializableFunction<TestData, Object>() {
                        @Override
                        public Object apply(TestData data) {
                            return data.getPressure();
                        }
                    })
                    .withTimestampMillis(new SerializableFunction<TestData, Long>() {
                        @Override
                        public Long apply(TestData data) {
                            return data.getTimestamp();
                        }
                    })
                    .build();

            @Override
            public String convertToLineProtocol(TestData data, String measurement) {
                return protocolConverter.convertToLineProtocol(data, measurement);
            }
        };
        
        // NOTE: This is useless. Will be overridden by run_benchmark.sh script, which sets flink arguments.
        OpenGeminiSinkConfiguration<TestData> sinkConfig = OpenGeminiSinkConfiguration.<TestData>builder()
            .setHost(host)
            .setPort(port)
            .setDatabase(database)
            .setMeasurement(measurement)
            .setBatchSize(batchSize)
            .setFlushInterval(flushInterval, TimeUnit.MILLISECONDS)
            .setMaxRetries(3)
            .setConverter(converter)
            .build();
        
        // add Sink
        source.addSink(new OpenGeminiSink<TestData>(sinkConfig))
            .name("OpenGemini Sink")
            .setParallelism(sinkParallelism);
        

        

        env.execute("OpenGemini Connector Benchmark");
    }
}