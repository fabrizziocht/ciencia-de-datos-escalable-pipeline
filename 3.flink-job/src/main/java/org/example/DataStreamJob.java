/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.example;

import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.serialization.SimpleStringEncoder;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.configuration.MemorySize;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.core.fs.Path;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.filesystem.OutputFileConfig;
import org.apache.flink.streaming.api.functions.sink.filesystem.rollingpolicies.DefaultRollingPolicy;
import org.json.JSONObject;
import org.apache.flink.connector.file.sink.FileSink;

import java.time.Duration;
import java.util.ArrayList;


public class DataStreamJob {

	public static void main(String[] args) throws Exception {
		StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

		KafkaSource<String> kafkaSource = KafkaSource.<String>builder()
				.setBootstrapServers("kafka:29092")
				.setTopics("bets_stream")
				.setGroupId("fraud-detection-group")
				.setStartingOffsets(OffsetsInitializer.earliest())
				.setValueOnlyDeserializer(new SimpleStringSchema())
				.build();

		DataStream<String> kafkaStream = env.fromSource(
				kafkaSource,
				org.apache.flink.api.common.eventtime.WatermarkStrategy.noWatermarks(),
				"Kafka Source"
		);

		DataStream<String> fraudStream = kafkaStream
				.map(new FraudDetectionMapper())
				.filter(event -> {
					try {
						JSONObject json = new JSONObject(event);
						return json.getInt("is_fraud") == 1;
					} catch (Exception e) {
						return false;
					}
				});

		OutputFileConfig fileConfig = OutputFileConfig.builder()
				.withPartSuffix(".json")
				.build();


		FileSink<String> sink = FileSink
				.forRowFormat(new Path("s3://fraud-events/"), new SimpleStringEncoder<String>("UTF-8"))
				.withOutputFileConfig(fileConfig)
				.withRollingPolicy(
						DefaultRollingPolicy.builder()
								.withRolloverInterval(Duration.ofMinutes(15))
								.withInactivityInterval(Duration.ofMinutes(5))
								.withMaxPartSize(MemorySize.ofMebiBytes(1024))
								.build())
				.build();

		fraudStream.sinkTo(sink);
		env.execute("Casino Fraud Detection Job");
	}

	public static class FraudDetectionMapper implements MapFunction<String, String> {
		@Override
		public String map(String value) throws Exception {
			JSONObject event = new JSONObject(value);
			JSONObject fraudEvent = new JSONObject();
			fraudEvent.put("player_id", event.getString("player_id"));
			fraudEvent.put("timestamp", event.getString("timestamp"));
			fraudEvent.put("fraud_score", event.getDouble("fraud_score"));
			fraudEvent.put("is_fraud", event.optInt("is_fraud", 0));
			fraudEvent.put("game_name", event.getString("game_name"));
			fraudEvent.put("bet_amount", event.getDouble("bet_amount"));
			fraudEvent.put("session_id", event.getString("session_id"));
			fraudEvent.put("patterns", new ArrayList<>());
			fraudEvent.put("original_event", event);

			return fraudEvent.toString();
		}
	}
}
