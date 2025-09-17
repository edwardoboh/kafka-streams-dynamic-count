package dev.edwardoboh.word_count;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.*;
import org.apache.kafka.streams.kstream.Consumed;
import org.springframework.boot.CommandLineRunner;
import org.springframework.stereotype.Component;

import java.util.Arrays;
import java.util.Properties;

@Component
public class ConfigureKafkaStreams implements CommandLineRunner {

    @Override
    public void run (String ...args) {
        Properties streamProps = new Properties();
        streamProps.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        streamProps.put(StreamsConfig.APPLICATION_ID_CONFIG, "word-count-v1");
        streamProps.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        streamProps.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        streamProps.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, "at_least_once");
        streamProps.put(StreamsConfig.REPLICATION_FACTOR_CONFIG, 1);
        streamProps.put("enable.idempotence", true);
        streamProps.put("allow.auto.create.topics", "true");

        // Get and process message from "sentence" topic
        StreamsBuilder builder = new StreamsBuilder();
        builder.stream("sentence", Consumed.with(Serdes.String(), Serdes.String()))
                .flatMapValues((key, sentence) -> Arrays.asList(sentence.split("\\s+")))
                .groupBy((key, word) -> word)
                .count()
                .toStream()
                .map((k, v) -> KeyValue.pair(null, k + " : " + v))
                .to("word");

        Topology topology = builder.build();
        KafkaStreams streams = new KafkaStreams(topology, streamProps);
        streams.start();

        Runtime.getRuntime().addShutdownHook(new Thread(streams::close));
    }
}
