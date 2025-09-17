package dev.edwardoboh.word_count;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.KTable;
import org.apache.kafka.streams.kstream.Produced;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.Arrays;

@Configuration
public class ConfigureKafkaStreams {

    @Bean
    public KStream<String, Long> configureStream (StreamsBuilder builder) {
        // Get and process message from "sentence" topic
        KTable<String, Long> resultTable = builder
                .stream("sentence", Consumed.with(Serdes.String(), Serdes.String()))
                .flatMapValues((key, sentence) -> Arrays.asList(sentence.split("\\s+")))
                .groupBy((key, word) -> word)
                .count();

        // convert KTable count back to Stream
        KStream<String, Long> resultStream = resultTable
                .toStream((word, count) -> word + " : " + count);

        // Send word and count to "word" topic
        resultStream.to("word", Produced.with(Serdes.String(), Serdes.Long()));
        return resultStream;
    }
}
