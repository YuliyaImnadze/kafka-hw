package com.example.kafkahw.producer;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import java.util.Properties;
import java.util.Random;
import java.util.concurrent.Future;

public class FruitProducer {
    private static final String TOPIC = "test-topic";
    private static final String[] FRUITS = {
            "Apple", "Banana", "Orange", "Mango", "Grape"
    };

    public static void main(String[] args) throws Exception {
        Properties props = new Properties();
        props.put("bootstrap.servers", "localhost:9092");
        props.put("key.serializer",
                "org.apache.kafka.common.serialization.StringSerializer");
        props.put("value.serializer",
                "org.apache.kafka.common.serialization.StringSerializer");

        try (var producer = new KafkaProducer<String, String>(props)) {
            Random rnd = new Random();
            for (int i = 0; i < 10; i++) {
                String fruit = FRUITS[rnd.nextInt(FRUITS.length)];
                ProducerRecord<String, String> record =
                        new ProducerRecord<>(TOPIC, Integer.toString(i), fruit);
                Future<RecordMetadata> future = producer.send(record);
                RecordMetadata md = future.get();
                System.out.printf("Sent record(key=%s value=%s) " +
                                "to partition %d offset %d%n",
                        record.key(), record.value(),
                        md.partition(), md.offset());
                Thread.sleep(500);
            }
        }
    }
}
