package com.example.kafkahw.producer;

public class ProducerApp {
    private static final String[] FRUITS = {
            "apple", "banana", "orange", "grape", "pear", "kiwi", "mango", "peach", "plum", "cherry"
    };

    public static void main(String[] args) {
        String bootstrap = System.getenv().getOrDefault("KAFKA_BOOTSTRAP", "localhost:9092");
        String topic = System.getenv().getOrDefault("KAFKA_TOPIC", "test-topic");

        Map<String, Object> props = Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName(),
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName(),
                ProducerConfig.ACKS_CONFIG, "all",
                ProducerConfig.LINGER_MS_CONFIG, 0
        );

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            Random rnd = new Random();
            for (int i = 1; i <= 10; i++) {
                String fruit = FRUITS[rnd.nextInt(FRUITS.length)];
                ProducerRecord<String, String> record = new ProducerRecord<>(topic, fruit);
                producer.send(record, (meta, ex) -> {
                    if (ex != null) {
                        System.err.println("Send failed: " + ex.getMessage());
                    } else {
                        System.out.printf("Sent '%s' to %s-%d@%d%n",
                                fruit, meta.topic(), meta.partition(), meta.offset());
                    }
                });
            }
            producer.flush();
        }
    }
}
