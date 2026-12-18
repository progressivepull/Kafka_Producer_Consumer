package com.example.kafka;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Properties;

public class KafkaProducerExample {
	
	  private static final String BOOTSTRAP_SERVERS = "localhost:9092";
	    private static final String TOPIC = "java-demo-topic";

	    public static void main(String[] args) {

	        Properties props = new Properties();

	        props.put("bootstrap.servers", BOOTSTRAP_SERVERS);
	        props.put("key.serializer", StringSerializer.class.getName());
	        props.put("value.serializer", StringSerializer.class.getName());
	        props.put("acks", "all");
	        props.put("enable.idempotence", "true");

	        try (KafkaProducer<String, String> producer =
	                     new KafkaProducer<>(props)) {

	            for (int i = 1; i <= 10; i++) {

	                String key = "key-" + i;
	                String value = "Hello Kafka Message " + i;

	                ProducerRecord<String, String> record =
	                        new ProducerRecord<>(TOPIC, key, value);

	                RecordMetadata metadata = producer.send(record).get();

	                System.out.printf(
	                        "Sent: key=%s, value=%s, partition=%d, offset=%d%n",
	                        key,
	                        value,
	                        metadata.partition(),
	                        metadata.offset()
	                );
	            }

	            producer.flush();

	            System.out.println("All messages sent successfully.");
	        } catch (Exception e) {
	            e.printStackTrace();
	        }
	    }

}
