package org.example;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Properties;

public class Main {
    public static void main(String[] args) {
        //Consider kafka broker on localhost:9092
        String bootStrapServers = "localhost:9092";
        String topic = "students";

        //Producer Config
        Properties properties = new Properties();
        properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootStrapServers);
        properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        //Producer
        KafkaProducer<String, String> producer = getProducer(properties, topic);

        //closes the connection to Kafka Broker
        producer.close();
    }

    private static KafkaProducer<String, String> getProducer(Properties properties, String topic) {
        KafkaProducer<String, String> producer = new KafkaProducer<>(properties);

        Student student1 = new Student("101", "Bob");
        Student student2 = new Student("102", "Alice");
        Student student3 = new Student("103","Rohan");
        Student student4 = new Student("104", "Bruce");
        Student student5 = new Student("105","Maggie");


        //Create Producer Record
        ProducerRecord<String, String> recordStudent1 = new ProducerRecord<>(topic, student1.getStudentId(), student1.getStudentName());
        ProducerRecord<String, String> recordStudent2 = new ProducerRecord<>(topic, student2.getStudentId(), student2.getStudentName());
        ProducerRecord<String, String> recordStudent3 = new ProducerRecord<>(topic, student3.getStudentId(), student3.getStudentName());
        ProducerRecord<String, String> recordStudent4 = new ProducerRecord<>(topic, student4.getStudentId(), student4.getStudentName());
        ProducerRecord<String, String> recordStudent5 = new ProducerRecord<>(topic, student5.getStudentId(), student5.getStudentName());


        //Sending message with a fallback asynchronously
        producer.send(recordStudent1,(metadata, exception) ->{
            if (exception == null) {
                System.out.printf("Records sent successfully: Topic name -> %s, partition -> %d, offset=%d%n",
                        metadata.topic(), metadata.partition(), metadata.offset());
            } else {
                System.err.println("Exception while sending message: " + exception.getMessage());
                //Reties
                //Alerts
                //fallbacks
            }
        });

        //Sending message with a fallback asynchronously
        producer.send(recordStudent2,(metadata, exception) ->{
            if (exception == null) {
                System.out.printf("Records sent successfully: Topic name -> %s, partition -> %d, offset=%d%n",
                        metadata.topic(), metadata.partition(), metadata.offset());
            } else {
                System.err.println("Exception while sending message: " + exception.getMessage());
                //Reties
                //Alerts
                //fallbacks
            }
        });

        //Sending message with a fallback asynchronously
        producer.send(recordStudent3,(metadata, exception) ->{
            if (exception == null) {
                System.out.printf("Records sent successfully: Topic name -> %s, partition -> %d, offset=%d%n",
                        metadata.topic(), metadata.partition(), metadata.offset());
            } else {
                System.err.println("Exception while sending message: " + exception.getMessage());
                //Reties
                //Alerts
                //fallbacks
            }
        });

        //Sending message with a fallback asynchronously
        producer.send(recordStudent4,(metadata, exception) ->{
            if (exception == null) {
                System.out.printf("Records sent successfully: Topic name -> %s, partition -> %d, offset=%d%n",
                        metadata.topic(), metadata.partition(), metadata.offset());
            } else {
                System.err.println("Exception while sending message: " + exception.getMessage());
                //Reties
                //Alerts
                //fallbacks
            }
        });

        //Sending message with a fallback asynchronously
        producer.send(recordStudent5,(metadata, exception) ->{
            if (exception == null) {
                System.out.printf("Records sent successfully: Topic name -> %s, partition -> %d, offset=%d%n",
                        metadata.topic(), metadata.partition(), metadata.offset());
            } else {
                System.err.println("Exception while sending message: " + exception.getMessage());
                //Reties
                //Alerts
                //fallbacks
            }
        });

        //blocks main till all callbacks received
        producer.flush();
        return producer;
    }
}