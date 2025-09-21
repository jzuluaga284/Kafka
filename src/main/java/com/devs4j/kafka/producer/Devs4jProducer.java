package com.devs4j.kafka.producer;

import com.devs4j.kafka.consummer.Devs4jConsummer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;
import java.util.concurrent.ExecutionException;

public class Devs4jProducer {

    private static final Logger log = LoggerFactory.getLogger(Devs4jConsummer.class);

    public static void main(String [] args){

        Properties props=new Properties();
        props.put("bootstrap.servers","localhost:9092");
        props.put("acks","1");
        props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        props.put("linger.ms", "10");

        /**
        try(Producer<String, String> producer=new KafkaProducer<>(props);){
            for(int i=0; i < 1000000; i++){
                producer.send(new ProducerRecord<String,String>("dedvs4j-topic",String.valueOf(i)," message"));// el .get() hace que los mensajes se envien secuencialmente
            }
            producer.flush();
        }
         **/
        /**
        try(Producer<String, String> producer=new KafkaProducer<>(props);){
            for(int i=0; i < 1000000; i++){
                producer.send(new ProducerRecord<String,String>("dedvs4j-topic",String.valueOf(i)," message"),
                        (recordMetadata, exception) -> {
                            if(exception != null) {
                                log.info("There was an error {}", exception.getMessage());
                            }
                            log.info("Offset = {}, Partition = {}, Topic = {}", recordMetadata.offset(), recordMetadata.partition(), recordMetadata.topic());
                        });
            }
            producer.flush();
        }
        **/
        /**
        //Mensajes ordenados
        try(Producer<String, String> producer=new KafkaProducer<>(props);) {
            for (int i = 0; i < 100; i++) {
                producer.send(new ProducerRecord<String, String>("dedvs4j-topic", (i%2==0)?"key-2.1" :  "key-3.1", String.valueOf(i)));// el .get() hace que los mensajes se envien secuencialmente
            }
            producer.flush();
        }
         **/

        try(Producer<String, String> producer=new KafkaProducer<>(props);) {
            for (int i = 0; i < 100; i++) {
                producer.send(new ProducerRecord<String, String>("devs4j-topic","devs4j-key", String.valueOf(i)));
            }
            producer.flush();
        }


    }

}
