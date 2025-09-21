package com.devs4j.kafka.consummer;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.management.ValueExp;
import java.time.Duration;
import java.util.Arrays;
import java.util.Properties;

public class Devs4jConsummer {

    private static final Logger log = LoggerFactory.getLogger(Devs4jConsummer.class);

    public static void main(String [] args){
        Properties props=new Properties();
        props.setProperty("bootstrap.servers","localhost:9092");
        props.setProperty("group.id","dedvs4j-group");
        props.setProperty("enable.auto.commit","true");
        props.setProperty("auto.offset.reset","earliest");
        props.setProperty("auto.commit.interval.ms","1000");
        props.setProperty("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        props.setProperty("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        //props.setProperty(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        /**
        try(KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)){
            consumer.subscribe(Arrays.asList("devs4j-topic"));
            while(true){
                ConsumerRecords<String, String> consumerRecords = consumer.poll(Duration.ofMillis(100));
                for(ConsumerRecord<String,String> consumerRecord : consumerRecords){
                    log.info("Offset = {}, Partition = {}, key = {},Value = {} ", consumerRecord.offset(),consumerRecord.partition(),consumerRecord.key(),consumerRecord.value());
                }
            }
        }
         **/
        /**
        //Metodos Assign y Seek
        try(KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)){
            TopicPartition topicPartition = new TopicPartition("devs4j-topic",4);
            consumer.assign(Arrays.asList(topicPartition));
            consumer.seek(topicPartition,50);
            while(true){
                ConsumerRecords<String, String> consumerRecords = consumer.poll(Duration.ofMillis(100));
                for(ConsumerRecord<String,String> consumerRecord : consumerRecords){
                    log.info("Offset = {}, Partition = {}, key = {},Value = {} ", consumerRecord.offset(),consumerRecord.partition(),consumerRecord.key(),consumerRecord.value());
                }
            }
        }
         **/
        //Commit de los mensajes de forma manual
        try(KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)){
            consumer.subscribe(Arrays.asList("devs4j-topic"));
            while(true){
                ConsumerRecords<String, String> consumerRecords = consumer.poll(Duration.ofMillis(100));
                for(ConsumerRecord<String,String> consumerRecord : consumerRecords){
                    log.info("Offset = {}, Partition = {}, key = {},Value = {} ", consumerRecord.offset(),consumerRecord.partition(),consumerRecord.key(),consumerRecord.value());
                    consumer.commitSync();
                }
            }
        }
    }
}
