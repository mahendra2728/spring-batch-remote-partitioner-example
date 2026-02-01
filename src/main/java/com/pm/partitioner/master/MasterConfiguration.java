package com.pm.partitioner.master;

import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.springframework.batch.core.job.Job;
import org.springframework.batch.core.job.builder.JobBuilder;
import org.springframework.batch.core.partition.PartitionHandler;
import org.springframework.batch.core.partition.Partitioner;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.batch.core.step.Step;
import org.springframework.batch.core.step.builder.StepBuilder;
import org.springframework.batch.integration.partition.MessageChannelPartitionHandler;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.core.serializer.support.SerializingConverter;
import org.springframework.integration.annotation.ServiceActivator;
import org.springframework.integration.channel.DirectChannel;
import org.springframework.integration.channel.QueueChannel;
import org.springframework.integration.core.MessagingTemplate;
import org.springframework.integration.support.MessageBuilder;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.messaging.Message;
import org.springframework.messaging.MessageChannel;
import org.springframework.messaging.MessageHandler;

import java.util.HashMap;
import java.util.Map;

import static com.pm.partitioner.util.KafkaTopics.KAFKA_BOOTSTRAP_SERVERS;
import static com.pm.partitioner.util.KafkaTopics.MASTER_PROFILE;
import static com.pm.partitioner.util.KafkaTopics.MASTER_STEP_NAME;
import static com.pm.partitioner.util.KafkaTopics.PARTITIONED_JOB_NAME;
import static com.pm.partitioner.util.KafkaTopics.REQUEST_CHANNEL;
import static com.pm.partitioner.util.KafkaTopics.REQUEST_TOPIC;
import static com.pm.partitioner.util.KafkaTopics.WORKER_STEP_NAME;

@Profile(MASTER_PROFILE)
@Configuration
public class MasterConfiguration {

    private Logger logger = org.slf4j.LoggerFactory.getLogger(MasterConfiguration.class);

    @Autowired
    private JobRepository jobRepository;

    private final MyPartitioner myPartitioner;

    public MasterConfiguration(MyPartitioner myPartitioner) {
        this.myPartitioner = myPartitioner;
    }

    @Bean
    public Job partitionJob(Step masterStep) {
        return new JobBuilder(PARTITIONED_JOB_NAME, jobRepository)
                .start(masterStep)
                .build();
    }

    @Bean
    public Step masterStep(Partitioner myPartitioner, PartitionHandler partitionHandler) {
        return new StepBuilder(MASTER_STEP_NAME, jobRepository)
                .partitioner(WORKER_STEP_NAME, myPartitioner)
                .partitionHandler(partitionHandler)
                .build();
    }

    @Bean
    public PartitionHandler partitionHandler(MessagingTemplate template, MessageChannel repliesChannel) {
        MessageChannelPartitionHandler handler = new MessageChannelPartitionHandler();
        handler.setStepName(WORKER_STEP_NAME);
        handler.setGridSize(5);
        handler.setMessagingOperations(template);
        handler.setReplyChannel(null);
        handler.setJobRepository(jobRepository);
        handler.setPollInterval(6000L);
        handler.setTimeout(1000 * 60 * 10L); // 10 minutes
        return handler;
    }

    @Bean
    public MessagingTemplate messagingTemplate(MessageChannel requestsChannel) {
        return new MessagingTemplate(requestsChannel);
    }

    @Bean
    public MessageChannel repliesChannel() {
        return new QueueChannel();
    }

    @Bean
    public MessageChannel requestsChannel() {
        return new DirectChannel();
    }

    @Bean
    public ProducerFactory<String, byte[]> producerFactory() {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA_BOOTSTRAP_SERVERS);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        return new DefaultKafkaProducerFactory<>(props);
    }

    @Bean
    public KafkaTemplate<String, byte[]> kafkaTemplate() {
        return new KafkaTemplate<>(producerFactory());
    }

    @Bean
    @ServiceActivator(inputChannel = REQUEST_CHANNEL)
    public MessageHandler kafkaOutbound(KafkaTemplate<String, byte[]> kafkaTemplate) {
        SerializingConverter converter = new SerializingConverter();
        return message -> {
            Object payload = message.getPayload();
            byte[] bytes = converter.convert(payload);
            Message<byte[]> kafkaMessage = MessageBuilder
                    .withPayload(bytes)
                    .copyHeaders(message.getHeaders())
                    .build();
            kafkaTemplate.send(REQUEST_TOPIC, kafkaMessage.getPayload());
        };
    }

}
