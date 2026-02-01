package com.pm.partitioner.worker;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.springframework.batch.core.listener.StepExecutionListener;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.batch.core.step.Step;
import org.springframework.batch.core.step.StepExecution;
import org.springframework.batch.core.step.StepLocator;
import org.springframework.batch.core.step.builder.StepBuilder;
import org.springframework.batch.core.step.tasklet.Tasklet;
import org.springframework.batch.infrastructure.item.ExecutionContext;
import org.springframework.batch.infrastructure.repeat.RepeatStatus;
import org.springframework.batch.integration.partition.BeanFactoryStepLocator;
import org.springframework.batch.integration.partition.StepExecutionRequest;
import org.springframework.batch.integration.partition.StepExecutionRequestHandler;
import org.springframework.beans.factory.BeanFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.core.serializer.support.DeserializingConverter;
import org.springframework.integration.annotation.ServiceActivator;
import org.springframework.integration.channel.DirectChannel;
import org.springframework.integration.kafka.inbound.KafkaMessageDrivenChannelAdapter;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.KafkaMessageListenerContainer;
import org.springframework.messaging.MessageChannel;
import org.springframework.messaging.MessageHandler;
import org.springframework.transaction.PlatformTransactionManager;

import java.util.HashMap;
import java.util.Map;
import java.util.Random;
import java.util.random.RandomGenerator;

import static com.pm.partitioner.util.KafkaTopics.KAFKA_BOOTSTRAP_SERVERS;
import static com.pm.partitioner.util.KafkaTopics.REQUEST_CHANNEL;
import static com.pm.partitioner.util.KafkaTopics.REQUEST_TOPIC;
import static com.pm.partitioner.util.KafkaTopics.WORKER_GROUP;
import static com.pm.partitioner.util.KafkaTopics.WORKER_PROFILE;
import static com.pm.partitioner.util.KafkaTopics.WORKER_STEP_NAME;

@Profile(WORKER_PROFILE)
@Configuration
public class WorkerConfiguration {

    private Logger logger = org.slf4j.LoggerFactory.getLogger(WorkerConfiguration.class);

    @Autowired
    private JobRepository jobRepository;


    @Bean
    public Step workerStep(PlatformTransactionManager transactionManager, Tasklet workerTasklet, StepExecutionListener stepExecutionListener) {
        return new StepBuilder(WORKER_STEP_NAME, jobRepository)
                .tasklet(workerTasklet, transactionManager)
                .listener(stepExecutionListener)
                .build();
    }

    @Bean
    public Tasklet workerTasklet() {
        return (contribution, chunkContext) -> {
            ExecutionContext executionContext = chunkContext.getStepContext().getStepExecution().getExecutionContext();
            if(new Random().nextBoolean()){
                logger.error(" >>>>> Simulating a failure in step with execution context");
                RepeatStatus.valueOf("FAILED");
            }
            return RepeatStatus.FINISHED;
        };
    }


    @Bean
    public StepExecutionListener stepExecutionListener(){
        return new StepExecutionListener() {
            public void beforeStep(StepExecution stepExecution) {
                logger.info(" Before Step Execution: {} ", stepExecution);
            }

            public org.springframework.batch.core.ExitStatus afterStep(StepExecution stepExecution) {
                logger.info(" After Step Execution: {} ", stepExecution);
                return stepExecution.getExitStatus();
            }
        };
    }


    @Bean
    public MessageChannel requestsChannel() {
        return new DirectChannel();
    }


    @Bean
    public StepLocator stepLocator(BeanFactory beanFactory) {
        return new BeanFactoryStepLocator();
    }

    @Bean
    public StepExecutionRequestHandler stepExecutionRequestHandler(StepLocator stepLocator, JobRepository jobRepository) {
        StepExecutionRequestHandler handler = new StepExecutionRequestHandler();
        handler.setStepLocator(stepLocator);
        handler.setJobRepository(jobRepository);
        return handler;
    }

    @Bean
    public ConsumerFactory<String, byte[]> consumerFactory() {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA_BOOTSTRAP_SERVERS);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, WORKER_GROUP);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        return new DefaultKafkaConsumerFactory<>(props);
    }


    @Bean
    public KafkaMessageListenerContainer<String, byte[]> kafkaListenerContainer(ConsumerFactory<String, byte[]> consumerFactory) {
        ContainerProperties containerProps = new ContainerProperties(REQUEST_TOPIC);
        KafkaMessageListenerContainer<String, byte[]> container = new KafkaMessageListenerContainer<>(consumerFactory, containerProps);
        container.setAutoStartup(true);
        return container;
    }


    @Bean
    public KafkaMessageDrivenChannelAdapter<String, byte[]> kafkaInbound(KafkaMessageListenerContainer<String, byte[]> container) {

        KafkaMessageDrivenChannelAdapter<String, byte[]> adapter = new KafkaMessageDrivenChannelAdapter<>(container,
                        KafkaMessageDrivenChannelAdapter.ListenerMode.record);
        adapter.setOutputChannel(requestsChannel());
        return adapter;
    }

    @Bean
    @ServiceActivator(inputChannel = REQUEST_CHANNEL)
    public MessageHandler stepRequestHandler(StepExecutionRequestHandler handler) {
        DeserializingConverter deserializer = new DeserializingConverter();
        return message -> {
            byte[] payload = (byte[]) message.getPayload();
            Object stepRequest = deserializer.convert(payload);
            handler.handle((StepExecutionRequest) stepRequest);
        };
    }
}
