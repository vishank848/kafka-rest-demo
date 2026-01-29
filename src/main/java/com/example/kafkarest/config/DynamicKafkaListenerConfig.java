package com.example.kafkarest.config;

import com.example.kafkarest.service.BufferConsumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.KafkaListenerConfigurer;
import org.springframework.kafka.config.KafkaListenerEndpointRegistrar;
import org.springframework.kafka.config.MethodKafkaListenerEndpoint;
import org.springframework.messaging.handler.annotation.support.MessageHandlerMethodFactory;
import java.util.Properties;
import java.util.UUID;

@Configuration
public class DynamicKafkaListenerConfig implements KafkaListenerConfigurer {
  private final BufferConsumer bufferConsumer;

  @Value("${spring.kafka.bootstrap-servers}")
  private String bootstrapServers;

  @Value("${app.kafka.consumer-group}")
  private String defaultGroupId;

  @Value("${app.kafka.default-topic}")
  private String defaultTopic;


  private final MessageHandlerMethodFactory messageHandlerMethodFactory;

  public DynamicKafkaListenerConfig(BufferConsumer bufferConsumer, MessageHandlerMethodFactory messageHandlerMethodFactory) {
    this.bufferConsumer = bufferConsumer;
    this.messageHandlerMethodFactory = messageHandlerMethodFactory;
  }


  @Override
  public void configureKafkaListeners(KafkaListenerEndpointRegistrar registrar) {
    // Set factory or it won't work!
    registrar.setMessageHandlerMethodFactory(messageHandlerMethodFactory);
    MethodKafkaListenerEndpoint<String, String> endpoint = new MethodKafkaListenerEndpoint<>();
    endpoint.setBean(bufferConsumer);
    try {
      endpoint.setMethod(BufferConsumer.class.getMethod("onMessage", String.class));
    } catch (NoSuchMethodException e) {
      throw new RuntimeException(e);
    }
    UUID uuid = UUID.randomUUID();
    endpoint.setGroupId(defaultGroupId + "-" + uuid); // Random groupId per startup
    endpoint.setTopics(defaultTopic); // Or inject from property/app config
    endpoint.setId("ID-" + uuid); // Unique ID for the listener
    endpoint.setMessageHandlerMethodFactory(messageHandlerMethodFactory);
    Properties consumerProperties = new Properties();
    consumerProperties.put("bootstrap.servers", bootstrapServers);
    consumerProperties.put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
    consumerProperties.put("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
    consumerProperties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
    consumerProperties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
    endpoint.setConsumerProperties(consumerProperties);
    registrar.registerEndpoint(endpoint);
  }
}
