package com.example.kafkarest.controller;

import com.example.kafkarest.model.ConsumeResponse;
import com.example.kafkarest.model.PublishRequest;
import com.example.kafkarest.service.BufferConsumer;
import com.example.kafkarest.service.KafkaConsumerService;
import com.example.kafkarest.service.KafkaProducerService;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import java.time.Duration;
import java.util.List;

@RestController
@RequestMapping("/api/kafka")
public class KafkaController {

  private final KafkaProducerService producerService;
  private final KafkaConsumerService consumerService;
  private final BufferConsumer bufferConsumer;
  private final KafkaListenerEndpointRegistry registrar;
  @Value("${app.kafka.default-topic}")
  private String defaultTopic;
  @Value("${app.kafka.consumer-group}")
  private String defaultGroupId;

  public KafkaController(KafkaProducerService producerService,
                         KafkaConsumerService consumerService, BufferConsumer bufferConsumer, KafkaListenerEndpointRegistry registrar) {
    this.producerService = producerService;
    this.consumerService = consumerService;
    this.bufferConsumer = bufferConsumer;
    this.registrar = registrar;
  }

  /**
   * Publish to Kafka topic.
   * POST /api/kafka/publish
   * Body: {"topic":"demo-topic","key":"k1","message":"hello"}
   */
  @PostMapping("/publish")
  public ResponseEntity<String> publish(@RequestBody PublishRequest req) {
    String topic = (req.getTopic() == null || req.getTopic().isBlank()) ? defaultTopic : req.getTopic();
    producerService.publish(topic, req.getKey(), req.getMessage());
    return ResponseEntity.ok("Published to topic: " + topic + " groupID: " + getGroupIDFromListener());
  }

  /**
   * Consume messages on-demand.
   * GET /api/kafka/consume?topic=demo-topic&max=10&pollMs=2000&groupId=myGroup
   */
  @GetMapping("/consume")
  public ResponseEntity<ConsumeResponse> consume(
      @RequestParam(required = false) String topic,
      @RequestParam(defaultValue = "10") int max,
      @RequestParam(defaultValue = "2000") long pollMs,
      @RequestParam(required = false) String groupId
  ) {
    String finalTopic = (topic == null || topic.isBlank()) ? defaultTopic : topic;
    String finalGroup = (groupId == null || groupId.isBlank()) ? defaultGroupId : groupId;

    List<String> messages = consumerService.consume(finalTopic, Duration.ofMillis(pollMs), max, groupId);
    return ResponseEntity.ok(new ConsumeResponse(finalTopic, finalGroup, messages));
  }


  @GetMapping("/consumedrain")
  public ResponseEntity<ConsumeResponse> consume(@RequestParam(defaultValue = "10") int max) {
    List<String> messages = bufferConsumer.drain(max);
    return ResponseEntity.ok(new ConsumeResponse(defaultTopic, getGroupIDFromListener(), messages));
  }

  private String getGroupIDFromListener() {
    String groupID = "";
    for (MessageListenerContainer container : registrar.getListenerContainers()) {
      // Container's groupId property (for ConcurrentMessageListenerContainer)
      String groupId;
      try {
        groupId = container.getContainerProperties().getGroupId();
      } catch (Exception e) {
        groupId = "unknown";
      }
      groupID = groupId;
    }
    return groupID;
  }

}
