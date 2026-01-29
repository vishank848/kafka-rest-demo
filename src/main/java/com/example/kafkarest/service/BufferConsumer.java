package com.example.kafkarest.service;

import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;

@Slf4j
@Component
public class BufferConsumer {
  private final BlockingQueue<String> buffer = new LinkedBlockingQueue<>(10_000);

  public void onMessage(String message) {
    log.info("consumed message: {}", message);
    if (!buffer.offer(message)) {
      buffer.poll();       // drop oldest if full
      buffer.offer(message);
    }
  }

  /**
   * Drains up to maxMessages from the buffer.
   */
  public List<String> drain(int maxMessages) {
    List<String> out = new ArrayList<>(Math.max(0, maxMessages));
    buffer.drainTo(out, maxMessages);
    return out;
  }
}
