package com.example.kafkarest.model;

import java.util.List;

public class ConsumeResponse {
    private final String topic;
    private final String groupId;
    private final int count;
    private final List<String> messages;

    public ConsumeResponse(String topic, String groupId, List<String> messages) {
        this.topic = topic;
        this.groupId = groupId;
        this.messages = messages;
        this.count = messages.size();
    }

    public String getTopic() {
        return topic;
    }

    public String getGroupId() {
        return groupId;
    }

    public int getCount() {
        return count;
    }

    public List<String> getMessages() {
        return messages;
    }
}
