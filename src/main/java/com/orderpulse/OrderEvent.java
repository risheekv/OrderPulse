
package com.orderpulse;

public class OrderEvent {

    private String eventId;
    private String orderId;
    private String eventType;
    private long sequence;

    public OrderEvent() {
    }

    public OrderEvent(String eventId, String orderId,
                      String eventType, long sequence) {
        this.eventId = eventId;
        this.orderId = orderId;
        this.eventType = eventType;
        this.sequence = sequence;
    }

    public String getEventId() {
        return eventId;
    }

    public void setEventId(String eventId) {
        this.eventId = eventId;
    }

    public String getOrderId() {
        return orderId;
    }

    public void setOrderId(String orderId) {
        this.orderId = orderId;
    }

    public String getEventType() {
        return eventType;
    }

    public void setEventType(String eventType) {
        this.eventType = eventType;
    }

    public long getSequence() {
        return sequence;
    }

    public void setSequence(long sequence) {
        this.sequence = sequence;
    }
}
