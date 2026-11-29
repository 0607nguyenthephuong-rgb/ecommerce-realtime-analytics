package ecommerce.recommendation;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.Serializable;
import java.time.OffsetDateTime;

public class EventData implements Serializable {
    public String eventId;
    public long eventTime;
    public String eventType;
    public long userId;
    public long productId;
    public String category;
    public String brand;
    public String raw;
    public String sourceTopic;
    public int sourcePartition;
    public long sourceOffset;

    public EventData() {}

    public static EventData parse(String raw) throws Exception {
        JsonNode node = new ObjectMapper().readTree(raw);
        EventData event = new EventData();
        event.eventId = node.path("event_id").asText();
        event.eventTime = OffsetDateTime.parse(node.path("event_time").asText()).toInstant().toEpochMilli();
        event.eventType = node.path("event_type").asText();
        event.userId = Long.parseLong(node.path("user_id").asText());
        event.productId = Long.parseLong(node.path("product_id").asText());
        event.category = node.hasNonNull("category_id") ? node.path("category_id").asText() : null;
        event.brand = node.hasNonNull("brand") ? node.path("brand").asText() : null;
        event.raw = raw;
        if (event.eventId.isEmpty() || event.userId <= 0 || event.productId <= 0 ||
            !(event.eventType.equals("view") || event.eventType.equals("cart") ||
              event.eventType.equals("purchase") || event.eventType.equals("remove_from_cart"))) {
            throw new IllegalArgumentException("invalid analytics event identity/type");
        }
        return event;
    }

    public static EventData parse(RawRecord record) throws Exception {
        EventData event=parse(record.raw);
        event.sourceTopic=record.topic;
        event.sourcePartition=record.partition;
        event.sourceOffset=record.offset;
        return event;
    }
}
