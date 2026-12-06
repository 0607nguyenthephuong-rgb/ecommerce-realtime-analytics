package ecommerce.recommendation;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.Serializable;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;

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

    private static final DateTimeFormatter CSV_TIME=DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss 'UTC'");

    public EventData() {}

    /** Accepts ISO-8601 with an offset (Kafka replay) and the raw CSV form "yyyy-MM-dd HH:mm:ss UTC". */
    static long parseTime(String text) {
        String value=text.trim();
        if (value.endsWith("UTC") && value.length() > 10 && value.charAt(10) == ' ')
            return LocalDateTime.parse(value,CSV_TIME).toInstant(ZoneOffset.UTC).toEpochMilli();
        return OffsetDateTime.parse(value).toInstant().toEpochMilli();
    }

    private static String text(JsonNode node,String field) {
        if (!node.hasNonNull(field)) return null;
        String value=node.path(field).asText().trim();
        return value.isEmpty() ? null : value;
    }

    public static EventData parse(String raw) throws Exception {
        JsonNode node = new ObjectMapper().readTree(raw);
        EventData event = new EventData();
        event.eventId = node.path("event_id").asText();
        event.eventTime = parseTime(node.path("event_time").asText());
        event.eventType = node.path("event_type").asText();
        event.userId = Long.parseLong(node.path("user_id").asText());
        event.productId = Long.parseLong(node.path("product_id").asText());
        // Cùng khóa danh mục với phía Python: category_id, nếu thiếu thì category_code.
        String category = text(node, "category_id");
        event.category = category != null ? category : text(node, "category_code");
        event.brand = text(node, "brand");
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
