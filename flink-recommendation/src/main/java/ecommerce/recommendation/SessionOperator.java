package ecommerce.recommendation;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.TimeDomain;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

import java.security.MessageDigest;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** User-keyed event-time sessions. Recompute of one revisable user buffer is exact under late bridges. */
public class SessionOperator extends KeyedProcessFunction<Long, EventData, String> {
    public static final OutputTag<String> CLOSED = new OutputTag<String>("closed-sessions") {};
    public static final OutputTag<String> LATE = new OutputTag<String>("late-events") {};
    public static final OutputTag<EventData> ACCEPTED = new OutputTag<EventData>("accepted-events") {};
    // These three mirror configs/recommendation.yaml (session.gap_minutes,
    // session.allowed_lateness_minutes, session.snapshot_interval_seconds).
    // The job does not read the YAML: change both together.
    // tests/recommendation/test_config_sync.py fails if they drift apart, and
    // the regular expressions there expect this exact "<n> * 60 * 1000L" form.
    private static final long GAP = 30 * 60 * 1000L;
    private static final long LATENESS = 5 * 60 * 1000L;
    private static final long EMIT_EVERY = 5000L;
    private static final ObjectMapper JSON = new ObjectMapper();

    private final long epoch;
    private transient MapState<String, String> events;
    private transient ValueState<Long> revision;
    private transient ValueState<Long> nextEmit;
    private transient ValueState<String> currentKey;

    public SessionOperator(long epoch) { this.epoch = epoch; }

    @Override public void open(Configuration config) {
        events = getRuntimeContext().getMapState(new MapStateDescriptor<>("revisable-events", String.class, String.class));
        revision = getRuntimeContext().getState(new ValueStateDescriptor<>("revision", Long.class));
        nextEmit = getRuntimeContext().getState(new ValueStateDescriptor<>("next-emit", Long.class));
        currentKey = getRuntimeContext().getState(new ValueStateDescriptor<>("current-key", String.class));
    }

    @Override public void processElement(EventData event, Context ctx, Collector<String> out) throws Exception {
        long watermark = ctx.timerService().currentWatermark();
        if (watermark != Long.MIN_VALUE && event.eventTime + GAP + LATENESS < watermark) {
            ctx.output(LATE, late(event, "beyond_revisable_watermark"));
            return;
        }
        String old = events.get(event.eventId);
        if (old != null) {
            if (!JSON.readValue(old, EventData.class).raw.equals(event.raw))
                ctx.output(LATE, late(event, "conflicting_duplicate_id"));
            return;
        }
        events.put(event.eventId, JSON.writeValueAsString(event));
        ctx.output(ACCEPTED, event);
        long nextRevision = revision.value() == null ? 1 : revision.value() + 1;
        revision.update(nextRevision);
        ctx.timerService().registerEventTimeTimer(event.eventTime + GAP + LATENESS + 1);
        List<List<EventData>> sessions = sessions();
        String newKey = sessions.isEmpty() ? null : sessionKey(sessions.get(sessions.size() - 1));
        String previous = currentKey.value();
        if (previous != null && !previous.equals(newKey)) {
            ctx.output(CLOSED, closed(previous, event.userId, nextRevision, "replaced"));
            out.collect(tombstone(previous, event.userId, nextRevision));
        }
        currentKey.update(newKey);
        if (nextEmit.value() == null) {
            long at = ctx.timerService().currentProcessingTime() + EMIT_EVERY;
            nextEmit.update(at);
            ctx.timerService().registerProcessingTimeTimer(at);
        }
    }

    @Override public void onTimer(long at, OnTimerContext ctx, Collector<String> out) throws Exception {
        if (ctx.timeDomain() == TimeDomain.PROCESSING_TIME) {
            if (nextEmit.value() != null && nextEmit.value() == at) {
                nextEmit.clear();
                List<List<EventData>> groups = sessions();
                if (!groups.isEmpty()) out.collect(snapshot(groups.get(groups.size() - 1),
                    revision.value(), ctx.timerService().currentWatermark()));
            }
            return;
        }
        List<List<EventData>> groups = sessions();
        long watermark = ctx.timerService().currentWatermark();
        List<String> removeIds = new ArrayList<>();
        for (List<EventData> group : groups) {
            EventData last = group.get(group.size() - 1);
            if (watermark <= last.eventTime + GAP + LATENESS) continue;
            String key = sessionKey(group);
            ctx.output(CLOSED, closed(key, last.userId, revision.value(), "final"));
            if (key.equals(currentKey.value())) {
                out.collect(tombstone(key, last.userId, revision.value()));
                currentKey.clear();
            }
            for (EventData event : group) removeIds.add(event.eventId);
        }
        for (String id : removeIds) events.remove(id);
    }

    private List<List<EventData>> sessions() throws Exception {
        List<EventData> ordered = new ArrayList<>();
        for (String raw : events.values()) ordered.add(JSON.readValue(raw, EventData.class));
        return canonicalSessions(ordered);
    }

    static List<List<EventData>> canonicalSessions(List<EventData> ordered) {
        ordered.sort(Comparator.comparingLong((EventData e) -> e.eventTime).thenComparing(e -> e.eventId));
        List<List<EventData>> groups = new ArrayList<>();
        for (EventData event : ordered) {
            if (groups.isEmpty() || event.eventTime - groups.get(groups.size() - 1)
                    .get(groups.get(groups.size() - 1).size() - 1).eventTime > GAP) groups.add(new ArrayList<>());
            groups.get(groups.size() - 1).add(event);
        }
        return groups;
    }

    static String sessionKey(List<EventData> group) throws Exception {
        EventData first = group.get(0);
        String input = sized("session-v1") + sized(Long.toString(first.userId)) + sized(first.eventId);
        byte[] bytes = MessageDigest.getInstance("SHA-256").digest(input.getBytes(java.nio.charset.StandardCharsets.UTF_8));
        StringBuilder hex = new StringBuilder();
        for (byte value : bytes) hex.append(String.format("%02x", value & 0xff));
        return hex.toString();
    }

    private static String sized(String value) {
        return value.codePointCount(0, value.length()) + ":" + value;
    }

    private String snapshot(List<EventData> group, long rev, long watermark) throws Exception {
        EventData last = group.get(group.size() - 1);
        ObjectNode root = JSON.createObjectNode();
        root.put("user_id", last.userId); root.put("session_key", sessionKey(group));
        root.put("epoch", epoch); root.put("revision", rev); root.put("status", "active");
        root.put("last_event_time", Instant.ofEpochMilli(last.eventTime).toString());
        if (watermark != Long.MIN_VALUE) root.put("event_time_coverage", Instant.ofEpochMilli(watermark).toString());
        ObjectNode offsets=root.putObject("source_offsets");
        Map<String,Long> offsetValues=new HashMap<>();
        for (EventData event : group) {
            if (event.sourceTopic != null)
                offsetValues.merge(event.sourceTopic+":"+event.sourcePartition,event.sourceOffset,Math::max);
        }
        offsetValues.forEach(offsets::put);
        ObjectNode payload = root.putObject("payload");
        Map<Long, Double> weight = new HashMap<>();
        Map<Long, String> categories = new HashMap<>(), brands = new HashMap<>();
        Map<Long, String> cartOps = new HashMap<>();
        List<Long> recent = new ArrayList<>();
        Set<Long> purchased = new HashSet<>();
        int views=0, carts=0, purchases=0, removes=0, positive=0;
        for (EventData event : group) {
            double w = event.eventType.equals("purchase") ? 6 : event.eventType.equals("cart") ? 3 :
                       event.eventType.equals("view") ? 1 : 0;
            if (w > 0) {
                positive++;
                weight.merge(event.productId, w, Math::max);
                recent.remove(event.productId); recent.add(event.productId);
                if (event.category != null) categories.put(event.productId, event.category);
                if (event.brand != null) brands.put(event.productId, event.brand);
            }
            switch (event.eventType) {
                case "view": views++; break;
                case "cart": carts++; cartOps.put(event.productId, "present"); break;
                case "purchase": purchases++; purchased.add(event.productId); cartOps.put(event.productId, "absent"); break;
                default: removes++; cartOps.put(event.productId, "absent");
            }
        }
        payload.put("positive_count", positive); payload.put("view_count", views);
        payload.put("cart_count", carts); payload.put("purchase_count", purchases);
        payload.put("remove_count", removes); payload.put("unique_items", weight.size());
        payload.put("duration_seconds", (last.eventTime-group.get(0).eventTime)/1000.0);
        payload.put("last_age_seconds", 0);
        ArrayNode recentNode = payload.putArray("recent_items");
        for (int i=Math.max(0, recent.size()-20); i<recent.size(); i++) recentNode.add(recent.get(i));
        ArrayNode cartNode = payload.putArray("current_cart");
        cartOps.entrySet().stream().filter(e -> e.getValue().equals("present"))
            .map(Map.Entry::getKey).sorted().forEach(cartNode::add);
        ArrayNode purchasedNode = payload.putArray("purchased_items");
        purchased.stream().sorted().forEach(purchasedNode::add);
        ObjectNode categoryNode = payload.putObject("category_affinity");
        ObjectNode brandNode = payload.putObject("brand_affinity");
        Map<String, Double> categoryMass = new HashMap<>(), brandMass = new HashMap<>();
        for (Map.Entry<Long, Double> entry : weight.entrySet()) {
            if (categories.containsKey(entry.getKey())) categoryMass.merge(categories.get(entry.getKey()), entry.getValue(), Double::sum);
            if (brands.containsKey(entry.getKey())) brandMass.merge(brands.get(entry.getKey()), entry.getValue(), Double::sum);
        }
        double categoryTotal = categoryMass.values().stream().mapToDouble(Double::doubleValue).sum();
        double brandTotal = brandMass.values().stream().mapToDouble(Double::doubleValue).sum();
        categoryMass.forEach((key, value) -> categoryNode.put(key, value/categoryTotal));
        brandMass.forEach((key, value) -> brandNode.put(key, value/brandTotal));
        payload.put("unique_categories", categoryMass.size()); payload.put("unique_brands", brandMass.size());
        return JSON.writeValueAsString(root);
    }

    private String tombstone(String key, long user, long rev) throws Exception {
        ObjectNode node = JSON.createObjectNode();
        node.put("user_id", user); node.put("session_key", key); node.put("epoch", epoch);
        node.put("revision", rev); node.put("status", "tombstone");
        return JSON.writeValueAsString(node);
    }

    private String closed(String key, long user, long rev, String status) throws Exception {
        ObjectNode node = JSON.createObjectNode();
        node.put("user_id", user); node.put("session_key", key); node.put("epoch", epoch);
        node.put("revision", rev); node.put("status", status);
        return JSON.writeValueAsString(node);
    }

    private String late(EventData event, String reason) throws Exception {
        ObjectNode node = JSON.createObjectNode();
        node.put("user_id", event.userId); node.put("event_id", event.eventId);
        node.put("reason", reason); node.set("event", JSON.readTree(event.raw));
        node.put("source_topic",event.sourceTopic);
        node.put("source_partition",event.sourcePartition);
        node.put("source_offset",event.sourceOffset);
        return JSON.writeValueAsString(node);
    }
}
