package ecommerce.recommendation;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** Rolling event-time minute buckets; absolute top lists are safe to replay. */
public class TrendingOperator extends KeyedProcessFunction<String, TrendingOperator.Update, String> {
    private static final ObjectMapper JSON = new ObjectMapper();
    private final long epoch;
    private transient MapState<String, Double> buckets;
    private transient ValueState<Long> dataClock;
    private transient ValueState<Long> revision;
    private transient ValueState<Long> nextEmit;

    public TrendingOperator(long epoch) { this.epoch = epoch; }

    public static class Update implements java.io.Serializable {
        public String scopeType, scopeKey;
        public long productId, eventTime;
        public double weight;
        public Update() {}
        public Update(String scopeType, String scopeKey, EventData event, double weight) {
            this.scopeType=scopeType; this.scopeKey=scopeKey; this.productId=event.productId;
            this.eventTime=event.eventTime; this.weight=weight;
        }
        public String key() { return scopeType + ":" + scopeKey; }
    }

    @Override public void open(Configuration config) {
        buckets=getRuntimeContext().getMapState(new MapStateDescriptor<>("minute-item-counts", String.class, Double.class));
        dataClock=getRuntimeContext().getState(new ValueStateDescriptor<>("data-clock", Long.class));
        revision=getRuntimeContext().getState(new ValueStateDescriptor<>("revision", Long.class));
        nextEmit=getRuntimeContext().getState(new ValueStateDescriptor<>("next-emit", Long.class));
    }

    @Override public void processElement(Update event, Context ctx, Collector<String> out) throws Exception {
        long minute=event.eventTime / 60000;
        String bucket=minute + ":" + event.productId;
        Double previous=buckets.get(bucket);
        buckets.put(bucket, (previous == null ? 0 : previous) + event.weight);
        long latest=dataClock.value() == null ? event.eventTime : Math.max(dataClock.value(),event.eventTime);
        dataClock.update(latest);
        if (nextEmit.value() == null) {
            long at=ctx.timerService().currentProcessingTime()+5000;
            nextEmit.update(at); ctx.timerService().registerProcessingTimeTimer(at);
        }
    }

    @Override public void onTimer(long at, OnTimerContext ctx, Collector<String> out) throws Exception {
        if (nextEmit.value() == null || nextEmit.value() != at) return;
        nextEmit.clear();
        if (dataClock.value() == null) return;
        long latest=dataClock.value();
        long oldest=latest / 60000 - 59;
        Map<Long,Double> scores=new HashMap<>();
        List<String> expired=new ArrayList<>();
        for (Map.Entry<String,Double> row : buckets.entries()) {
            String[] parts=row.getKey().split(":",2);
            long minute=Long.parseLong(parts[0]);
            if (minute < oldest) expired.add(row.getKey());
            else scores.merge(Long.parseLong(parts[1]),row.getValue(),Double::sum);
        }
        for (String key : expired) buckets.remove(key);
        List<Map.Entry<Long,Double>> ranking=new ArrayList<>(scores.entrySet());
        ranking.sort(Comparator.<Map.Entry<Long,Double>>comparingDouble(Map.Entry::getValue)
            .reversed().thenComparingLong(Map.Entry::getKey));
        long rev=revision.value() == null ? 1 : revision.value()+1;
        revision.update(rev);
        String scope=ctx.getCurrentKey();
        int split=scope.indexOf(':');
        ObjectNode node=JSON.createObjectNode();
        node.put("scope_type",scope.substring(0,split)); node.put("scope_key",scope.substring(split+1));
        node.put("epoch",epoch); node.put("revision",rev);
        node.put("window_end",Instant.ofEpochMilli(latest).toString());
        ArrayNode items=node.putArray("items");
        for (int i=0;i<Math.min(50,ranking.size());i++) {
            ObjectNode item=items.addObject();
            item.put("product_id",ranking.get(i).getKey()); item.put("score",ranking.get(i).getValue());
        }
        out.collect(JSON.writeValueAsString(node));
    }
}
