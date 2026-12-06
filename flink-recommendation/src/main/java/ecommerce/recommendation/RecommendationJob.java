package ecommerce.recommendation;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.contrib.streaming.state.EmbeddedRocksDBStateBackend;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.kafka.shaded.org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.flink.kafka.shaded.org.apache.kafka.clients.consumer.OffsetResetStrategy;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.io.IOException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Analytics event stream to revisable sessions and rolling trending snapshots. */
public class RecommendationJob {
    private static final Logger LOG=LoggerFactory.getLogger(RecommendationJob.class);
    static final OutputTag<String> INVALID=new OutputTag<String>("invalid-analytics") {};

    public static class RecordSchema implements KafkaRecordDeserializationSchema<RawRecord> {
        @Override public void deserialize(ConsumerRecord<byte[],byte[]> record, Collector<RawRecord> out) throws IOException {
            out.collect(new RawRecord(record.value() == null ? "" : new String(record.value(),StandardCharsets.UTF_8),
                record.topic(),record.partition(),record.offset()));
        }
        @Override public TypeInformation<RawRecord> getProducedType() { return TypeInformation.of(RawRecord.class); }
    }

    public static class ParseEvent extends ProcessFunction<RawRecord,EventData> {
        @Override public void processElement(RawRecord record, Context ctx, Collector<EventData> out) {
            try { out.collect(EventData.parse(record)); }
            catch (Exception error) {
                try {
                    ObjectNode node=new ObjectMapper().createObjectNode();
                    node.put("reason","invalid_analytics_event"); node.put("detail",error.getMessage());
                    node.put("source_topic",record.topic); node.put("source_partition",record.partition);
                    node.put("source_offset",record.offset); node.put("raw",record.raw);
                    ctx.output(INVALID,node.toString());
                    LOG.warn("Bỏ qua sự kiện không hợp lệ ({}:{}@{}): {}",
                        record.topic,record.partition,record.offset,error.getMessage());
                } catch (Exception ignored) { throw new IllegalArgumentException(error); }
            }
        }
    }
    public static class KeySchema implements SerializationSchema<String> {
        private final String topic;
        public KeySchema(String topic) { this.topic=topic; }
        @Override public byte[] serialize(String value) {
            try {
                JsonNode node=new ObjectMapper().readTree(value);
                if (topic.equals("ecommerce.reco.trending_snapshots"))
                    return (node.get("scope_type").asText()+":"+node.get("scope_key").asText())
                        .getBytes(StandardCharsets.UTF_8);
                JsonNode key=node.has("user_id") ? node.get("user_id") :
                    node.has("session_key") ? node.get("session_key") : node.get("scope_key");
                return key.asText().getBytes(StandardCharsets.UTF_8);
            } catch (Exception exc) { throw new IllegalArgumentException(exc); }
        }
    }

    static KafkaSink<String> sink(String brokers, String topic) {
        return KafkaSink.<String>builder().setBootstrapServers(brokers)
            .setRecordSerializer(KafkaRecordSerializationSchema.<String>builder()
                .setTopic(topic).setKeySerializationSchema(new KeySchema(topic))
                .setValueSerializationSchema(new SimpleStringSchema()).build())
            .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE).build();
    }

    @SuppressWarnings("deprecation")
    public static void main(String[] args) throws Exception {
        String brokers=System.getenv().getOrDefault("RECO_KAFKA_BOOTSTRAP","kafka:19092");
        String topic=System.getenv().getOrDefault("RECO_ANALYTICS_TOPIC","ecommerce.events.replay");
        long epoch=Long.parseLong(System.getenv().getOrDefault("RECO_STREAM_EPOCH","1"));
        StreamExecutionEnvironment env=StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        env.setStateBackend(new EmbeddedRocksDBStateBackend(true));
        env.enableCheckpointing(10000);
        KafkaSource<RawRecord> source=KafkaSource.<RawRecord>builder().setBootstrapServers(brokers)
            .setTopics(topic).setGroupId("flink-recommendation")
            .setStartingOffsets(OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST))
            .setDeserializer(new RecordSchema()).build();
        SingleOutputStreamOperator<EventData> parsed=env.fromSource(source,WatermarkStrategy.noWatermarks(),"analytics")
            .uid("reco-analytics-source")
            .process(new ParseEvent()).uid("reco-event-parser");
        // Sự kiện không hợp lệ chỉ được ghi log (xem ParseEvent); không có topic dead-letter.
        DataStream<EventData> events=parsed
            .assignTimestampsAndWatermarks(WatermarkStrategy.<EventData>forBoundedOutOfOrderness(Duration.ofMinutes(5))
                .withTimestampAssigner((event,recordTime) -> event.eventTime)
                .withIdleness(Duration.ofSeconds(30))).uid("reco-watermarks");
        SingleOutputStreamOperator<String> sessions=events.keyBy(event -> event.userId)
            .process(new SessionOperator(epoch)).uid("reco-sessions");
        sessions.sinkTo(sink(brokers,"ecommerce.reco.session_snapshots"));
        DataStream<TrendingOperator.Update> updates=sessions.getSideOutput(SessionOperator.ACCEPTED)
            .flatMap((EventData event,Collector<TrendingOperator.Update> out) -> {
                double weight=event.eventType.equals("purchase") ? 6 :
                    event.eventType.equals("cart") ? 3 : event.eventType.equals("view") ? 1 : 0;
                if (weight > 0) {
                    out.collect(new TrendingOperator.Update("global","all",event,weight));
                    if (event.category != null)
                        out.collect(new TrendingOperator.Update("category",event.category,event,weight));
                }
            }).returns(TrendingOperator.Update.class).uid("reco-trend-updates");
        updates.keyBy(TrendingOperator.Update::key).process(new TrendingOperator(epoch))
            .uid("reco-trending")
            .sinkTo(sink(brokers,"ecommerce.reco.trending_snapshots"));
        env.execute("ecommerce-recommendation");
    }
}
