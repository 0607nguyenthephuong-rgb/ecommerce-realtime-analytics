package ecommerce.recommendation;

import java.io.Serializable;

public class RawRecord implements Serializable {
    public String raw, topic;
    public int partition;
    public long offset;
    public RawRecord() {}
    public RawRecord(String raw,String topic,int partition,long offset) {
        this.raw=raw; this.topic=topic; this.partition=partition; this.offset=offset;
    }
}
