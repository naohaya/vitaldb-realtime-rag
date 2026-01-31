package app;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import org.apache.flink.api.common.eventtime.*;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.*;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.SlidingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

public class VitalsWindowJob {

  static class Vitals {
    int caseid;
    long tsMillis;  // event-time
    Double sbp, mbp, dbp, hr, spo2;
  }

  static class WindowOut {
    int caseid;
    long startMillis;
    long endMillis;

    // simple stats
    Double mbp_mean, mbp_min, mbp_last;
    Double hr_mean,  hr_min,  hr_last;
    Double spo2_mean, spo2_min, spo2_last;

    double missingRate;
    long n;
  }

  public static void main(String[] args) throws Exception {
    ParameterTool p = ParameterTool.fromArgs(args);
    String kafka = p.get("kafka", "kafka:9092");
    String rawTopic = p.get("rawTopic", "vitals_raw");
    String windowTopic = p.get("windowTopic", "vitals_windows");
    int win = p.getInt("win", 120);
    int slide = p.getInt("slide", 10);

    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.getConfig().setAutoWatermarkInterval(1000);

    KafkaSource<String> source = KafkaSource.<String>builder()
        .setBootstrapServers(kafka)
        .setTopics(rawTopic)
        .setGroupId("flink-window")
        .setStartingOffsets(OffsetsInitializer.earliest())
        .setValueOnlyDeserializer(new SimpleStringSchema())
        .build();

    ObjectMapper om = new ObjectMapper();

    DataStream<Vitals> vitals = env.fromSource(
            source,
            WatermarkStrategy
                .<String>forBoundedOutOfOrderness(java.time.Duration.ofSeconds(2))
                .withTimestampAssigner((event, ts) -> {
                  try {
                    JsonNode n = om.readTree(event);
                    double t = n.get("t").asDouble();
                    return (long)(t * 1000.0);
                  } catch (Exception e) {
                    return System.currentTimeMillis();
                  }
                }),
            "kafka-raw")
        .map(s -> {
          JsonNode n = om.readTree(s);
          Vitals v = new Vitals();
          v.caseid = n.get("caseid").asInt();
          v.tsMillis = (long)(n.get("t").asDouble() * 1000.0);
          v.sbp = n.get("art_sbp").isNull() ? null : n.get("art_sbp").asDouble();
          v.mbp = n.get("art_mbp").isNull() ? null : n.get("art_mbp").asDouble();
          v.dbp = n.get("art_dbp").isNull() ? null : n.get("art_dbp").asDouble();
          v.hr  = n.get("hr").isNull() ? null : n.get("hr").asDouble();
          v.spo2= n.get("spo2").isNull() ? null : n.get("spo2").asDouble();
          return v;
        });

    SingleOutputStreamOperator<String> windows = vitals
        .keyBy(v -> v.caseid)
        .window(SlidingEventTimeWindows.of(Time.seconds(win), Time.seconds(slide)))
        .process(new ProcessWindowFunction<Vitals, String, Integer, TimeWindow>() {
          @Override
          public void process(Integer key, Context ctx, Iterable<Vitals> elements, Collector<String> out) throws Exception {
            List<Vitals> list = new ArrayList<>();
            for (Vitals v : elements) list.add(v);
            long n = list.size();

            WindowOut w = new WindowOut();
            w.caseid = key;
            w.startMillis = ctx.window().getStart();
            w.endMillis = ctx.window().getEnd();
            w.n = n;

            // compute stats per signal
            w.mbp_mean = mean(list, "mbp"); w.mbp_min = min(list, "mbp"); w.mbp_last = last(list, "mbp");
            w.hr_mean  = mean(list, "hr");  w.hr_min  = min(list, "hr");  w.hr_last  = last(list, "hr");
            w.spo2_mean= mean(list, "spo2");w.spo2_min= min(list, "spo2");w.spo2_last= last(list, "spo2");

            long missing = 0;
            for (Vitals v : list) {
              if (v.mbp == null) missing++;
              if (v.hr == null)  missing++;
              if (v.spo2 == null)missing++;
            }
            // 3 signals 기준 missing rate
            w.missingRate = n == 0 ? 1.0 : (double)missing / (double)(n * 3L);

            // output JSON
            String json = String.format(
                "{\"caseid\":%d,\"window\":{\"start\":\"%s\",\"end\":\"%s\"},\"stats\":{" +
                    "\"mbp\":{\"last\":%s,\"mean\":%s,\"min\":%s}," +
                    "\"hr\":{\"last\":%s,\"mean\":%s,\"min\":%s}," +
                    "\"spo2\":{\"last\":%s,\"mean\":%s,\"min\":%s}" +
                    "},\"quality\":{\"missing_rate\":%.6f},\"n\":%d}",
                w.caseid,
                Instant.ofEpochMilli(w.startMillis).toString(),
                Instant.ofEpochMilli(w.endMillis).toString(),
                num(w.mbp_last), num(w.mbp_mean), num(w.mbp_min),
                num(w.hr_last),  num(w.hr_mean),  num(w.hr_min),
                num(w.spo2_last),num(w.spo2_mean),num(w.spo2_min),
                w.missingRate,
                w.n
            );
            out.collect(json);
          }

          Double mean(List<Vitals> l, String field) {
            double s=0; long c=0;
            for (Vitals v: l){
              Double x = get(v, field);
              if (x!=null){ s+=x; c++; }
            }
            return c==0? null : s/c;
          }
          Double min(List<Vitals> l, String field) {
            Double m=null;
            for (Vitals v: l){
              Double x=get(v, field);
              if (x==null) continue;
              if (m==null || x<m) m=x;
            }
            return m;
          }
          Double last(List<Vitals> l, String field) {
            // list is window iterable order; assume last iterated is approx last
            Double x=null;
            for (Vitals v: l){
              Double t=get(v, field);
              if (t!=null) x=t;
            }
            return x;
          }
          Double get(Vitals v, String f){
            return switch(f){
              case "mbp" -> v.mbp;
              case "hr" -> v.hr;
              case "spo2" -> v.spo2;
              default -> null;
            };
          }
          String num(Double d){
            return d==null ? "null" : String.format("%.6f", d);
          }
        });

    KafkaSink<String> sink = KafkaSink.<String>builder()
        .setBootstrapServers(kafka)
        .setRecordSerializer(
            KafkaRecordSerializationSchema.builder()
                .setTopic(windowTopic)
                .setValueSerializationSchema(new SimpleStringSchema())
                .build()
        )
        .build();

    windows.sinkTo(sink);

    env.execute("Vitals Window Aggregation Job");
  }
}
