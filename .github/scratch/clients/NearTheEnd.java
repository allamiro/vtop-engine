import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.Properties;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringSerializer;

/** 200 records to partition 0, ten in a batch. The unchanged client; only its counter starts at START_SEQ. */
public class NearTheEnd {
    static Object get(Object of, String name) throws Exception {
        Class<?> type = of.getClass();
        Field field = type.getDeclaredField(name);
        field.setAccessible(true);
        return field.get(of);
    }

    static void set(Object of, String name, Object value) throws Exception {
        Field field = of.getClass().getDeclaredField(name);
        field.setAccessible(true);
        field.set(of, value);
    }

    public static void main(String[] args) throws Exception {
        int start = Integer.parseInt(System.getenv("START_SEQ"));
        Properties p = new Properties();
        p.put("bootstrap.servers", System.getenv("BOOTSTRAP"));
        p.put("key.serializer", StringSerializer.class.getName());
        p.put("value.serializer", StringSerializer.class.getName());
        p.put("enable.idempotence", "true");
        p.put("batch.size", "1150");
        p.put("linger.ms", "20");
        p.put("request.timeout.ms", "5000");
        p.put("delivery.timeout.ms", "15000");
        KafkaProducer<String, String> producer = new KafkaProducer<>(p);
        producer.partitionsFor("events");
        Object manager = get(producer, "transactionManager");
        Method ready = manager.getClass().getDeclaredMethod("hasProducerId");
        ready.setAccessible(true);
        while (!(boolean) ready.invoke(manager)) Thread.sleep(10);
        synchronized (manager) {
            Object map = get(manager, "txnPartitionMap");
            Method entryOf = map.getClass().getDeclaredMethod("getOrCreate", TopicPartition.class);
            entryOf.setAccessible(true);
            Object entry = entryOf.invoke(map, new TopicPartition("events", 0));
            set(entry, "producerIdAndEpoch", get(manager, "producerIdAndEpoch"));
            set(entry, "nextSequence", start);
            set(entry, "lastAckedSequence", start - 1);
        }
        for (int n = 0; n < 200; n++) {
            int number = n;
            String value = (n + ".".repeat(100)).substring(0, 100);
            producer.send(new ProducerRecord<>("events", 0, null, value), (meta, error) -> {
                synchronized (System.out) {
                    if (error != null) System.out.println("fail " + number + " " + error);
                    else System.out.println("ack " + number + " " + meta.offset());
                }
            });
        }
        producer.close();
    }
}
