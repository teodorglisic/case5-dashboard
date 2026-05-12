package test.demo.case5kafkadashboard;

import java.util.regex.Matcher;
import java.util.regex.Pattern;

public class KafkaMessage {

    private long id, delay;
    private String message;

    private static final Pattern PATTERN = Pattern.compile("id:\\s*(\\d+),\\s*delay:\\s*(\\d+)");

    public KafkaMessage(String id, String delay, String rawKafkaMessage) {
        this.id = Long.parseLong(id);
        this.delay = Long.parseLong(delay);
        this.message = rawKafkaMessage;
    }

    public static KafkaMessage parseMessage(String rawKafkaMessage) {
        if (rawKafkaMessage == null) return null;

        Matcher matcher = PATTERN.matcher(rawKafkaMessage);

        // .find() scans the string for our pattern, ignoring extra junk like "(string):" or quotes
        if (matcher.find()) {
            // group(1) is the first set of (\d+)
            String id = matcher.group(1);
            // group(2) is the second set of (\d+)
            String delay = matcher.group(2);

            // Return your fully populated object
            return new KafkaMessage(id, delay, rawKafkaMessage);
        }

        // Return null or throw an exception if the message format was completely wrong
        System.err.println("Failed to parse message: " + rawKafkaMessage);
        return null;
    }

    public long getId() {
        return id;
    }

    public long getDelay() {
        return delay;
    }

    public String getMessage() {
        return message;
    }

    @Override
    public String toString() {
        return "KafkaMessage{" +
                "id=" + id +
                ", delay=" + delay +
                ", message='" + message + '\'' +
                '}';
    }
}
