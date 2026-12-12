import com.sun.net.httpserver.HttpServer;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpExchange;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import java.util.concurrent.atomic.AtomicInteger;
// NEW KAFKA IMPORTS
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.ConsumerConfig;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.util.Collections;
import java.util.Properties;
import java.util.concurrent.Executors;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;

public class SimpleServer {
    // Pre-allocated 2-byte response for Stage A (zero GC allocation per request)
    private static final byte[] OK_BYTES = "OK".getBytes(java.nio.charset.StandardCharsets.UTF_8);

    // Observability Metrics
    private static final AtomicLong totalRequests = new AtomicLong(0);
    private static final AtomicLong totalRedisFallbacks = new AtomicLong(0);

    // Simple Circuit Breaker state for Redis
    private static final AtomicInteger redisFailures = new AtomicInteger(0);
    private static volatile long circuitOpenUntil = 0;
    private static final int FAILURE_THRESHOLD = 3;
    private static final long COOLDOWN_MS = 10_000; // 10 seconds

    private static final HikariDataSource ds;
    private static final JedisPool jedisPool;
    private static final KafkaProducer<String, String> producer; // Our Cashier
    private static final String KAFKA_TOPIC = "async_tasks";
    // A strict bounded queue: max 10 tasks waiting in RAM per container
    private static final BlockingQueue<String> workQueue = new ArrayBlockingQueue<>(10);

    static {
        String dbHost = System.getenv().getOrDefault("DB_HOST", "localhost");
        String redisHost = System.getenv().getOrDefault("REDIS_HOST", "localhost");
        String kafkaHost = System.getenv().getOrDefault("KAFKA_HOST", "localhost"); // New Env Var

        // 1. Setup DB
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl("jdbc:postgresql://" + dbHost + ":5432/milliondb");
        config.setUsername("millionsuser");
        config.setPassword("mymillionpass");
        config.setMaximumPoolSize(10);
        ds = new HikariDataSource(config);

        // 2. Setup Redis
        jedisPool = new JedisPool(redisHost, 6379);

        // 3. Setup Kafka Producer
        Properties props = new Properties();
        props.put("bootstrap.servers", kafkaHost + ":9092");
        props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        producer = new KafkaProducer<>(props);
    }

    static class MetricsHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            Runtime rt = Runtime.getRuntime();
            long usedMemoryBytes = rt.totalMemory() - rt.freeMemory();
            int circuitOpen = (System.currentTimeMillis() < circuitOpenUntil) ? 1 : 0;

            // Prometheus plain-text exposition format
            String metrics = "# TYPE http_requests_total counter\n" +
                    "http_requests_total " + totalRequests.get() + "\n" +
                    "# TYPE redis_fallbacks_total counter\n" +
                    "redis_fallbacks_total " + totalRedisFallbacks.get() + "\n" +
                    "# TYPE redis_circuit_breaker_open gauge\n" +
                    "redis_circuit_breaker_open " + circuitOpen + "\n" +
                    "# TYPE jvm_memory_used_bytes gauge\n" +
                    "jvm_memory_used_bytes " + usedMemoryBytes + "\n";

            byte[] bytes = metrics.getBytes(java.nio.charset.StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "text/plain; version=0.0.4");
            exchange.sendResponseHeaders(200, bytes.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(bytes);
            }
        }
    }

    static class WorkHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            String task = "Job-" + UUID.randomUUID();

            // offer() tries to add without blocking. Returns false if full!
            boolean accepted = workQueue.offer(task);

            if (!accepted) {
                String error = "503 Service Unavailable - Queue full! Try again later.";
                exchange.sendResponseHeaders(503, error.length());
                try (OutputStream os = exchange.getResponseBody()) {
                    os.write(error.getBytes());
                }
                return;
            }

            String response = "200 OK - Queued " + task + " (Queue size: " + workQueue.size() + "/10)";
            exchange.sendResponseHeaders(200, response.length());
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(response.getBytes());
            }
        }
    }

    private static void startQueueWorker() {
        while (true) {
            try {
                // take() waits efficiently until a task is available
                String task = workQueue.take();
                Thread.sleep(500); // Simulate 500ms of heavy work
                System.out.println("[QUEUE WORKER] Finished: " + task);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
    }

    private static boolean isAllowed(String clientIp) {
        // 1. CIRCUIT OPEN? Skip Redis completely and fail-open!
        if (System.currentTimeMillis() < circuitOpenUntil) {
            return true;
        }

        String key = "rate_limit:" + clientIp;
        try (Jedis jedis = jedisPool.getResource()) {
            long currentCount = jedis.incr(key);
            if (currentCount == 1) {
                jedis.expire(key, 10);
            }
            // Redis succeeded! Reset failure counter
            redisFailures.set(0);
            return currentCount <= 100000;
        } catch (Exception e) {
            totalRedisFallbacks.incrementAndGet();
            // 2. REDIS FAILED: Increment failure count
            int failures = redisFailures.incrementAndGet();
            if (failures >= FAILURE_THRESHOLD) {
                circuitOpenUntil = System.currentTimeMillis() + COOLDOWN_MS;
                System.err.println("[CIRCUIT BREAKER] Redis down! Opening circuit for 10s.");
            }
            // 3. GRACEFUL DEGRADATION (Fail-open): Let the request proceed to Kafka
            return true;
        }
    }

    public static void main(String[] args) throws IOException {

        for (int i = 0; i < 4; i++) {
            Thread.ofVirtual().start(SimpleServer::startKafkaConsumer);
        }
        HttpServer server = HttpServer.create(new InetSocketAddress(8080), 0);
        server.createContext("/db", new DatabaseHandler());
        server.createContext("/async", new AsyncHandler()); // NEW ENDPOINT
        server.createContext("/work", new WorkHandler());
        server.createContext("/metrics", new MetricsHandler());
        server.createContext("/ping", new PingHandler());
        server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());

        server.start();
        System.out.println("Server started on port 8080 inside Docker (Now with Kafka)!");
    }

    // --- THE NEW KAFKA ENDPOINT (The Cashier) ---
    static class AsyncHandler implements HttpHandler {

        @Override
        public void handle(HttpExchange exchange) throws IOException {
            totalRequests.incrementAndGet();
            long startTime = System.currentTimeMillis();
            String clientIp = exchange.getRemoteAddress().getAddress().getHostAddress();
            if (!isAllowed(clientIp)) {
                String error = "429 Too Many Requests - Slow down!";
                exchange.sendResponseHeaders(429, error.length());
                try (OutputStream os = exchange.getResponseBody()) {
                    os.write(error.getBytes());
                }
                return;
            }
            // 1. Create a unique ticket ID
            String ticketId = UUID.randomUUID().toString();
            String taskData = "Send Welcome Email to User " + ticketId;

            // 2. Drop the ticket onto the Kafka rail
            ProducerRecord<String, String> record = new ProducerRecord<>(KAFKA_TOPIC, ticketId, taskData);
            producer.send(record, (metadata, exception) -> {
                if (exception != null) {
                    System.err.println("Kafka delivery failed: " + exception.getMessage());
                } // else {
                //     System.out.println("Message delivered to topic: " + metadata.topic());
                // }
            });

            // 3. Instantly return success to the user!
            String response = "Ticket " + ticketId + " queued successfully! (Took " +
                    (System.currentTimeMillis() - startTime) + "ms)";

            byte[] bytes = response.getBytes(
                    java.nio.charset.StandardCharsets.UTF_8);

            exchange.getResponseHeaders().set(
                    "Content-Type", "text/plain; charset=UTF-8");

            exchange.sendResponseHeaders(200, bytes.length);

            try (OutputStream os = exchange.getResponseBody()) {
                os.write(bytes);
            }

        }
    }

    // --- THE BACKGROUND WORKER (The Chef) ---
    private static void startKafkaConsumer() {
        String kafkaHost = System.getenv().getOrDefault("KAFKA_HOST", "localhost");
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaHost + ":9092");
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "background-workers");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                "org.apache.kafka.common.serialization.StringDeserializer");
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                "org.apache.kafka.common.serialization.StringDeserializer");
        props.put(
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG,
                "false");

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            // Subscribe to the ticket rail
            consumer.subscribe(Collections.singletonList(KAFKA_TOPIC));

            System.out.println("Background Worker listening for tasks...");

            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
                if (records.isEmpty())
                    continue;

                // Process the entire batch concurrently using Virtual Threads
                try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
                    for (var record : records) {
                        executor.submit(() -> {
                            try {
                                Thread.sleep(500); // Simulated I/O job (500ms)
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                            }
                        });
                    }
                } // try-with-resources automatically waits until every job in the batch finishes!

                // Now safely tell Kafka: "Move my bookmark past this entire batch"
                consumer.commitSync();
            }
        }
    }

    static class DatabaseHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            String response = "";
            long startTime = System.currentTimeMillis();

            // 3. We NO LONGER open a physical network socket here.
            // We just borrow an existing one from the Hikari Pool.
            try (Connection conn = ds.getConnection();
                    Statement stmt = conn.createStatement();
                    ResultSet rs = stmt.executeQuery("SELECT 'Hello from PostgreSQL!'")) {

                if (rs.next()) {
                    response = rs.getString(1);
                }

            } catch (Exception e) {
                response = "Database error: " + e.getMessage();
                e.printStackTrace();
            }

            long duration = System.currentTimeMillis() - startTime;
            response += " (Query took " + duration + "ms)";

            exchange.sendResponseHeaders(200, response.length());
            OutputStream os = exchange.getResponseBody();
            os.write(response.getBytes());
            os.close();
        }
    }

    static class PingHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            totalRequests.incrementAndGet();
            exchange.sendResponseHeaders(200, OK_BYTES.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(OK_BYTES);
            }
        }
    }
}