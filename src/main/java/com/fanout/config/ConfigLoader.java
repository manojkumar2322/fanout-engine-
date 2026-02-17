package com.fanout.config;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.yaml.snakeyaml.Yaml;

import java.io.InputStream;
import java.io.FileInputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.LinkedHashMap;

/**
 * Loads and parses the application configuration from YAML.
 * Supports loading from classpath or external file path.
 */
public class ConfigLoader {

    private static final Logger log = LoggerFactory.getLogger(ConfigLoader.class);
    private static final String DEFAULT_CONFIG = "application.yaml";

    public static AppConfig load() {
        return load(DEFAULT_CONFIG);
    }

    public static AppConfig load(String configPath) {
        log.info("Loading configuration from: {}", configPath);

        // Try external file first, then classpath
        InputStream stream = null;
        try {
            Path externalPath = Path.of(configPath);
            if (Files.exists(externalPath)) {
                stream = new FileInputStream(externalPath.toFile());
                log.info("Loaded config from external file: {}", externalPath.toAbsolutePath());
            } else {
                stream = ConfigLoader.class.getClassLoader().getResourceAsStream(configPath);
                if (stream == null) {
                    throw new IllegalStateException("Configuration file not found: " + configPath);
                }
                log.info("Loaded config from classpath: {}", configPath);
            }

            return parseYaml(stream);

        } catch (IOException e) {
            throw new IllegalStateException("Failed to load configuration: " + configPath, e);
        } finally {
            if (stream != null) {
                try { stream.close(); } catch (IOException ignored) {}
            }
        }
    }

    @SuppressWarnings("unchecked")
    private static AppConfig parseYaml(InputStream stream) {
        Yaml yaml = new Yaml();
        Map<String, Object> raw = yaml.load(stream);

        AppConfig config = new AppConfig();
        Map<String, Object> fanoutMap = (Map<String, Object>) raw.get("fanout");
        if (fanoutMap == null) {
            throw new IllegalStateException("Missing 'fanout' root key in configuration");
        }

        AppConfig.FanOutConfig fanout = new AppConfig.FanOutConfig();

        // Ingestion
        Map<String, Object> ingestionMap = (Map<String, Object>) fanoutMap.get("ingestion");
        if (ingestionMap != null) {
            AppConfig.IngestionConfig ingestion = new AppConfig.IngestionConfig();
            ingestion.setFilePath((String) ingestionMap.get("file-path"));
            ingestion.setFileFormat(((String) ingestionMap.getOrDefault("file-format", "CSV")).toUpperCase());
            ingestion.setBatchSize((Integer) ingestionMap.getOrDefault("batch-size", 500));
            ingestion.setQueueCapacity((Integer) ingestionMap.getOrDefault("queue-capacity", 10000));
            fanout.setIngestion(ingestion);
        }

        // Observability
        Map<String, Object> obsMap = (Map<String, Object>) fanoutMap.get("observability");
        if (obsMap != null) {
            AppConfig.ObservabilityConfig obs = new AppConfig.ObservabilityConfig();
            obs.setReportIntervalSeconds((Integer) obsMap.getOrDefault("report-interval-seconds", 5));
            fanout.setObservability(obs);
        }

        // Sinks
        Map<String, Object> sinksMap = (Map<String, Object>) fanoutMap.get("sinks");
        if (sinksMap != null) {
            AppConfig.SinksConfig sinks = new AppConfig.SinksConfig();
            sinks.setRestApi(parseSinkConfig((Map<String, Object>) sinksMap.get("rest-api")));
            sinks.setGrpc(parseSinkConfig((Map<String, Object>) sinksMap.get("grpc")));
            sinks.setMessageQueue(parseSinkConfig((Map<String, Object>) sinksMap.get("message-queue")));
            sinks.setWideColumnDb(parseSinkConfig((Map<String, Object>) sinksMap.get("wide-column-db")));
            fanout.setSinks(sinks);
        }

        // DLQ
        Map<String, Object> dlqMap = (Map<String, Object>) fanoutMap.get("dlq");
        if (dlqMap != null) {
            AppConfig.DlqConfig dlq = new AppConfig.DlqConfig();
            dlq.setEnabled((Boolean) dlqMap.getOrDefault("enabled", true));
            dlq.setOutputFile((String) dlqMap.getOrDefault("output-file", "output/dlq.jsonl"));
            fanout.setDlq(dlq);
        }

        config.setFanout(fanout);
        return config;
    }

    private static AppConfig.SinkConfig parseSinkConfig(Map<String, Object> map) {
        if (map == null) return null;
        AppConfig.SinkConfig sink = new AppConfig.SinkConfig();
        sink.setEnabled((Boolean) map.getOrDefault("enabled", true));
        sink.setEndpoint((String) map.get("endpoint"));
        sink.setHost((String) map.get("host"));
        Object port = map.get("port");
        if (port != null) sink.setPort((Integer) port);
        sink.setBroker((String) map.get("broker"));
        sink.setTopic((String) map.get("topic"));
        sink.setContactPoints((String) map.get("contact-points"));
        sink.setKeyspace((String) map.get("keyspace"));
        sink.setTable((String) map.get("table"));
        sink.setRateLimitPerSecond((Integer) map.getOrDefault("rate-limit-per-second", 100));
        sink.setTimeoutMs((Integer) map.getOrDefault("timeout-ms", 5000));
        sink.setMaxRetries((Integer) map.getOrDefault("max-retries", 3));
        sink.setRetryDelayMs((Integer) map.getOrDefault("retry-delay-ms", 200));
        sink.setThreadPoolSize((Integer) map.getOrDefault("thread-pool-size", 10));
        sink.setFormat(((String) map.getOrDefault("format", "JSON")).toUpperCase());
        return sink;
    }
}
