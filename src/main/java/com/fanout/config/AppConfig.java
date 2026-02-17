package com.fanout.config;

import java.util.Map;

/**
 * Root configuration object mapped from application.yaml.
 */
public class AppConfig {

    private FanOutConfig fanout;

    public FanOutConfig getFanout() { return fanout; }
    public void setFanout(FanOutConfig fanout) { this.fanout = fanout; }

    public static class FanOutConfig {
        private IngestionConfig ingestion;
        private ObservabilityConfig observability;
        private SinksConfig sinks;
        private DlqConfig dlq;

        public IngestionConfig getIngestion() { return ingestion; }
        public void setIngestion(IngestionConfig ingestion) { this.ingestion = ingestion; }
        public ObservabilityConfig getObservability() { return observability; }
        public void setObservability(ObservabilityConfig observability) { this.observability = observability; }
        public SinksConfig getSinks() { return sinks; }
        public void setSinks(SinksConfig sinks) { this.sinks = sinks; }
        public DlqConfig getDlq() { return dlq; }
        public void setDlq(DlqConfig dlq) { this.dlq = dlq; }
    }

    public static class IngestionConfig {
        private String filePath;
        private String fileFormat;
        private int batchSize = 500;
        private int queueCapacity = 10000;

        public String getFilePath() { return filePath; }
        public void setFilePath(String filePath) { this.filePath = filePath; }
        public String getFileFormat() { return fileFormat; }
        public void setFileFormat(String fileFormat) { this.fileFormat = fileFormat; }
        public int getBatchSize() { return batchSize; }
        public void setBatchSize(int batchSize) { this.batchSize = batchSize; }
        public int getQueueCapacity() { return queueCapacity; }
        public void setQueueCapacity(int queueCapacity) { this.queueCapacity = queueCapacity; }
    }

    public static class ObservabilityConfig {
        private int reportIntervalSeconds = 5;

        public int getReportIntervalSeconds() { return reportIntervalSeconds; }
        public void setReportIntervalSeconds(int v) { this.reportIntervalSeconds = v; }
    }

    public static class SinksConfig {
        private SinkConfig restApi;
        private SinkConfig grpc;
        private SinkConfig messageQueue;
        private SinkConfig wideColumnDb;

        // YAML key: rest-api
        public SinkConfig getRestApi() { return restApi; }
        public void setRestApi(SinkConfig restApi) { this.restApi = restApi; }
        public SinkConfig getGrpc() { return grpc; }
        public void setGrpc(SinkConfig grpc) { this.grpc = grpc; }
        // YAML key: message-queue
        public SinkConfig getMessageQueue() { return messageQueue; }
        public void setMessageQueue(SinkConfig messageQueue) { this.messageQueue = messageQueue; }
        // YAML key: wide-column-db
        public SinkConfig getWideColumnDb() { return wideColumnDb; }
        public void setWideColumnDb(SinkConfig wideColumnDb) { this.wideColumnDb = wideColumnDb; }
    }

    public static class SinkConfig {
        private boolean enabled = true;
        private String endpoint;
        private String host;
        private int port;
        private String broker;
        private String topic;
        private String contactPoints;
        private String keyspace;
        private String table;
        private int rateLimitPerSecond = 100;
        private int timeoutMs = 5000;
        private int maxRetries = 3;
        private int retryDelayMs = 200;
        private int threadPoolSize = 10;
        private String format;

        public boolean isEnabled() { return enabled; }
        public void setEnabled(boolean enabled) { this.enabled = enabled; }
        public String getEndpoint() { return endpoint; }
        public void setEndpoint(String endpoint) { this.endpoint = endpoint; }
        public String getHost() { return host; }
        public void setHost(String host) { this.host = host; }
        public int getPort() { return port; }
        public void setPort(int port) { this.port = port; }
        public String getBroker() { return broker; }
        public void setBroker(String broker) { this.broker = broker; }
        public String getTopic() { return topic; }
        public void setTopic(String topic) { this.topic = topic; }
        public String getContactPoints() { return contactPoints; }
        public void setContactPoints(String contactPoints) { this.contactPoints = contactPoints; }
        public String getKeyspace() { return keyspace; }
        public void setKeyspace(String keyspace) { this.keyspace = keyspace; }
        public String getTable() { return table; }
        public void setTable(String table) { this.table = table; }
        public int getRateLimitPerSecond() { return rateLimitPerSecond; }
        public void setRateLimitPerSecond(int rateLimitPerSecond) { this.rateLimitPerSecond = rateLimitPerSecond; }
        public int getTimeoutMs() { return timeoutMs; }
        public void setTimeoutMs(int timeoutMs) { this.timeoutMs = timeoutMs; }
        public int getMaxRetries() { return maxRetries; }
        public void setMaxRetries(int maxRetries) { this.maxRetries = maxRetries; }
        public int getRetryDelayMs() { return retryDelayMs; }
        public void setRetryDelayMs(int retryDelayMs) { this.retryDelayMs = retryDelayMs; }
        public int getThreadPoolSize() { return threadPoolSize; }
        public void setThreadPoolSize(int threadPoolSize) { this.threadPoolSize = threadPoolSize; }
        public String getFormat() { return format; }
        public void setFormat(String format) { this.format = format; }
    }

    public static class DlqConfig {
        private boolean enabled = true;
        private String outputFile = "output/dlq.jsonl";

        public boolean isEnabled() { return enabled; }
        public void setEnabled(boolean enabled) { this.enabled = enabled; }
        public String getOutputFile() { return outputFile; }
        public void setOutputFile(String outputFile) { this.outputFile = outputFile; }
    }
}
