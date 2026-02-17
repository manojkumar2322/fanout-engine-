package com.fanout.sink;

import com.fanout.config.AppConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;

/**
 * Factory that builds the list of active DataSink instances from configuration.
 * Only enabled sinks are instantiated.
 *
 * Extensibility: adding an ElasticsearchSink requires only creating the class
 * and adding one entry here — no orchestrator changes needed.
 */
public class SinkFactory {

    private static final Logger log = LoggerFactory.getLogger(SinkFactory.class);

    public static List<DataSink> createSinks(AppConfig.SinksConfig sinksConfig) {
        List<DataSink> sinks = new ArrayList<>();

        AppConfig.SinkConfig restConfig = sinksConfig.getRestApi();
        if (restConfig != null && restConfig.isEnabled()) {
            sinks.add(new RestApiSink(restConfig));
            log.info("Registered sink: RestApiSink (rate={}rps)", restConfig.getRateLimitPerSecond());
        }

        AppConfig.SinkConfig grpcConfig = sinksConfig.getGrpc();
        if (grpcConfig != null && grpcConfig.isEnabled()) {
            sinks.add(new GrpcSink(grpcConfig));
            log.info("Registered sink: GrpcSink (rate={}rps)", grpcConfig.getRateLimitPerSecond());
        }

        AppConfig.SinkConfig mqConfig = sinksConfig.getMessageQueue();
        if (mqConfig != null && mqConfig.isEnabled()) {
            sinks.add(new MessageQueueSink(mqConfig));
            log.info("Registered sink: MessageQueueSink (rate={}rps)", mqConfig.getRateLimitPerSecond());
        }

        AppConfig.SinkConfig dbConfig = sinksConfig.getWideColumnDb();
        if (dbConfig != null && dbConfig.isEnabled()) {
            sinks.add(new WideColumnDbSink(dbConfig));
            log.info("Registered sink: WideColumnDbSink (rate={}rps)", dbConfig.getRateLimitPerSecond());
        }

        if (sinks.isEmpty()) {
            throw new IllegalStateException("No sinks are enabled. Check application.yaml.");
        }

        log.info("Total active sinks: {}", sinks.size());
        return sinks;
    }
}
