package cl.duoc.pedidos360.kafka_admin_service.config;

import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Propiedades propias del servicio (prefijo "kafka.admin" en application.properties).
 */
@Getter
@Setter
@ConfigurationProperties(prefix = "kafka.admin")
public class KafkaAdminProperties {

    /** Brokers de Kafka, ej: host:9092,host:9093,host:9094 */
    private String bootstrapServers = "localhost:9092";

    /** Tiempo máximo (ms) que esperamos a Kafka antes de responder 503 */
    private int timeoutMs = 5000;
}
