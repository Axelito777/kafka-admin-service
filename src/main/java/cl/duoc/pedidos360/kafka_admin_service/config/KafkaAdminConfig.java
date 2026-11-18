package cl.duoc.pedidos360.kafka_admin_service.config;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaAdmin;

import java.util.HashMap;
import java.util.Map;

/**
 * Configura el cliente de administración de Kafka.
 * NO declara beans NewTopic: los tópicos se crean con el script de kafka-infra.
 */
@Configuration
public class KafkaAdminConfig {

    @Bean
    public KafkaAdmin kafkaAdmin(KafkaAdminProperties props) {
        Map<String, Object> config = new HashMap<>();
        config.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, props.getBootstrapServers());
        // Timeouts cortos: si Kafka no responde, fallamos rápido (503) en vez de colgar la petición
        config.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, props.getTimeoutMs());
        config.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, props.getTimeoutMs());

        KafkaAdmin kafkaAdmin = new KafkaAdmin(config);
        kafkaAdmin.setAutoCreate(false); // nunca crear tópicos al arrancar
        return kafkaAdmin;
    }

    /**
     * AdminClient construido con las mismas properties de KafkaAdmin.
     * Crearlo no conecta al broker; la conexión ocurre en la primera operación.
     * Spring llama a close() al apagar la aplicación.
     */
    @Bean
    public AdminClient adminClient(KafkaAdmin kafkaAdmin) {
        return AdminClient.create(kafkaAdmin.getConfigurationProperties());
    }
}
