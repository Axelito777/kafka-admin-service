package cl.duoc.pedidos360.kafka_admin_service.dto;

import java.util.List;
import java.util.Map;

/**
 * Detalle de un tópico.
 * configs incluye solo las propiedades que NO son el valor por defecto de Kafka
 * (las definidas en el tópico o en el broker), para que la respuesta sea legible.
 */
public record TopicDetailResponse(
        String name,
        boolean protegido,
        int replicationFactor,
        List<PartitionInfoResponse> partitions,
        Map<String, String> configs) {
}
