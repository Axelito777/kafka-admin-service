package cl.duoc.pedidos360.kafka_admin_service.dto;

/** Resumen de un tópico (para listados) */
public record TopicSummaryResponse(String name, int partitions, int replicationFactor, boolean protegido) {
}
