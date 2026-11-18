package cl.duoc.pedidos360.kafka_admin_service.dto;

/** Resumen de un grupo de consumidores */
public record ConsumerGroupSummaryResponse(String groupId, String state) {
}
