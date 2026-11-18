package cl.duoc.pedidos360.kafka_admin_service.dto;

/**
 * Avance de un grupo en una partición:
 *  currentOffset = hasta dónde leyó (confirmó) el grupo
 *  endOffset     = último offset escrito en la partición
 *  lag           = mensajes pendientes por leer (endOffset - currentOffset)
 */
public record PartitionLagResponse(String topic, int partition, long currentOffset, long endOffset, long lag) {
}
