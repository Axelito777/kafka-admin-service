package cl.duoc.pedidos360.kafka_admin_service.dto;

import java.util.List;

/**
 * Estado de una partición: broker líder, brokers con copia (replicas)
 * y copias al día (isr = in-sync replicas). leader es null si no hay líder.
 */
public record PartitionInfoResponse(int partition, Integer leader, List<Integer> replicas, List<Integer> isr) {
}
