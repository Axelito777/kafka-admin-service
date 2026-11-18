package cl.duoc.pedidos360.kafka_admin_service.dto;

import java.util.List;

/** Detalle de un grupo de consumidores con el lag por partición */
public record ConsumerGroupDetailResponse(
        String groupId,
        String state,
        int members,
        long totalLag,
        List<PartitionLagResponse> partitions) {
}
