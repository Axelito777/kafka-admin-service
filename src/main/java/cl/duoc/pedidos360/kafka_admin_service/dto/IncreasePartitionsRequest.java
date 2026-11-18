package cl.duoc.pedidos360.kafka_admin_service.dto;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Body de PUT /kafka-admin/topics/{name}/partitions.
 * totalPartitions es el TOTAL final (así lo pide Kafka), no cuántas se agregan.
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class IncreasePartitionsRequest {

    @NotNull(message = "totalPartitions es obligatorio")
    @Min(value = 1, message = "totalPartitions debe ser al menos 1")
    private Integer totalPartitions;
}
