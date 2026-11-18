package cl.duoc.pedidos360.kafka_admin_service.dto;

import cl.duoc.pedidos360.kafka_admin_service.config.KafkaTopics;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/** Body de POST /kafka-admin/topics */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class CreateTopicRequest {

    // Kafka solo acepta letras, números, punto, guion y guion bajo (máx. 249)
    @NotBlank(message = "name es obligatorio")
    @Size(max = 249, message = "name no puede superar 249 caracteres")
    @Pattern(regexp = "[a-zA-Z0-9._-]+", message = "name solo puede tener letras, números, '.', '_' y '-'")
    private String name;

    @NotNull(message = "partitions es obligatorio")
    @Min(value = 1, message = "partitions debe ser al menos 1")
    private Integer partitions;

    @NotNull(message = "replicationFactor es obligatorio")
    @Min(value = 1, message = "replicationFactor debe ser al menos 1")
    @Max(value = KafkaTopics.CANTIDAD_BROKERS,
         message = "replicationFactor no puede ser mayor que la cantidad de brokers del clúster ("
                 + KafkaTopics.CANTIDAD_BROKERS + ")")
    private Integer replicationFactor;
}
