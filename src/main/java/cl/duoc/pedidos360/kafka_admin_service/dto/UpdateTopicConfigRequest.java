package cl.duoc.pedidos360.kafka_admin_service.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.Map;

/** Body de PUT /kafka-admin/topics/{name}/config, ej: {"configs": {"retention.ms": "86400000"}} */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class UpdateTopicConfigRequest {

    @NotEmpty(message = "configs debe tener al menos una propiedad")
    private Map<@NotBlank(message = "el nombre de la config no puede estar vacío") String,
                @NotBlank(message = "el valor de la config no puede estar vacío") String> configs;
}
