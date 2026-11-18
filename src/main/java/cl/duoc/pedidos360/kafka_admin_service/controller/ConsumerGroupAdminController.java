package cl.duoc.pedidos360.kafka_admin_service.controller;

import cl.duoc.pedidos360.kafka_admin_service.dto.ConsumerGroupDetailResponse;
import cl.duoc.pedidos360.kafka_admin_service.dto.ConsumerGroupSummaryResponse;
import cl.duoc.pedidos360.kafka_admin_service.service.KafkaAdminService;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

/** Endpoints de consulta de grupos de consumidores (solo lectura) */
@RestController
@RequestMapping("/kafka-admin/consumer-groups")
@RequiredArgsConstructor
public class ConsumerGroupAdminController {

    private final KafkaAdminService kafkaAdminService;

    @GetMapping
    public List<ConsumerGroupSummaryResponse> listar() {
        return kafkaAdminService.listarGrupos();
    }

    @GetMapping("/{groupId}")
    public ConsumerGroupDetailResponse describir(@PathVariable String groupId) {
        return kafkaAdminService.describirGrupo(groupId);
    }
}
