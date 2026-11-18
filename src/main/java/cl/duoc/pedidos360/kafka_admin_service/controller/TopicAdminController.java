package cl.duoc.pedidos360.kafka_admin_service.controller;

import cl.duoc.pedidos360.kafka_admin_service.dto.CreateTopicRequest;
import cl.duoc.pedidos360.kafka_admin_service.dto.IncreasePartitionsRequest;
import cl.duoc.pedidos360.kafka_admin_service.dto.TopicDetailResponse;
import cl.duoc.pedidos360.kafka_admin_service.dto.TopicSummaryResponse;
import cl.duoc.pedidos360.kafka_admin_service.dto.UpdateTopicConfigRequest;
import cl.duoc.pedidos360.kafka_admin_service.service.KafkaAdminService;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

/**
 * Endpoints de administración de tópicos. Solo recibe, valida y delega al service.
 * El rol Admin lo verifica AdminRoleInterceptor antes de llegar aquí.
 */
@RestController
@RequestMapping("/kafka-admin/topics")
@RequiredArgsConstructor
public class TopicAdminController {

    private final KafkaAdminService kafkaAdminService;

    @GetMapping
    public List<TopicSummaryResponse> listar() {
        return kafkaAdminService.listarTopicos();
    }

    @PostMapping
    public ResponseEntity<TopicSummaryResponse> crear(@Valid @RequestBody CreateTopicRequest request) {
        return ResponseEntity.status(HttpStatus.CREATED).body(kafkaAdminService.crearTopico(request));
    }

    @GetMapping("/{name}")
    public TopicDetailResponse describir(@PathVariable String name) {
        return kafkaAdminService.describirTopico(name);
    }

    @DeleteMapping("/{name}")
    public ResponseEntity<Void> eliminar(@PathVariable String name) {
        kafkaAdminService.eliminarTopico(name);
        return ResponseEntity.noContent().build();
    }

    @PutMapping("/{name}/config")
    public TopicDetailResponse actualizarConfig(@PathVariable String name,
                                                @Valid @RequestBody UpdateTopicConfigRequest request) {
        return kafkaAdminService.actualizarConfig(name, request.getConfigs());
    }

    @PutMapping("/{name}/partitions")
    public TopicDetailResponse aumentarParticiones(@PathVariable String name,
                                                   @Valid @RequestBody IncreasePartitionsRequest request) {
        return kafkaAdminService.aumentarParticiones(name, request.getTotalPartitions());
    }
}
