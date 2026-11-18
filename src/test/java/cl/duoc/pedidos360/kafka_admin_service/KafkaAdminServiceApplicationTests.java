package cl.duoc.pedidos360.kafka_admin_service;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.beans.factory.annotation.Autowired;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.nio.charset.StandardCharsets;
import java.util.Base64;

/**
 * Levanta el contexto completo SIN broker: crear el AdminClient no conecta a Kafka.
 * Verifica el cableado interceptor + validación + advice (ninguno de estos casos llega a Kafka).
 */
@SpringBootTest
@AutoConfigureMockMvc
class KafkaAdminServiceApplicationTests {

	@Autowired
	private MockMvc mockMvc;

	private static String tokenAdmin() {
		Base64.Encoder enc = Base64.getUrlEncoder().withoutPadding();
		String payload = enc.encodeToString("{\"roles\":[\"Admin\"]}".getBytes(StandardCharsets.UTF_8));
		return "Bearer eyJhbGciOiJub25lIn0." + payload + ".firma";
	}

	@Test
	void contextLoads() {
	}

	@Test
	void sinToken_401() throws Exception {
		mockMvc.perform(get("/kafka-admin/topics")).andExpect(status().isUnauthorized());
	}

	@Test
	void sinRolAdmin_403() throws Exception {
		Base64.Encoder enc = Base64.getUrlEncoder().withoutPadding();
		String payload = enc.encodeToString("{\"oid\":\"u1\"}".getBytes(StandardCharsets.UTF_8));
		mockMvc.perform(get("/kafka-admin/topics").header("Authorization", "Bearer x." + payload + ".y"))
				.andExpect(status().isForbidden());
	}

	@Test
	void crearTopico_replicationFactorMayorQueBrokers_400() throws Exception {
		mockMvc.perform(post("/kafka-admin/topics")
						.header("Authorization", tokenAdmin())
						.contentType("application/json")
						.content("{\"name\":\"demo\",\"partitions\":3,\"replicationFactor\":4}"))
				.andExpect(status().isBadRequest())
				.andExpect(jsonPath("$.details[0]").value(
						"replicationFactor no puede ser mayor que la cantidad de brokers del clúster (3)"));
	}

	@Test
	void eliminarTopicoProtegido_409() throws Exception {
		mockMvc.perform(delete("/kafka-admin/topics/payment-attempts").header("Authorization", tokenAdmin()))
				.andExpect(status().isConflict());
	}
}
