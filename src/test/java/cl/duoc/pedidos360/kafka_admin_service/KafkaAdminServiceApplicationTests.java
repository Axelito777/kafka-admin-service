package cl.duoc.pedidos360.kafka_admin_service;

import cl.duoc.pedidos360.kafka_admin_service.support.TokenDePrueba;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.security.oauth2.jwt.JwtDecoder;
import org.springframework.test.context.bean.override.convention.TestBean;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.util.List;
import java.util.Map;

/**
 * Levanta el contexto completo SIN broker: crear el AdminClient no conecta a Kafka.
 * Verifica el cableado interceptor + validación + advice (ninguno de estos casos llega a Kafka).
 */
@SpringBootTest
@AutoConfigureMockMvc
class KafkaAdminServiceApplicationTests {

	@Autowired
	private MockMvc mockMvc;

	/** Decoder con la llave RSA de prueba + validadores de producción (sin red) */
	@TestBean
	private JwtDecoder jwtDecoder;

	static JwtDecoder jwtDecoder() {
		return TokenDePrueba.decoder();
	}

	/** Mismos claims de antes, firmados y con el scope kafka.admin que exige SecurityConfig */
	private static String tokenAdmin() {
		return TokenDePrueba.bearer(Map.of("roles", List.of("Admin"), "scp", "kafka.admin"));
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
		// Token válido con el scope, pero sin rol Admin: lo rechaza AdminRoleInterceptor
		String token = TokenDePrueba.bearer(Map.of("oid", "u1", "scp", "kafka.admin"));
		mockMvc.perform(get("/kafka-admin/topics").header("Authorization", token))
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
