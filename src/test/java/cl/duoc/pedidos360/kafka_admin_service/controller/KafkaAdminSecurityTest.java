package cl.duoc.pedidos360.kafka_admin_service.controller;

import cl.duoc.pedidos360.kafka_admin_service.config.SecurityConfig;
import cl.duoc.pedidos360.kafka_admin_service.support.TokenDePrueba;
import cl.duoc.pedidos360.kafka_admin_service.service.KafkaAdminService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.security.oauth2.jwt.JwtDecoder;
import org.springframework.test.context.bean.override.convention.TestBean;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;

import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Seguridad de KafkaAdminSecurityTest sin red:
 * - Reglas de scope con tokens firmados (el controller/interceptor también lee el header Authorization).
 * - Tokens firmados con la llave RSA de prueba: validación real (firma, emisor, audiencia, expiración).
 */
@WebMvcTest({TopicAdminController.class, ConsumerGroupAdminController.class})
@Import(SecurityConfig.class)
class KafkaAdminSecurityTest {

    @Autowired
    private MockMvc mockMvc;

    @MockitoBean
    private KafkaAdminService kafkaAdminService;

    /** Reemplaza el decoder de Azure (JWKS por internet) por uno con la llave local + mismos validadores */
    @TestBean
    private JwtDecoder jwtDecoder;

    static JwtDecoder jwtDecoder() {
        return TokenDePrueba.decoder();
    }

    /** Petición a un endpoint protegido y claims que la autorizan (para las pruebas de validación) */
    private static MockHttpServletRequestBuilder peticionValida() {
        return get("/kafka-admin/topics");
    }

    private static final Map<String, Object> CLAIMS_VALIDOS = Map.of("oid", "oid-admin", "roles", List.of("Admin"), "scp", "kafka.admin");

    // ---------- Reglas por ruta ----------

    @Test
    void sinToken_401() throws Exception {
        mockMvc.perform(get("/kafka-admin/topics"))
                .andExpect(status().isUnauthorized());
    }

    @Test
    void scopeYAdmin_listarTopicos_200() throws Exception {
        when(kafkaAdminService.listarTopicos()).thenReturn(List.of());
        mockMvc.perform(get("/kafka-admin/topics").header("Authorization", bearer(CLAIMS_VALIDOS)))
                .andExpect(status().isOk());
    }

    @Test
    void scopeYAdmin_listarGrupos_200() throws Exception {
        when(kafkaAdminService.listarGrupos()).thenReturn(List.of());
        mockMvc.perform(get("/kafka-admin/consumer-groups").header("Authorization", bearer(CLAIMS_VALIDOS)))
                .andExpect(status().isOk());
    }

    @Test
    void scopeYAdmin_eliminarTopico_204() throws Exception {
        mockMvc.perform(delete("/kafka-admin/topics/x").header("Authorization", bearer(CLAIMS_VALIDOS)))
                .andExpect(status().isNoContent());
    }

    @Test
    void scopeSinRolAdmin_403_reglaDelInterceptor() throws Exception {
        mockMvc.perform(get("/kafka-admin/topics").header("Authorization",
                        bearer(Map.of("oid", "oid-user", "roles", List.of("User"), "scp", "kafka.admin"))))
                .andExpect(status().isForbidden());
    }

    @Test
    void adminSinScope_403() throws Exception {
        mockMvc.perform(get("/kafka-admin/topics").header("Authorization",
                        bearer(Map.of("oid", "oid-admin", "roles", List.of("Admin"), "scp", "orders.read"))))
                .andExpect(status().isForbidden());
    }

    @Test
    void rutaFueraDeKafkaAdmin_denegada() throws Exception {
        mockMvc.perform(get("/topics").header("Authorization", bearer(CLAIMS_VALIDOS)))
                .andExpect(status().isForbidden());
    }


    // ---------- Validación real del token (firma, emisor, audiencia, expiración) ----------

    @Test
    void tokenValido_audienciaApi_2xx() throws Exception {
        mockMvc.perform(conToken(TokenDePrueba.LLAVE_AZURE, TokenDePrueba.EMISOR, "api://" + TokenDePrueba.CLIENT_ID, Instant.now().plusSeconds(600)))
                .andExpect(status().is2xxSuccessful());
    }

    @Test
    void tokenValido_audienciaSinPrefijo_2xx() throws Exception {
        mockMvc.perform(conToken(TokenDePrueba.LLAVE_AZURE, TokenDePrueba.EMISOR, TokenDePrueba.CLIENT_ID, Instant.now().plusSeconds(600)))
                .andExpect(status().is2xxSuccessful());
    }

    @Test
    void tokenExpirado_401() throws Exception {
        // 5 min en el pasado: supera los 60 s de tolerancia de reloj
        mockMvc.perform(conToken(TokenDePrueba.LLAVE_AZURE, TokenDePrueba.EMISOR, TokenDePrueba.CLIENT_ID, Instant.now().minusSeconds(300)))
                .andExpect(status().isUnauthorized());
    }

    @Test
    void tokenDeOtraAudiencia_401() throws Exception {
        mockMvc.perform(conToken(TokenDePrueba.LLAVE_AZURE, TokenDePrueba.EMISOR, "api://otra-app", Instant.now().plusSeconds(600)))
                .andExpect(status().isUnauthorized());
    }

    @Test
    void tokenDeOtroEmisor_401() throws Exception {
        mockMvc.perform(conToken(TokenDePrueba.LLAVE_AZURE, "https://login.microsoftonline.com/otro-tenant/v2.0",
                        TokenDePrueba.CLIENT_ID, Instant.now().plusSeconds(600)))
                .andExpect(status().isUnauthorized());
    }

    @Test
    void tokenConFirmaFalsa_401() throws Exception {
        mockMvc.perform(conToken(TokenDePrueba.LLAVE_FALSA, TokenDePrueba.EMISOR, TokenDePrueba.CLIENT_ID, Instant.now().plusSeconds(600)))
                .andExpect(status().isUnauthorized());
    }

    @Test
    void tokenBasura_401() throws Exception {
        mockMvc.perform(peticionValida().header("Authorization", "Bearer no-es-un-jwt"))
                .andExpect(status().isUnauthorized());
    }

    // ---------- helpers ----------

    private MockHttpServletRequestBuilder conToken(java.security.KeyPair llave, String emisor, String audiencia, Instant expira) {
        return peticionValida().header("Authorization",
                "Bearer " + TokenDePrueba.firmar(llave, emisor, audiencia, expira, CLAIMS_VALIDOS));
    }

    /** Header Authorization firmado (para endpoints que además leen claims del header) */
    private static String bearer(Map<String, Object> claims) {
        return TokenDePrueba.bearer(claims);
    }
}
