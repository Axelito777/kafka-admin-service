package cl.duoc.pedidos360.kafka_admin_service.security;

import cl.duoc.pedidos360.kafka_admin_service.exception.ForbiddenException;
import cl.duoc.pedidos360.kafka_admin_service.exception.UnauthorizedException;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import tools.jackson.databind.json.JsonMapper;

import java.nio.charset.StandardCharsets;
import java.util.Base64;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests del control de rol con tokens falsos (sin firma: la firma la valida el API Gateway).
 */
class AdminRoleInterceptorTest {

    private final AdminRoleInterceptor interceptor = new AdminRoleInterceptor(JsonMapper.builder().build());

    /** Arma un "JWT" header.payload.firma con el payload indicado */
    private static String bearer(String payloadJson) {
        Base64.Encoder enc = Base64.getUrlEncoder().withoutPadding();
        String header = enc.encodeToString("{\"alg\":\"none\"}".getBytes(StandardCharsets.UTF_8));
        String payload = enc.encodeToString(payloadJson.getBytes(StandardCharsets.UTF_8));
        return "Bearer " + header + "." + payload + ".firma";
    }

    private boolean ejecutar(String authHeader) {
        MockHttpServletRequest req = new MockHttpServletRequest("GET", "/kafka-admin/topics");
        if (authHeader != null) {
            req.addHeader("Authorization", authHeader);
        }
        return interceptor.preHandle(req, new MockHttpServletResponse(), new Object());
    }

    @Test
    void sinHeader_401() {
        assertThatThrownBy(() -> ejecutar(null)).isInstanceOf(UnauthorizedException.class);
    }

    @Test
    void tokenIlegible_401() {
        assertThatThrownBy(() -> ejecutar("Bearer basura")).isInstanceOf(UnauthorizedException.class);
        assertThatThrownBy(() -> ejecutar("Basic abc")).isInstanceOf(UnauthorizedException.class);
    }

    @Test
    void conRolAdmin_pasa() {
        assertThat(ejecutar(bearer("{\"oid\":\"u1\",\"roles\":[\"User\",\"Admin\"]}"))).isTrue();
    }

    @Test
    void rolesSinAdmin_403() {
        assertThatThrownBy(() -> ejecutar(bearer("{\"roles\":[\"User\"]}")))
                .isInstanceOf(ForbiddenException.class);
    }

    @Test
    void sinClaimRoles_seTrataComoListaVacia_403() {
        assertThatThrownBy(() -> ejecutar(bearer("{\"oid\":\"u1\"}")))
                .isInstanceOf(ForbiddenException.class);
    }

    @Test
    void rolesConTipoRaro_seTrataComoListaVacia_403() {
        assertThatThrownBy(() -> ejecutar(bearer("{\"roles\":{\"x\":1}}")))
                .isInstanceOf(ForbiddenException.class);
        assertThatThrownBy(() -> ejecutar(bearer("{\"roles\":[1,null]}")))
                .isInstanceOf(ForbiddenException.class);
    }

    @Test
    void rolAdminComoTextoSimple_pasa() {
        assertThat(ejecutar(bearer("{\"roles\":\"Admin\"}"))).isTrue();
    }
}
