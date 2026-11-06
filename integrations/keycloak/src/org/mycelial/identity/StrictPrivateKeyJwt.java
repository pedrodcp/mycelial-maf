package org.mycelial.identity;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.StreamReadConstraints;
import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.ws.rs.core.Response;
import org.keycloak.Config;
import org.keycloak.OAuthErrorException;
import org.keycloak.authentication.AuthenticationFlowError;
import org.keycloak.authentication.ClientAuthenticationFlowContext;
import org.keycloak.authentication.authenticators.client.JWTClientAuthenticator;
import org.keycloak.authentication.authenticators.client.ClientAuthUtil;
import org.keycloak.common.Version;
import org.keycloak.jose.jws.JWSInput;
import org.keycloak.models.ClientModel;

/**
 * Add the selected assertion profile as denial-only checks before Keycloak's
 * maintained registered-client, signature, audience and replay validation.
 * No assertion is authenticated by the preliminary JSON inspection.
 */
public final class StrictPrivateKeyJwt extends JWTClientAuthenticator {
    public static final String ID = "mycelial-strict-private-key-jwt";
    private static final String MAX_EXP = "token.endpoint.auth.signing.max.exp";
    private static final ObjectMapper JSON = new ObjectMapper(JsonFactory.builder()
        .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
        .streamReadConstraints(StreamReadConstraints.builder()
            .maxNestingDepth(32).maxStringLength(8192).maxNumberLength(20).build())
        .build());

    @Override
    public String getId() {
        return ID;
    }

    @Override
    public String getDisplayType() {
        return "Mycelial strict signed JWT";
    }

    @Override
    public String getHelpText() {
        return "RS256 private_key_jwt with a strict 30-second declared lifetime.";
    }

    @Override
    public void init(Config.Scope configuration) {
        if (!"26.8.1".equals(Version.VERSION)) {
            throw new IllegalStateException("mycelial_issuer_version_unqualified");
        }
    }

    @Override
    public void authenticateClient(ClientAuthenticationFlowContext context) {
        String assertion = context.getHttpRequest().getDecodedFormParameters()
            .getFirst("client_assertion");
        if (assertion == null) {
            context.attempted();
            return;
        }
        try {
            if (assertion.length() > 8192) {
                deny(context);
                return;
            }
            JWSInput input = new JWSInput(assertion);
            JsonNode claims = JSON.readTree(input.getContent());
            JsonNode issued = claims.get("iat");
            JsonNode expires = claims.get("exp");
            JsonNode subject = claims.get("sub");
            JsonNode issuer = claims.get("iss");
            JsonNode audience = claims.get("aud");
            JsonNode id = claims.get("jti");
            if (!"RS256".equals(input.getHeader().getRawAlgorithm())
                || !integer(issued) || !integer(expires)
                || !text(subject) || !text(issuer) || !text(audience) || !text(id)) {
                deny(context);
                return;
            }
            long now = System.currentTimeMillis() / 1000;
            long iat = issued.longValue();
            long exp = expires.longValue();
            if (iat < 0 || exp <= iat || exp - iat > 30 || iat > now + 5 || now >= exp
                || !subject.textValue().equals(issuer.textValue())
                || !audience.textValue().equals(context.getUriInfo().getAbsolutePath().toString())) {
                deny(context);
                return;
            }
            ClientModel client = context.getRealm().getClientByClientId(subject.textValue());
            // A 60s vendor cap prevents truncating replay retention for an assertion
            // issued up to 5s ahead. The checks above enforce the actual 30s profile.
            if (client == null || !ID.equals(client.getClientAuthenticatorType())
                || !"60".equals(client.getAttribute(MAX_EXP))
                || !"RS256".equals(client.getAttribute("token.endpoint.auth.signing.alg"))) {
                deny(context);
                return;
            }
        } catch (Exception invalid) {
            // Untrusted input and parser exceptions must not reach issuer logs.
            deny(context);
            return;
        }
        super.authenticateClient(context);
    }

    private static boolean integer(JsonNode value) {
        return value != null && value.isIntegralNumber() && value.canConvertToLong();
    }

    private static boolean text(JsonNode value) {
        return value != null && value.isTextual()
            && !value.textValue().isEmpty() && value.textValue().length() <= 256;
    }

    private static void deny(ClientAuthenticationFlowContext context) {
        context.failure(AuthenticationFlowError.INVALID_CLIENT_CREDENTIALS,
            ClientAuthUtil.errorResponse(Response.Status.BAD_REQUEST.getStatusCode(),
                OAuthErrorException.INVALID_CLIENT, "client_assertion_profile_rejected"));
    }
}
