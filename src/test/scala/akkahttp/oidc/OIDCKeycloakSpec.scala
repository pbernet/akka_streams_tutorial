package akkahttp.oidc

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.math.BigInteger
import java.security.interfaces.RSAPublicKey
import java.security.{KeyPairGenerator, PublicKey}
import java.util.Base64

class OIDCKeycloakSpec extends AnyFunSuite with Matchers {

  private def newRsaKey(): RSAPublicKey = {
    val generator = KeyPairGenerator.getInstance("RSA")
    generator.initialize(2048)
    generator.generateKeyPair().getPublic.asInstanceOf[RSAPublicKey]
  }

  // JWK (JSON Web Key, RFC 7517) encodes integers as unsigned big-endian bytes,
  // so drop the sign byte that BigInteger adds
  private def base64Url(value: BigInteger): String = {
    val bytes = value.toByteArray
    val unsigned = if (bytes.head == 0) bytes.tail else bytes
    Base64.getUrlEncoder.withoutPadding.encodeToString(unsigned)
  }

  private def jwk(kid: String, use: String, alg: String, key: RSAPublicKey): String =
    s"""{"kid":"$kid","kty":"RSA","alg":"$alg","use":"$use","n":"${base64Url(key.getModulus)}","e":"${base64Url(key.getPublicExponent)}"}"""

  private def sameKey(actual: PublicKey, expected: PublicKey) =
    actual.getEncoded shouldBe expected.getEncoded

  test("publicKeysFrom maps each kid of a Keycloak JWKS to its RSA public key") {
    // Keycloak publishes a signing key and an encryption key per realm
    val signingKey = newRsaKey()
    val encryptionKey = newRsaKey()
    val jwks =
      s"""{"keys":[${jwk("sig-kid", "sig", "RS256", signingKey)},${jwk("enc-kid", "enc", "RSA-OAEP", encryptionKey)}]}"""

    val keys = OIDCKeycloak.publicKeysFrom(jwks)

    keys.keySet shouldBe Set("sig-kid", "enc-kid")
    sameKey(keys("sig-kid"), signingKey)
    sameKey(keys("enc-kid"), encryptionKey)
  }
}
