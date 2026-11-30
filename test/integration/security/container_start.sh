#!/bin/sh
# Runs INSIDE the apache/kafka:4.0.0 container (see up.sh): builds a throw-away PKI with keytool, writes a
# multi-listener KRaft server.properties and starts the broker. Every password here is a synthetic test value.
set -eu

D=/tmp/m8
SSL=$D/ssl
mkdir -p "$SSL" "$D/logs"
cd "$SSL"
P=m8-store-pass
SAN="dns:localhost,ip:127.0.0.1"

# CA
keytool -genkeypair -alias ca -keyalg RSA -keysize 2048 -validity 3650 -dname "CN=async-kafka-m8 CA" -ext bc:c \
  -keystore ca.p12 -storetype PKCS12 -storepass $P -keypass $P
keytool -exportcert -rfc -alias ca -keystore ca.p12 -storepass $P > ca.pem

# issue NAME ALIAS-DN SAN EKU -> NAME.p12 holding the CA and the signed certificate
issue() {
  name=$1 dn=$2 san=$3 eku=$4
  keytool -genkeypair -alias "$name" -keyalg RSA -keysize 2048 -validity 3650 -dname "$dn" \
    -keystore "$name.p12" -storetype PKCS12 -storepass $P -keypass $P
  keytool -certreq -alias "$name" -keystore "$name.p12" -storepass $P \
    | keytool -gencert -alias ca -keystore ca.p12 -storepass $P -validity 3650 -ext "san=$san" -ext "eku=$eku" -rfc \
      > "$name.pem"
  keytool -importcert -alias ca -file ca.pem -keystore "$name.p12" -storepass $P -noprompt
  keytool -importcert -alias "$name" -file "$name.pem" -keystore "$name.p12" -storepass $P
}
issue broker "CN=localhost" "$SAN" "sa,ca"
issue badhost "CN=other.example.test" "dns:other.example.test" "sa,ca"
issue client "CN=m8-client" "dns:m8-client" "ca"
keytool -importcert -alias ca -file ca.pem -keystore truststore.p12 -storetype PKCS12 -storepass $P -noprompt
openssl pkcs12 -in client.p12 -passin pass:$P -nodes -nocerts -out client.key 2>/dev/null
openssl pkcs12 -in client.p12 -passin pass:$P -nokeys -clcerts -out client.crt 2>/dev/null
chmod 600 client.key

TLS_COMMON="ssl.keystore.type=PKCS12
ssl.keystore.location=$SSL/broker.p12
ssl.keystore.password=$P
ssl.key.password=$P
ssl.truststore.type=PKCS12
ssl.truststore.location=$SSL/truststore.p12
ssl.truststore.password=$P"

jaas() { # LISTENER
  l=$1
  cat <<JAAS
listener.name.$l.sasl.enabled.mechanisms=PLAIN,SCRAM-SHA-256,SCRAM-SHA-512,OAUTHBEARER
listener.name.$l.plain.sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required user_alice="alice-pw-m8" user_denied="denied-pw-m8" user_admin="admin-pw-m8";
listener.name.$l.scram-sha-256.sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required;
listener.name.$l.scram-sha-512.sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required;
listener.name.$l.oauthbearer.sasl.jaas.config=org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required unsecuredLoginStringClaim_sub="admin";
listener.name.$l.connections.max.reauth.ms=${REAUTH_MS:-5000}
listener.name.$l.plain.connections.max.reauth.ms=${REAUTH_MS:-5000}
listener.name.$l.scram-sha-256.connections.max.reauth.ms=${REAUTH_MS:-5000}
listener.name.$l.scram-sha-512.connections.max.reauth.ms=${REAUTH_MS:-5000}
listener.name.$l.oauthbearer.connections.max.reauth.ms=${REAUTH_MS:-5000}
JAAS
}

cat > $D/server.properties <<PROPS
process.roles=broker,controller
node.id=1
controller.quorum.voters=1@localhost:19093
controller.listener.names=CONTROLLER
inter.broker.listener.name=PLAINTEXT
listeners=PLAINTEXT://:9092,TLS://:9093,SASLPLAIN://:9094,SASLSSL://:9095,MTLS://:9096,BADHOST://:9097,CONTROLLER://:19093
advertised.listeners=PLAINTEXT://localhost:9092,TLS://localhost:9093,SASLPLAIN://localhost:9094,SASLSSL://localhost:9095,MTLS://localhost:9096,BADHOST://localhost:9097
listener.security.protocol.map=PLAINTEXT:PLAINTEXT,TLS:SSL,SASLPLAIN:SASL_PLAINTEXT,SASLSSL:SASL_SSL,MTLS:SSL,BADHOST:SSL,CONTROLLER:PLAINTEXT
log.dirs=$D/logs
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
group.initial.rebalance.delay.ms=0
auto.create.topics.enable=false
authorizer.class.name=org.apache.kafka.metadata.authorizer.StandardAuthorizer
allow.everyone.if.no.acl.found=true
super.users=User:ANONYMOUS;User:admin
sasl.enabled.mechanisms=PLAIN,SCRAM-SHA-256,SCRAM-SHA-512,OAUTHBEARER
delegation.token.secret.key=m8-delegation-token-secret-synthetic
$TLS_COMMON
listener.name.mtls.ssl.client.auth=required
listener.name.badhost.ssl.keystore.type=PKCS12
listener.name.badhost.ssl.keystore.location=$SSL/badhost.p12
listener.name.badhost.ssl.keystore.password=$P
listener.name.badhost.ssl.key.password=$P
$(jaas saslplain)
$(jaas saslssl)
PROPS

ID=$(/opt/kafka/bin/kafka-storage.sh random-uuid)
# SCRAM users for the SASLprep tests (the stored password is Kafka's: the raw UTF-8 bytes, no SASLprep):
#   uni-nfc   "p\u00e4ssw\u00f6rd-m8", unchanged by SASLprep (NFKC-stable), so it works with saslprep true and false
#   uni-wide  "\uff50\uff57-m8" (fullwidth letters; SASLprep would turn them into "pw-m8")
#   uni-ascii "Aa-m8-pw", which a client reaches with SASLprep from "\uff21\u00ada-m8-pw" (fullwidth A, soft hyphen)
# printf octal escapes keep this file ASCII; kafka-storage reads its arguments as UTF-8 only under a UTF-8 locale.
NFC=$(printf 'p\303\244ssw\303\266rd-m8')
WIDE=$(printf '\357\275\220\357\275\227-m8')
LC_ALL=C.UTF-8 /opt/kafka/bin/kafka-storage.sh format -t "$ID" -c $D/server.properties \
  --add-scram 'SCRAM-SHA-256=[name=alice,password=alice-pw-m8]' \
  --add-scram 'SCRAM-SHA-512=[name=alice,password=alice-pw-m8]' \
  --add-scram 'SCRAM-SHA-256=[name=denied,password=denied-pw-m8]' \
  --add-scram 'SCRAM-SHA-512=[name=denied,password=denied-pw-m8]' \
  --add-scram "SCRAM-SHA-256=[name=uni-nfc,password=$NFC]" \
  --add-scram "SCRAM-SHA-512=[name=uni-nfc,password=$NFC]" \
  --add-scram "SCRAM-SHA-256=[name=uni-wide,password=$WIDE]" \
  --add-scram "SCRAM-SHA-512=[name=uni-wide,password=$WIDE]" \
  --add-scram 'SCRAM-SHA-256=[name=uni-ascii,password=Aa-m8-pw]' \
  --add-scram 'SCRAM-SHA-512=[name=uni-ascii,password=Aa-m8-pw]'
touch $D/pki-ready
exec /opt/kafka/bin/kafka-server-start.sh $D/server.properties
