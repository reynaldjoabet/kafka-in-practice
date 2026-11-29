# Kafka Security

A guide to securing Apache Kafka 4.x (KRaft mode): encryption, authentication (including OAuth 2.0), authorization, quotas, and secret handling.

Companion documents: [README.md](README.md) (Kafka fundamentals), [tiered-storage.md](tiered-storage.md) and [kraft.md](kraft.md).

## Contents

1. [The security model in one page](#1-the-security-model-in-one-page)
2. [Listeners: where security is configured](#2-listeners-where-security-is-configured)
3. [Encryption in transit (TLS)](#3-encryption-in-transit-tls)
4. [Authentication](#4-authentication)
5. [Principals: turning identities into names](#5-principals-turning-identities-into-names)
6. [Authorization and ACLs](#6-authorization-and-acls)
7. [Quotas](#7-quotas)
8. [Secrets, encryption at rest, auditing](#8-secrets-encryption-at-rest-auditing)
9. [Securing a running cluster](#9-securing-a-running-cluster)
10. [A complete secure configuration](#10-a-complete-secure-configuration)
11. [Security and tiered storage together](#11-security-and-tiered-storage-together)
12. [Where it lives in the code](#12-where-it-lives-in-the-code)

---

## 1. The security model in one page

The project's official model is in `docs/security/security-model.md`. The essentials:

1. **Security is off by default.** A fresh cluster accepts unauthenticated `PLAINTEXT` connections and authorizes nothing. You must turn on encryption, authentication, and authorization yourself.
2. **Operators are trusted.** Anyone with shell or disk access to a broker or controller can read every topic, impersonate principals, and change ACLs. Kafka protects data in transit and controls what *clients* can do. It does not protect brokers from their own administrators.
3. **The broker fleet is trusted.** Anything that can authenticate on the inter-broker or controller listener is part of the cluster.
4. **The classpath is trusted.** Plugins (authorizers, serializers, connectors, config providers, RSMs) run with full process privileges. Configuring a plugin is equivalent to running its code.
5. **No encryption at rest.** Segments, indexes, and snapshots are stored as plain bytes.
6. **Each surface is secured separately.** Client listeners, inter-broker traffic, controller traffic, the Admin API, and JMX each need their own configuration.

Security in Kafka has four layers. Each layer depends on the one before it:

```mermaid
flowchart LR
    A["1. Listener<br/>which port, which protocol"] --> B["2. Encryption<br/>TLS"]
    B --> C["3. Authentication<br/>mTLS or SASL<br/>→ KafkaPrincipal"]
    C --> D["4. Authorization<br/>ACLs on that principal"]
    D --> E["5. Quotas<br/>rate limits per user/client"]
```

## 2. Listeners: where security is configured

A **listener** is a named port with its own security protocol. Every security setting hangs off a listener.

| Protocol | Authentication | Encryption |
|---|---|---|
| `PLAINTEXT` | None | None |
| `SSL` | Optional mutual TLS | TLS |
| `SASL_PLAINTEXT` | SASL | None |
| `SASL_SSL` | SASL (+ optional mTLS) | TLS |

A typical KRaft node has three kinds of traffic, and each should get its own listener:

```mermaid
flowchart LR
    Clients["Producers, consumers,<br/>admin tools"] -- "EXTERNAL :9094<br/>SASL_SSL" --> B1["Broker 1"]
    B1 <-- "INTERNAL :9092<br/>SSL (mTLS)<br/>replication" --> B2["Broker 2"]
    B1 -- "CONTROLLER :9093<br/>SSL (mTLS)<br/>registration, heartbeats,<br/>metadata fetch, forwarded admin requests" --> C["Controller quorum"]
    B2 -- "CONTROLLER :9093" --> C
```

```properties
listeners=INTERNAL://0.0.0.0:9092,EXTERNAL://0.0.0.0:9094
advertised.listeners=INTERNAL://broker1.internal:9092,EXTERNAL://broker1.example.com:9094
listener.security.protocol.map=INTERNAL:SSL,EXTERNAL:SASL_SSL,CONTROLLER:SSL
inter.broker.listener.name=INTERNAL
controller.listener.names=CONTROLLER
controller.quorum.bootstrap.servers=ctrl1:9093,ctrl2:9093,ctrl3:9093
```

Rules:

- `controller.listener.names` must differ from `inter.broker.listener.name`.
- A broker-only node does not list `CONTROLLER` in `listeners`, but it still needs its security settings, because the broker *connects* to controllers over it.
- **Never expose the controller listener to client networks.**
- `advertised.listeners` is a security setting: after bootstrap, clients connect to whatever the broker advertises.
- Any setting can be scoped to one listener with the prefix `listener.name.<listener>.`, for example `listener.name.external.ssl.keystore.location`. SASL settings add the mechanism too: `listener.name.external.scram-sha-512.sasl.jaas.config`.

## 3. Encryption in transit (TLS)

### How it fits together

```mermaid
sequenceDiagram
    participant C as Client
    participant B as Broker (SSL listener)
    C->>B: ClientHello (TLS 1.2/1.3)
    B-->>C: certificate (from broker keystore)
    C->>C: verify against client truststore + hostname
    opt ssl.client.auth=required (mTLS)
        B->>C: CertificateRequest
        C-->>B: client certificate (from client keystore)
        B->>B: verify against broker truststore
    end
    Note over C,B: encrypted channel established
```

- **Keystore:** your own private key and certificate. Brokers always need one on TLS listeners; clients need one only for mTLS.
- **Truststore:** the CA certificates you trust.
- **Hostname verification:** `ssl.endpoint.identification.algorithm=https` (the default) makes clients check that the broker certificate's SAN matches the hostname they connected to. Keep it on.

### Making certificates (development CA)

```bash
# 1. a CA
openssl req -new -x509 -keyout ca-key -out ca-cert -days 365 -subj "/CN=kafka-dev-ca"

# 2. a broker key pair, with SANs that match its hostnames
keytool -keystore broker1.keystore.jks -alias broker1 -validity 365 -genkey -keyalg RSA \
  -dname "CN=broker1.example.com" -ext SAN=DNS:broker1.example.com,DNS:broker1.internal

# 3. sign it with the CA
keytool -keystore broker1.keystore.jks -alias broker1 -certreq -file broker1.csr
openssl x509 -req -CA ca-cert -CAkey ca-key -in broker1.csr -out broker1.crt -days 365 \
  -CAcreateserial -copy_extensions copyall

# 4. import CA + signed cert into the keystore, CA into truststores
keytool -keystore broker1.keystore.jks -alias CARoot -import -file ca-cert
keytool -keystore broker1.keystore.jks -alias broker1 -import -file broker1.crt
keytool -keystore kafka.truststore.jks -alias CARoot -import -file ca-cert
```

PEM files are also supported directly (`ssl.keystore.type=PEM`, with `ssl.keystore.certificate.chain` and `ssl.keystore.key`), which avoids JKS entirely.

### Broker and client settings

```properties
# broker
ssl.keystore.location=/etc/kafka/ssl/broker1.keystore.jks
ssl.keystore.password=${file:/etc/kafka/secrets.properties:keystore.password}
ssl.key.password=${file:/etc/kafka/secrets.properties:key.password}
ssl.truststore.location=/etc/kafka/ssl/kafka.truststore.jks
ssl.truststore.password=${file:/etc/kafka/secrets.properties:truststore.password}
ssl.client.auth=required          # mTLS on SSL listeners; avoid "requested"
ssl.enabled.protocols=TLSv1.3,TLSv1.2

# client
security.protocol=SSL
ssl.truststore.location=/etc/kafka/ssl/kafka.truststore.jks
ssl.truststore.password=...
# for mTLS also:
ssl.keystore.location=/etc/kafka/ssl/client.keystore.jks
ssl.keystore.password=...
```

### Pitfalls with corporate CAs

1. **Extended Key Usage.** Brokers act as both TLS server and TLS client (to other brokers and controllers). Their certificates need **both** `serverAuth` and `clientAuth`. A "web server" profile with only `serverAuth` makes inter-broker handshakes fail.
2. **Intermediate CAs.** Import the full chain into the keystore.
3. **Missing SANs.** CAs sometimes drop requested SANs. Check with `openssl x509 -in cert.crt -text -noout`.

### Rotation without restart

Keystores and truststores can be swapped live with dynamic config:

```bash
bin/kafka-configs.sh --bootstrap-server broker1:9092 --command-config admin.properties \
  --entity-type brokers --entity-name 1 --alter \
  --add-config 'listener.name.external.ssl.keystore.location=/etc/kafka/ssl/new.keystore.jks'
```

TLS costs CPU because the broker can no longer use zero-copy `sendfile` for encrypted traffic. Budget for that.

## 4. Authentication

Authentication answers "who is this connection?" The result is always a **`KafkaPrincipal`**, for example `User:alice`.

```mermaid
flowchart LR
    Conn["New connection"] --> P{"Listener protocol"}
    P -- "PLAINTEXT" --> Anon["User:ANONYMOUS"]
    P -- "SSL without client auth" --> Anon
    P -- "SSL with mTLS" --> DN["certificate DN<br/>→ ssl.principal.mapping.rules"]
    P -- "SASL_*" --> M{"SASL mechanism"}
    M -- "GSSAPI" --> K["Kerberos principal<br/>→ sasl.kerberos.principal.to.local.rules"]
    M -- "PLAIN / SCRAM" --> U["username"]
    M -- "OAUTHBEARER" --> J["JWT sub claim<br/>(configurable)"]
    M -- "SCRAM + token" --> DT["delegation token owner"]
    DN --> KP["KafkaPrincipal"]
    K --> KP
    U --> KP
    J --> KP
    DT --> KP
    Anon --> KP
```

### Comparing the mechanisms

| Mechanism | Credential | Where credentials live | Use when |
|---|---|---|---|
| **mTLS** | X.509 cert | Your PKI | Service-to-service, inter-broker, controller traffic |
| **SASL/GSSAPI** | Kerberos ticket | KDC (Active Directory, MIT) | You already run Kerberos |
| **SASL/PLAIN** | Username + password | JAAS file or custom callback | Simple setups; **only over `SASL_SSL`** (password is sent as-is) |
| **SASL/SCRAM-SHA-256/512** | Username + password, salted challenge/response | Cluster metadata log | Self-contained password auth; password never crosses the wire |
| **SASL/OAUTHBEARER** | JWT | Your identity provider | Centralized identity (Okta, Keycloak, Entra ID ...) |
| **Delegation tokens** | Token id + HMAC | Cluster metadata | Frameworks (Spark, Flink) handing short-lived credentials to many tasks |

### JAAS configuration

SASL settings use JAAS syntax. Put it inline in config (preferred) rather than in a separate `-Djava.security.auth.login.config` file:

```properties
# client
security.protocol=SASL_SSL
sasl.mechanism=SCRAM-SHA-512
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required \
  username="alice" password="${file:/etc/kafka/secrets.properties:alice.password}";
```

On brokers, scope it per listener and mechanism:

```properties
sasl.enabled.mechanisms=SCRAM-SHA-512,OAUTHBEARER
listener.name.external.scram-sha-512.sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required;
```

### SASL/SCRAM in detail

SCRAM never sends the password. The server stores only a salted hash. Both sides prove they know the password with a challenge/response.

```mermaid
sequenceDiagram
    participant C as Client
    participant B as Broker
    C->>B: client-first: username=alice, client nonce
    B->>B: look up alice's salt + iterations (from metadata)
    B-->>C: server-first: combined nonce, salt, iterations
    C->>C: derive key = PBKDF2(password, salt, iterations)
    C->>B: client-final: proof (HMAC over the exchange)
    B->>B: verify proof with stored key
    B-->>C: server-final: server signature (proves broker knows the key too)
```

Create credentials. In KRaft they are stored as `UserScramCredentialRecord`s in the metadata log:

```bash
bin/kafka-configs.sh --bootstrap-server broker1:9094 --command-config admin.properties \
  --alter --add-config 'SCRAM-SHA-512=[iterations=8192,password=alice-secret]' \
  --entity-type users --entity-name alice
```

Chicken-and-egg problem: the brokers need a SCRAM user to talk to each other before any admin client can create one. Solve it at format time:

```bash
bin/kafka-storage.sh format -t <cluster-id> -c server.properties \
  --add-scram 'SCRAM-SHA-512=[name=admin,password=admin-secret]'
```

Use SCRAM over TLS (`SASL_SSL`) so the exchange cannot be observed and replayed offline against weak passwords.

### OAuth 2.0 and Kafka: same token, different protocol

- **Kafka's protocol is a layer 7 protocol too.** Clients and brokers speak Kafka's own binary request/response protocol over TCP (with TLS underneath on `SSL` and `SASL_SSL` listeners). Both live at the application layer.
- **OAuth 2.0 does work with Kafka.** What does not carry over is *how* a token is presented. OAuth 2.0 (RFC 6749) and bearer tokens (RFC 6750) are defined on **HTTP**: the token travels in an `Authorization: Bearer …` header. Kafka connections have no HTTP headers, so Kafka presents the same token through **SASL/OAUTHBEARER** (RFC 7628), inside its own authentication messages.

```
 An HTTP API (where OAuth usually lives)   Kafka
 ┌────────────────────────────────────┐   ┌────────────────────────────────────┐
 │ Layer 7: HTTP                      │   │ Layer 7: Kafka binary protocol     │
 │   GET /orders                      │   │   SaslHandshake(OAUTHBEARER)       │
 │   Authorization: Bearer <token>    │   │   SaslAuthenticate(Bearer <token>) │
 │   (token on EVERY request)         │   │   (token ONCE per connection)      │
 ├────────────────────────────────────┤   │   then Produce, Fetch, ...         │
 │ TLS                                │   ├────────────────────────────────────┤
 ├────────────────────────────────────┤   │ TLS (listener SASL_SSL)            │
 │ TCP                                │   ├────────────────────────────────────┤
 └────────────────────────────────────┘   │ TCP                                │
                                          └────────────────────────────────────┘
```

The whole exchange. Only the token request and the key download are HTTP; the token itself reaches the broker inside Kafka's protocol:

```
      client                    identity provider                 broker
         │                              │                            │
         │ 1. HTTPS: token request      │                            │
         │─────────────────────────────►│                            │
         │    access token (a JWT)      │                            │
         │◄─────────────────────────────│                            │
         │                              │                            │
         │ 2. Kafka: SaslHandshake(OAUTHBEARER)                      │
         │──────────────────────────────────────────────────────────►│
         │ 3. Kafka: SaslAuthenticate(n,,auth=Bearer <JWT>)          │
         │──────────────────────────────────────────────────────────►│
         │                              │ 4. HTTPS: JWKS keys        │
         │                              │◄───────────────────────────│
         │                              │    keys, cached 1 h        │
         │                              │───────────────────────────►│
         │ 5. OK, principal User:<sub>, SessionLifetimeMs            │
         │◄──────────────────────────────────────────────────────────│
         │ 6. Produce, Fetch, ... (no token)                         │
         │──────────────────────────────────────────────────────────►│
         │                              │                            │
         │ 7. before the session ends: SaslAuthenticate              │
         │──────────────────────────────────────────────────────────►│
```

1. The client gets an access token from the identity provider over HTTPS, usually with the client credentials grant (`sasl.oauthbearer.token.endpoint.url`; the retrievers are listed below).
2. On a new connection it sends `SaslHandshake` naming the mechanism `OAUTHBEARER`.
3. It sends `SaslAuthenticate`. The bytes are the RFC 7628 initial response, `n,,` + `\x01auth=Bearer <JWT>\x01\x01` (`OAuthBearerClientInitialResponse`).
4. The broker checks the JWT's signature against the identity provider's public keys (the JWKS endpoint, fetched over HTTPS and cached; refreshed every `sasl.oauthbearer.jwks.endpoint.refresh.ms`, 1 h), and its `exp`, `iss` and `aud` claims.
5. The connection is now authenticated as `User:<sub>` (the claim is `sasl.oauthbearer.sub.claim.name`, default `sub`). The response carries `SessionLifetimeMs`: how long this authentication is valid.
6. Every later request on this connection runs as that principal **without the token**.
7. Before the session lifetime ends, the client authenticates again on the same connection (KIP-368). A client that does not is disconnected.

What follows from authenticating per **connection** instead of per **request**:

| Topic | HTTP API with bearer tokens | Kafka with OAUTHBEARER |
|---|---|---|
| When the token is checked | On every request | Once per connection, then again at each re-authentication |
| Token expiry | The next request fails | The broker ends the session at the token's `exp`. The client must re-authenticate on the connection before then, or it is disconnected. |
| Token revoked before it expires | Takes effect at the next request (if the API checks revocation) | Keeps working until the session ends. Set `connections.max.reauth.ms` to force re-authentication sooner than `exp`. |
| Client refresh | The client attaches whatever token it holds | The client fetches a new token at about 80% of the old one's lifetime (`sasl.login.refresh.window.factor`, 0.8) and uses it for re-authentication |
| Authorization | Often scopes in the token (`orders:write`) | Kafka ACLs on `User:<sub>`. The standard authorizer does not use the token's scopes. |
| Where the token is sent | HTTPS | Inside Kafka's protocol, so only ever on a `SASL_SSL` listener: a bearer token is as good as a password |

Practical consequences:

- **Use `SASL_SSL`, never `SASL_PLAINTEXT`,** for OAUTHBEARER. Anyone who sees the token can use it until it expires.
- **Keep tokens short-lived** (minutes to an hour) and, if you need faster revocation, set `connections.max.reauth.ms` per listener and mechanism, for example `listener.name.external.oauthbearer.connections.max.reauth.ms=600000`.
- **Map identities to ACLs, not scopes.** Grant ACLs to the principal from the `sub` claim, or change which claim is used with `sasl.oauthbearer.sub.claim.name`. Using scopes for authorization needs a custom principal builder or authorizer.
- **Both HTTP calls are outbound HTTPS from Kafka hosts**: clients to the token endpoint, brokers to the JWKS endpoint. Both URLs must be listed in the JVM system property `org.apache.kafka.sasl.oauthbearer.allowed.urls`, and firewalls must allow them. If the JWKS endpoint is unreachable, brokers keep using cached keys but cannot validate tokens signed with a new key.
- **Applications that can only speak HTTP** (browsers, some serverless platforms) cannot open Kafka connections at all. They go through an HTTP gateway such as a Kafka REST proxy or HTTP bridge, which validates the bearer token like any HTTP API and talks to Kafka with its own credentials.

### SASL/OAUTHBEARER in detail

```mermaid
sequenceDiagram
    participant C as Client
    participant IdP as Identity provider
    participant B as Broker
    C->>IdP: client credentials grant (client id + secret)
    IdP-->>C: JWT access token
    C->>B: SASL OAUTHBEARER (token)
    B->>IdP: fetch JWKS (cached, refreshed)
    B->>B: verify signature, exp, iss, aud
    B-->>C: authenticated as principal from sub claim
    Note over C: refreshes token before expiry,<br/>re-authenticates on the open connection
```

The built-in default validator is the *unsecured* one, for testing only. In production configure the JWKS-based validator. Since Kafka 4.4 a broker with `sasl.oauthbearer.jwks.endpoint.url` set **refuses to start** unless both `sasl.oauthbearer.expected.audience` and `sasl.oauthbearer.expected.issuer` are set (or you deliberately opt out with `sasl.oauthbearer.allow.unverified.audience` / `.issuer`, both `false` by default):

```properties
# broker
listener.name.external.oauthbearer.sasl.server.callback.handler.class=\
  org.apache.kafka.common.security.oauthbearer.OAuthBearerValidatorCallbackHandler
listener.name.external.oauthbearer.sasl.oauthbearer.jwks.endpoint.url=https://idp.example.com/.well-known/jwks.json
listener.name.external.oauthbearer.sasl.oauthbearer.expected.audience=kafka
listener.name.external.oauthbearer.sasl.oauthbearer.expected.issuer=https://idp.example.com
listener.name.external.oauthbearer.sasl.jaas.config=\
  org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required;

# client
sasl.mechanism=OAUTHBEARER
sasl.oauthbearer.token.endpoint.url=https://idp.example.com/oauth2/token
sasl.login.callback.handler.class=org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginCallbackHandler
sasl.jaas.config=org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required \
  clientId="orders-service" clientSecret="${file:/etc/kafka/secrets.properties:oauth.secret}";
```

The JVM system property `org.apache.kafka.sasl.oauthbearer.allowed.urls` must list the token and JWKS URLs. Kafka refuses to call other URLs, which prevents a malicious config from making the broker fetch arbitrary addresses.

**How the client gets its token** is pluggable (`sasl.oauthbearer.jwt.retriever.class`):

| Retriever | Grant | Use when |
|---|---|---|
| `ClientCredentialsJwtRetriever` | OAuth `client_credentials`, authenticating either with a client **secret** or with a **client assertion**: a JWT the client signs with its own private key (`sasl.oauthbearer.assertion.*`, RS256 by default), so no shared secret sits in client configs | The common case |
| `JwtBearerJwtRetriever` | OAuth `urn:ietf:params:oauth:grant-type:jwt-bearer` (RFC 7523): the client exchanges a signed JWT for an access token | Your identity provider expects the JWT-bearer grant; must be configured explicitly |
| `FileJwtRetriever` | None: reads a token from a file that something else refreshes | Kubernetes projected service-account tokens, sidecars |
| `DefaultJwtRetriever` (default) | Delegates: `FileJwtRetriever` if `sasl.oauthbearer.token.endpoint.url` starts with `file:`, otherwise `ClientCredentialsJwtRetriever` | Backwards compatibility |

On the broker side, the matching knob is `sasl.oauthbearer.jwt.validator.class` (`BrokerJwtValidator` for JWKS-based validation).

### SASL/GSSAPI (Kerberos)

Each broker has a service principal like `kafka/broker1.example.com@EXAMPLE.COM` and a keytab:

```properties
sasl.enabled.mechanisms=GSSAPI
sasl.kerberos.service.name=kafka
listener.name.external.gssapi.sasl.jaas.config=com.sun.security.auth.module.Krb5LoginModule required \
  useKeyTab=true storeKey=true keyTab="/etc/security/keytabs/kafka.keytab" \
  principal="kafka/broker1.example.com@EXAMPLE.COM";
```

Clients need `sasl.kerberos.service.name=kafka`, a matching JAAS entry, and a working `krb5.conf`. Clock skew and DNS problems are the usual causes of failures.

### Delegation tokens

A client that has authenticated with a strong mechanism can request a token. The token then works as a SCRAM credential:

```bash
bin/kafka-delegation-tokens.sh --bootstrap-server broker1:9094 --command-config admin.properties \
  --create --max-life-time-period -1 --renewer-principal User:spark
```

Clients authenticate with `ScramLoginModule ... username="<tokenId>" password="<hmac>" tokenauth="true";`. Tokens carry the owner's principal and ACLs, can be renewed and expired, and need `delegation.token.secret.key` set the same on every node.

### Re-authentication and limits

- `connections.max.reauth.ms` (broker, per listener and mechanism, default 0 = no limit): long-lived SASL connections must re-authenticate before this interval, so revoked credentials stop working without closing connections. Mechanisms that report a credential lifetime, such as OAUTHBEARER, are additionally limited by that lifetime even when this is 0.
- `sasl.server.max.receive.size` (512 KiB default) bounds the size of SASL messages before authentication, which stops oversized unauthenticated payloads.
- JAAS login modules are restricted by default, which blocks dangerous modules such as JNDI-based ones. Use the system property `org.apache.kafka.allowed.login.modules` to turn this into an allow-list: only the modules you name can be used. The older deny-list property, `org.apache.kafka.disallowed.login.modules`, is deprecated since Kafka 4.2.

## 5. Principals: turning identities into names

ACLs are written against short names like `User:alice`. The raw identity often looks different.

**TLS:** the default principal is the full DN, e.g. `User:CN=alice,OU=Payments,O=Example,C=US`. Shorten it with `ssl.principal.mapping.rules`. The first matching rule wins:

```properties
ssl.principal.mapping.rules=\
  RULE:^CN=(.*?),OU=ServiceUsers.*$/$1/,\
  RULE:^CN=(.*?),OU=(.*?),O=.*$/$1@$2/L,\
  DEFAULT
```

`CN=serviceuser,OU=ServiceUsers,...` becomes `serviceuser`; `CN=adminUser,OU=Admin,...` becomes `adminuser@admin` (`/L` lowercases).

**Kerberos:** `alice@EXAMPLE.COM` becomes `alice` by default. Customize with `sasl.kerberos.principal.to.local.rules`:

```properties
sasl.kerberos.principal.to.local.rules=RULE:[1:$1@$0](.*@EXAMPLE.COM)s/@.*//,DEFAULT
```

**Fully custom:** implement `KafkaPrincipalBuilder` and set `principal.builder.class`. Since Kafka 4.2 (KIP-1157) `KafkaPrincipalBuilder` extends `KafkaPrincipalSerde`, so a custom builder must implement serialization too. Brokers forward admin requests to the controller inside an `Envelope` that carries the client's principal, so the principal must be serializable. The default builder (`DefaultKafkaPrincipalBuilder`) already does this.

## 6. Authorization and ACLs

### Turning it on

```properties
# on every node: brokers AND controllers
authorizer.class.name=org.apache.kafka.metadata.authorizer.StandardAuthorizer
super.users=User:admin;User:broker;User:controller
```

`StandardAuthorizer` stores ACLs in the KRaft metadata log, so every broker has the same ACLs, replicated and versioned like all other metadata. The separator in `super.users` is `;` because DNs contain commas.

### How a decision is made

```mermaid
flowchart TD
    R["Request: principal P, host H,<br/>operation O, resource R"] --> SU{"P in super.users?"}
    SU -- yes --> Allow["ALLOW"]
    SU -- no --> Deny{"Any matching DENY ACL?"}
    Deny -- yes --> No["DENY"]
    Deny -- no --> AllowAcl{"Any matching ALLOW ACL?<br/>(or an implied one)"}
    AllowAcl -- yes --> Allow
    AllowAcl -- no --> Any{"Resource has NO ACLs at all<br/>and allow.everyone.if.no.acl.found=true?"}
    Any -- yes --> Allow
    Any -- no --> No
```

- **Deny wins** over allow.
- **Default deny:** with an authorizer and no matching ACL, access is denied.
- **No authorizer configured** means every authenticated principal can do everything. Authentication alone gives identity, not protection.
- `allow.everyone.if.no.acl.found=true` is a migration aid only. Any new topic created without ACLs is open to everyone while it is set.
- **Implied operations:** `Read`, `Write`, `Delete`, or `Alter` on a resource implies `Describe`. `AlterConfigs` implies `DescribeConfigs`.

### The ACL model

An ACL reads: *Principal P is ALLOWED/DENIED operation O from host H on resources matching pattern RP.*

**Resources:**

| Resource | Examples of what it guards | Error code when denied |
|---|---|---|
| `Topic` | produce, fetch, create, delete, describe | `TOPIC_AUTHORIZATION_FAILED` (29) |
| `Group` | join, heartbeat, offset commit/fetch | `GROUP_AUTHORIZATION_FAILED` (30) |
| `Cluster` | idempotent write, create topics, ACL admin, configs, replication | `CLUSTER_AUTHORIZATION_FAILED` (31) |
| `TransactionalId` | transactions | `TRANSACTIONAL_ID_AUTHORIZATION_FAILED` (53) |
| `DelegationToken` | describe tokens | |
| `User` | create/describe tokens on behalf of others | |

**Operations:** `Read`, `Write`, `Create`, `Delete`, `Alter`, `Describe`, `ClusterAction`, `DescribeConfigs`, `AlterConfigs`, `IdempotentWrite`, `CreateTokens`, `DescribeTokens`, `All`.

**Pattern types:** `LITERAL` (exact name, or `*` for all), `PREFIXED` (name starts with...). `MATCH` and `ANY` are for filtering when listing or deleting.

### What each client role needs

| Client | ACLs |
|---|---|
| Producer | `Write` + `Describe` on the topic. Idempotence also needs `IdempotentWrite` on Cluster, or `Write` on the topic. |
| Transactional producer | Above + `Write` + `Describe` on the `TransactionalId` |
| Consumer | `Read` on the topic + `Read` on the group |
| Exactly-once (consume–transform–produce) | Consumer ACLs + transactional producer ACLs |
| Kafka Streams app | `Read`/`Write` on its topics, `All` on `PREFIXED` topics and groups starting with `application.id` (internal topics), transactional ids for EOS |
| Admin creating topics | `Create` on the topic (or Cluster) |
| Share group consumer | `Read` on the topic + `Read` on the group |

### Managing ACLs

```bash
# producer
bin/kafka-acls.sh --bootstrap-server broker1:9094 --command-config admin.properties \
  --add --allow-principal User:orders-svc --producer --topic orders

# consumer in group billing
bin/kafka-acls.sh --bootstrap-server broker1:9094 --command-config admin.properties \
  --add --allow-principal User:billing-svc --consumer --topic orders --group billing

# all topics starting with "payments." for one team
bin/kafka-acls.sh --bootstrap-server broker1:9094 --command-config admin.properties \
  --add --allow-principal User:payments-team --operation All \
  --topic payments. --resource-pattern-type prefixed

# block one host for everyone, everywhere
bin/kafka-acls.sh --bootstrap-server broker1:9094 --command-config admin.properties \
  --add --deny-principal 'User:*' --deny-host 10.0.0.66 --operation All --topic '*'

# list
bin/kafka-acls.sh --bootstrap-server broker1:9094 --command-config admin.properties \
  --list --topic orders
```

`--producer` and `--consumer` are shortcuts that add the full set of ACLs for that role. The same operations exist on `Admin` (`createAcls`, `describeAcls`, `deleteAcls`), and changing ACLs itself requires `Alter` on the `Cluster` resource.

### Admin requests in KRaft

Clients send admin requests (for example `CreateTopics`) to a broker. The broker forwards them to the active controller inside an `Envelope`:

```mermaid
sequenceDiagram
    participant A as Admin (User:alice)
    participant B as Broker (User:broker)
    participant C as Active controller
    A->>B: CreateTopics over EXTERNAL listener
    B->>C: Envelope(principal=User:alice, CreateTopics) over CONTROLLER listener
    C->>C: authorize Envelope as User:broker (ClusterAction)
    C->>C: authorize CreateTopics as User:alice
    C-->>B: response
    B-->>A: response
```

That is why the authorizer must be configured on controllers too, and why broker principals must be super users or hold `ClusterAction`.

## 7. Quotas

Quotas stop one client from starving others. They are enforced per broker, by **user** principal, **client.id**, or both.

| Quota | Limits |
|---|---|
| `producer_byte_rate` | Bytes/s produced |
| `consumer_byte_rate` | Bytes/s fetched |
| `request_percentage` | Share of broker network + I/O thread time |
| `controller_mutation_rate` | Partition creations/deletions per second |
| `connection_creation_rate` | New connections per second (per IP or broker-wide) |

```bash
# alice may produce 10 MB/s and consume 20 MB/s on each broker
bin/kafka-configs.sh --bootstrap-server broker1:9094 --command-config admin.properties \
  --alter --entity-type users --entity-name alice \
  --add-config 'producer_byte_rate=10485760,consumer_byte_rate=20971520'

# default for all users
bin/kafka-configs.sh --bootstrap-server broker1:9094 --command-config admin.properties \
  --alter --entity-type users --entity-default --add-config 'request_percentage=50'
```

When a client exceeds its quota, the broker does not return an error. It **delays the response** (throttling) and sets `throttle_time_ms`, so well-behaved clients slow down by themselves. Quotas keyed by user only mean something when authentication is enabled, since otherwise everyone is `ANONYMOUS`. Connection limits (`max.connections`, `max.connections.per.ip`) add protection against connection floods.

## 8. Secrets, encryption at rest, auditing

### Keep secrets out of config files

Use **config providers** to reference secrets instead of embedding them:

```properties
config.providers=file,dir,env
config.providers.file.class=org.apache.kafka.common.config.provider.FileConfigProvider
config.providers.file.param.allowed.paths=/etc/kafka/secrets
config.providers.dir.class=org.apache.kafka.common.config.provider.DirectoryConfigProvider
config.providers.dir.param.allowed.paths=/run/secrets
config.providers.env.class=org.apache.kafka.common.config.provider.EnvVarConfigProvider

ssl.keystore.password=${file:/etc/kafka/secrets/broker.properties:keystore.password}
ssl.key.password=${dir:/run/secrets:ssl-key-password}
```

Always set `allowed.paths`. Without it, a mistaken or malicious config could make the provider read any file the process can read.

Sensitive **dynamic** broker configs (set with `kafka-configs.sh`, such as a new keystore password) are stored **unencrypted** in the metadata log as `ConfigRecord`s; Kafka only hides their values in log output. The `password.encoder.*` settings that encrypted them in ZooKeeper mode were removed with ZooKeeper (`docs/getting-started/zk2kraft.md`). Note that `docs/security/security-model.md` in the Kafka source tree still describes the old behaviour. So anyone who can read a controller's or broker's metadata directory, or a metadata snapshot, can read those values: protect `metadata.log.dir` like a secrets store, or keep such secrets out of dynamic configs and load them through a config provider instead.

### Encryption at rest

Kafka writes everything to disk in plain bytes. Options, from cheapest to strongest:

| Option | Protects against | Does not protect against |
|---|---|---|
| Disk or filesystem encryption (LUKS, cloud volume encryption) | Stolen disks, misplaced backups | Anyone logged in to the broker |
| Remote store encryption (tiered storage with S3 SSE/KMS) | Exposure of the object store | Local tier, broker operators |
| Message-level encryption in producers (keys in a KMS) | Brokers and their operators | Nothing on the broker side, but breaks broker-side features that need to read payloads |

### Audit logging

- `kafka.authorizer.logger`: at `INFO`, logs every **denied** request; at `DEBUG`, also every allowed one. Ship it off-broker to append-only storage.
- `kafka.request.logger`: per-request detail, verbose, off by default. Useful for investigations.
- Kafka has no built-in tamper-evident audit trail.

### JMX

JMX is an operators-only interface and is **unauthenticated by default**. Either disable remote JMX, bind it to localhost with a metrics exporter beside it, or enable `com.sun.management.jmxremote.authenticate=true` with TLS. Never expose it to users.

## 9. Securing a running cluster

You can add security to a live cluster without downtime by rolling restarts. Clients keep using the old listener while you migrate.

```mermaid
flowchart LR
    A["Roll 1<br/>add new secure listener(s)<br/>keep PLAINTEXT"] --> B["Migrate clients<br/>to the secure listener"]
    B --> C["Roll 2<br/>switch inter-broker and controller<br/>listeners to secure ones"]
    C --> D["Add authorizer +<br/>allow.everyone.if.no.acl.found=true<br/>create ACLs"]
    D --> E["Roll 3<br/>remove PLAINTEXT,<br/>set allow.everyone...=false"]
```

Changing SASL mechanisms works the same way: enable the new mechanism alongside the old one, move clients, then remove the old one.

## 10. A complete secure configuration

A dedicated broker with mTLS between servers and SCRAM or OAuth for clients:

```properties
# ---- roles ----
process.roles=broker
node.id=1
controller.quorum.bootstrap.servers=ctrl1.internal:9093,ctrl2.internal:9093,ctrl3.internal:9093

# ---- listeners ----
listeners=INTERNAL://0.0.0.0:9092,EXTERNAL://0.0.0.0:9094
advertised.listeners=INTERNAL://broker1.internal:9092,EXTERNAL://broker1.example.com:9094
listener.security.protocol.map=INTERNAL:SSL,EXTERNAL:SASL_SSL,CONTROLLER:SSL
inter.broker.listener.name=INTERNAL
controller.listener.names=CONTROLLER

# ---- secrets ----
config.providers=file
config.providers.file.class=org.apache.kafka.common.config.provider.FileConfigProvider
config.providers.file.param.allowed.paths=/etc/kafka/secrets

# ---- TLS (shared by all listeners unless overridden) ----
ssl.keystore.location=/etc/kafka/ssl/broker1.keystore.jks
ssl.keystore.password=${file:/etc/kafka/secrets/ssl.properties:keystore.password}
ssl.key.password=${file:/etc/kafka/secrets/ssl.properties:key.password}
ssl.truststore.location=/etc/kafka/ssl/kafka.truststore.jks
ssl.truststore.password=${file:/etc/kafka/secrets/ssl.properties:truststore.password}
ssl.enabled.protocols=TLSv1.3,TLSv1.2
ssl.client.auth=required
listener.name.external.ssl.client.auth=none

# server certificate DN -> short principal (User:broker1, User:ctrl1 ...)
ssl.principal.mapping.rules=RULE:^CN=([^.,]+).*$/$1/L,DEFAULT

# ---- SASL on EXTERNAL ----
sasl.enabled.mechanisms=SCRAM-SHA-512,OAUTHBEARER
listener.name.external.scram-sha-512.sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required;
listener.name.external.oauthbearer.sasl.server.callback.handler.class=org.apache.kafka.common.security.oauthbearer.OAuthBearerValidatorCallbackHandler
listener.name.external.oauthbearer.sasl.oauthbearer.jwks.endpoint.url=https://idp.example.com/.well-known/jwks.json
listener.name.external.oauthbearer.sasl.oauthbearer.expected.audience=kafka
listener.name.external.oauthbearer.sasl.oauthbearer.expected.issuer=https://idp.example.com
listener.name.external.oauthbearer.sasl.jaas.config=org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required;
listener.name.external.oauthbearer.connections.max.reauth.ms=3600000

# ---- authorization ----
authorizer.class.name=org.apache.kafka.metadata.authorizer.StandardAuthorizer
super.users=User:admin;User:broker1;User:broker2;User:broker3;User:ctrl1;User:ctrl2;User:ctrl3
allow.everyone.if.no.acl.found=false

# ---- limits ----
max.connections.per.ip=200
```

Run the JVM with `-Dorg.apache.kafka.sasl.oauthbearer.allowed.urls=https://idp.example.com/.well-known/jwks.json`.

Controllers use the same TLS block, `process.roles=controller`, `listeners=CONTROLLER://0.0.0.0:9093`, and the same authorizer and `super.users`.

## 11. Security and tiered storage together

Tiered storage ([tiered-storage.md](tiered-storage.md)) adds a new place where your data lives and new credentials to protect.

- **Remote store credentials** (S3 keys, IAM role, GCS service account) go to the RSM through `rsm.config.*`. Use a config provider or workload identity rather than literal keys. Grant the broker only the bucket and prefix it needs.
- **Encryption at rest in the remote tier** is up to the plugin and the store: enable server-side encryption (SSE-KMS or similar) and TLS to the store. Kafka itself sends the RSM plain segment bytes.
- **The RSM runs with full broker privileges.** It is classpath code. Use only plugins you trust. `remote.log.storage.manager.class.path` gives it an isolated classloader, which isolates dependencies, not permissions.
- **`__remote_log_metadata` is an internal topic.** On a secured cluster, the RLMM's internal clients connect through `remote.log.metadata.manager.listener.name`. Give that listener's principal what it needs (a super user, typically the broker principal), and pass client security settings with prefixes such as `rlmm.config.remote.log.metadata.common.client.security.protocol=SSL`.
- **ACLs still apply.** Reads served from remote storage go through the same `Fetch` path and the same authorizer as local reads. Tiering never bypasses topic ACLs.
- **Deleting data:** with `retention.ms` or topic deletion, remote segments are deleted by the expiration task. If you rely on deletion for compliance, monitor `RemoteDeleteErrorsPerSec` and the store's own lifecycle rules.

## 12. Where it lives in the code

| Area | Path |
|---|---|
| SASL mechanisms | `clients/src/main/java/org/apache/kafka/common/security/{plain,scram,oauthbearer,kerberos,token}/` |
| TLS | `clients/src/main/java/org/apache/kafka/common/security/ssl/` |
| Principal builder | `clients/.../security/authenticator/DefaultKafkaPrincipalBuilder.java` |
| Broker security configs | `clients/src/main/java/org/apache/kafka/common/config/internals/BrokerSecurityConfigs.java` |
| Authorizer | `metadata/src/main/java/org/apache/kafka/metadata/authorizer/StandardAuthorizer.java` |
| Config providers | `clients/src/main/java/org/apache/kafka/common/config/provider/` |
| Official docs | `docs/security/*.md`, starting with `docs/security/security-model.md` |
