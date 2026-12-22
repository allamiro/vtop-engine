# Store credentials, private CAs and proxies

How the archive engine's native S3 backend (`upload.backend: s3_native`) gets
its credentials, which certificate authorities it trusts, and how it reaches a
store through a proxy. This matters most at a remote site, where no
long-lived key should sit on the device, the store may have a certificate from
a private CA, and the only way out is a forward proxy. Only what the code
shows working is described as working; the rest is listed under
[Not tested](#not-tested).

The backend is built on the AWS SDK for Rust (`aws-config` 1.8 with its
default features, `aws-sdk-s3` 1.x), so all three come from the SDK's own
behaviour and are read from the engine's environment. Nothing here is a
`config.yaml` key.

## Credentials

The backend uses the SDK's default credential chain
(`crates/vtop-upload/src/s3_native.rs`, `S3NativeBackend::new`). The SDK tries
each source in order and uses the first that answers:

1. Environment variables: `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, and
   `AWS_SESSION_TOKEN` for temporary credentials.
2. The shared config and credentials files (`AWS_CONFIG_FILE`,
   `AWS_SHARED_CREDENTIALS_FILE`, `AWS_PROFILE`), including a profile with
   `credential_process`.
3. A web identity token (`AWS_WEB_IDENTITY_TOKEN_FILE` with `AWS_ROLE_ARN`).
4. The container credentials endpoint (`AWS_CONTAINER_CREDENTIALS_FULL_URI`
   or `..._RELATIVE_URI`).
5. The EC2 instance metadata service.

Off EC2, set `AWS_EC2_METADATA_DISABLED=true` in the engine's environment
file, so that an engine with no other credentials fails at once instead of
trying `169.254.169.254`.

Credentials are never written to `config.yaml`, a manifest or a log
([security model §3](../SECURITY_MODEL.md#3-credential-handling)).

### Short-lived credentials from a device identity

`credential_process` names a program the SDK runs to get credentials; it
prints a JSON document with `Version` (which must be `1`), `AccessKeyId`,
`SecretAccessKey`, `SessionToken` and `Expiration`
([AWS SDKs and Tools reference: process credentials](https://docs.aws.amazon.com/sdkref/latest/guide/feature-process-credentials.html)).
That program is where a device turns its own identity into temporary store
credentials, so no long-lived access key is stored on it.

On AWS, the AWS IoT Core credentials provider does exactly that exchange: the
device presents its X.509 certificate over mutual TLS to the provider's
endpoint, names a role alias, and gets temporary credentials valid for 15
minutes to 12 hours, 1 hour by default
([AWS IoT: authorizing direct calls to AWS services](https://docs.aws.amazon.com/iot/latest/developerguide/authorizing-direct-aws.html)).
A small helper that makes that call and prints the result in the
`Version: 1` shape is a `credential_process`:

```ini
# /etc/vtop/aws-config, named by AWS_CONFIG_FILE in the engine's environment
[profile edge]
credential_process = /usr/local/libexec/vtop/iot-credentials
```

with `AWS_CONFIG_FILE=/etc/vtop/aws-config` and `AWS_PROFILE=edge` in the
engine's environment file (`EnvironmentFile=` in the
[systemd unit](../../examples/systemd/vtop-engine.service)).

What is tested: `crates/vtop-upload/tests/store_identity.rs`
(`a_credential_process_profile_signs_the_requests`) builds the backend with
only a `credential_process` profile in its environment, and checks that the
request is signed with the key the program printed and carries its session
token. What is not: the AWS IoT exchange itself, and any particular helper.
The process credentials page warns that anyone who can write the config file
can change the command that is run: keep it, and the helper, writable by root
only.

The certificate's private key is still on the device, used by the helper. A
key held in a TPM or secure element is the helper's business, not the
engine's.

## Private certificate authorities

The backend verifies the store's certificate against the platform's trusted
roots, read through `rustls-native-certs`. Two environment variables replace
them:

- `SSL_CERT_FILE`: a PEM file of certificates. When it is set, those
  certificates are the trusted roots for the store connection, **instead of**
  the platform's. Put the private CA there, and any public root the engine
  also needs (for example for a public store, or STS).
- `SSL_CERT_DIR`: directories of certificate files.

What is tested: `an_https_store_is_reached_through_the_proxy_and_trusted_only_by_the_named_ca`
in the same test file serves an `https://` store with a certificate that only
`SSL_CERT_FILE` names. The backend verifies an object through it, and with a
different certificate in the file the same store is refused and no request
reaches it.

VTOP hands the SDK's client its TLS provider, to count which key exchange each
store connection settles on
([TLS for S3-compatible endpoints](../SECURITY_MODEL.md#tls-for-s3-compatible-endpoints)).
Trusted roots and proxies are still the SDK's. The tests named on this page run
in both kinds of build, with that provider and without it.

There is no setting that turns certificate verification off.
`upload.verify_tls: false` only allows a plaintext `http://` endpoint; it does
not stop certificates being checked on `https://`. The engine's other TLS
clients have their own settings: `sources.kafka.ssl_ca_location` for Kafka,
`sslrootcert` in the PostgreSQL URL, and the OTLP exporter, which reads the
same `SSL_CERT_FILE` and `SSL_CERT_DIR`
([OpenTelemetry export](../SECURITY_MODEL.md#opentelemetry-export-683)).

## Proxies

The SDK's HTTP client reads the standard proxy variables, `HTTPS_PROXY`,
`HTTP_PROXY`, `ALL_PROXY` and `NO_PROXY` (upper or lower case), for SDK
behaviour versions from 2025-08-07 on; the backend uses the latest behaviour
version. For an `https://` store, the client opens a `CONNECT` tunnel through
the proxy and runs TLS to the store inside it, so the store's certificate is
still verified end to end and the engine does not need to resolve the store's
name itself.

What is tested: the same test sets `HTTPS_PROXY` to a proxy on loopback and
points the backend at a store whose host name resolves nowhere (under
`.invalid`). The request arrives at the proxy as `CONNECT <store>:443`, and
the HEAD crosses the tunnel.

The proxy applies to the S3 client only:

- The Kafka source connects to the brokers directly.
- The OTLP exporter uses no proxy.
- A proxy that intercepts TLS (it presents its own certificate for the store,
  which you then trust through `SSL_CERT_FILE`) sees and can change every
  request and answer, the verification's included. VTOP's checks then hold
  only as far as that proxy is trusted. Prefer a proxy that tunnels.

## Not tested

These are not shown by any test, and are recorded in
[Known limitations](../reference/limitations.md):

- The other credential sources of the chain as used by the engine: the SSO
  and web identity providers, the container credentials endpoint and the
  instance metadata service. Environment credentials are used by every
  native S3 test, and with a temporary session token by the AWS leg of the
  S3 compatibility runs.
- The AWS IoT credentials exchange end to end, with any helper.
- A proxy that requires authentication (credentials in the proxy URL), and
  an `https://` proxy.
- A client certificate (mutual TLS) to the S3 endpoint: the backend has no
  setting for one.
