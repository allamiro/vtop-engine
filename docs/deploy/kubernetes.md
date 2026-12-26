# Kubernetes with Helm

The [Helm chart](../install/helm.md) deploys the **cluster plane**: a
StatefulSet of `vtop-node` processes, each a metadata Raft voter and a data
replica. It does not run the archive engine (see the note on
[Choose a deployment](index.md)). What the cluster plane is:
[Architecture](../concepts/architecture.md#the-cluster-plane-optional). Every
value is in the [chart README](../../helm/vtop/README.md#values); this page is
the order of operations.

## Prerequisites

- Kubernetes 1.25 or later, and the chart from a checkout of the release
  ([Helm chart](../install/helm.md#get-the-chart)).
- `vtopctl` on your workstation, for bootstrap.
- Two TLS Secrets you mint (below). The chart ships no credentials.
- Your identities: `cluster.id`, `data.nodeUuids`, `data.range.topic`,
  `data.range.rangeId`, `data.segmentId`, `data.principalId`. None has a
  default, because each must match a certificate.

### Choose the shape

| Value | Options | Default |
|---|---|---|
| `deployment.mode` | `colocated`: one StatefulSet, every pod runs both roles, sized by `replicaCount`. `separated`: a metadata tier and a data tier, sized by `deployment.meta.replicaCount` and `deployment.data.replicaCount`. | `colocated` |
| `data.topology` | `standalone`: every pod serves its own independent range. `replicated`: one range across the pods, led by whoever holds the metadata lease. | `standalone` |
| `replicaCount` | Prefer an odd count; 3 is the smallest metadata group that survives one failure. | `3` |

`replicated` also requires `data.lease.enabled: true`, `data.lease.topicUuid`,
`data.fencingEpoch: 0` and an odd replica count; the chart refuses to render
without them.
[`ci/replicated-values.yaml`](../../helm/vtop/ci/replicated-values.yaml) is a
complete example.

A replicated range can also serve Kafka clients from every pod, so a client
follows a failover with no restart: set `data.kafka.enabled: true` and
`data.kafka.acknowledgeUnauthenticated: true`
([`ci/replicated-kafka-values.yaml`](../../helm/vtop/ci/replicated-kafka-values.yaml)
is the overlay). The gateway has no identity check, so restrict its port
(`ports.kafka`, 9092) with `networkPolicy.clientFrom` or the mesh. See
[Helm: the Kafka gateway on a replicated range](../install/helm.md#the-kafka-gateway-on-a-replicated-range).

### TLS Secrets

Two Secrets (they may be the same Secret) in the release namespace, each
holding:

| Key | Content |
|---|---|
| `ca.pem` | The cluster CA bundle |
| `node-<ordinal>.pem` | The leaf certificate for pod `<fullname>-<ordinal>` |
| `node-<ordinal>-key.pem` | Its private key |

- **Metadata Secret** (`tls.metaSecretName`): the leaf's CN is the metadata
  node id, `ordinal + 1`. `node-0.pem` carries `CN=1`.
- **Data Secret** (`tls.dataSecretName`): the CN is `data.nodeUuids[ordinal]`.
- Every leaf needs the `serverAuth` and `clientAuth` extended key usages and a
  SAN for the pod's headless FQDN,
  `<fullname>-<ordinal>.<fullname>-headless.<namespace>.svc.cluster.local`.

[`scripts/live-chaos/gen-certs.sh`](../../scripts/live-chaos/gen-certs.sh)
shows how to mint them (ECDSA P-256).

#### Renew the TLS Secrets

After you change a Secret, Kubernetes updates the files in the running pods. That
can take a minute or two. A node looks at them once a minute and takes a
certificate from the same CA with the same names over by itself. **You need no
restart for that.** Check it in the log (`is taken over`) or by
`vtop_tls_certificate_not_after_timestamp_seconds`.

That goes for the metrics endpoint (`observability.tls.secretName`) too, if
`cert.pem` there has
[the CA's certificate behind the endpoint's own](cluster-plane.md#the-certificate-of-a-metrics-endpoint).

A new CA or other names need a restart of the pods. The log says
`waits for a restart`, and what to check first. With `deployment.mode: colocated`,
the default, there is one StatefulSet, and each restart renews both roles:

```bash
kubectl -n vtop rollout restart statefulset/<fullname>
kubectl -n vtop rollout status statefulset/<fullname>
```

With `deployment.mode: separated` there are two. While no certificate has ended,
the metadata tier goes first:

```bash
kubectl -n vtop rollout restart statefulset/<fullname>-meta
kubectl -n vtop rollout status statefulset/<fullname>-meta
kubectl -n vtop rollout restart statefulset/<fullname>-data
```

The rollout waits for `/readyz`, not for a replaced node to catch up. To check
each one, step it with `rollingUpdate.partition`
([Upgrade the metadata tier](../PRODUCTION_HA.md#18-operator-runbook--rollback-procedures)).
If certificates have ended already and the new ones are from another CA, do not use
these commands: they can stop ranges that still work, or wait for a pod that cannot
catch up. Follow the last steps of
[Renew the certificates in time](cluster-plane.md#renew-the-certificates-in-time)
instead, for `colocated` its three steps for the data nodes, and restart the pods
one by one with `kubectl -n vtop delete pod <name>`.

For a new CA, put both CAs into `ca.pem` and restart everything before any
certificate comes from the new one:
[Renew the certificates in time](cluster-plane.md#renew-the-certificates-in-time)
has the order and the reasons.

## Steps

1. **Create the Secrets**, for example:

    ```bash
    kubectl -n vtop create secret generic vtop-meta-tls \
      --from-file=ca.pem=ca.pem \
      --from-file=node-0.pem=meta-1.pem --from-file=node-0-key.pem=meta-1-key.pem \
      --from-file=node-1.pem=meta-2.pem --from-file=node-1-key.pem=meta-2-key.pem \
      --from-file=node-2.pem=meta-3.pem --from-file=node-2-key.pem=meta-3-key.pem
    ```

2. **Render, then install:**

    ```bash
    helm template vtop helm/vtop -f my-values.yaml > /dev/null
    helm install vtop helm/vtop --namespace vtop --create-namespace -f my-values.yaml
    kubectl -n vtop get pods -w
    ```

    On a cold install the first pods often restart once or twice: a node exits
    if a peer's name does not resolve yet. It settles; do not loosen the probes.

    Later on, a metadata pod that restarts again and again usually has a full
    volume: the node ends when it cannot write, and the kubelet starts it again
    ([VtopMetaRaftStopped](../operate/runbooks.md#vtopmetaraftstopped)).

3. **Bootstrap the metadata group once.** Forward a specific pod, not the
   Service, because each pod's certificate names only its own FQDN:

    ```bash
    kubectl -n vtop port-forward pod/vtop-0 9200:9200 &
    vtopctl meta init --members 1,2,3 --config admin.yaml
    vtopctl meta status --config admin.yaml
    ```

    `admin.yaml` must set `server_name` to that pod's FQDN; the default,
    `localhost`, never matches:

    ```yaml
    endpoint: localhost:9200
    server_name: vtop-0.vtop-headless.vtop.svc.cluster.local
    ca_cert: ca.pem
    client_cert: operator.pem
    client_key: operator-key.pem
    ```

    The Common Name of `operator.pem` must be in
    `meta.adminAuthorization.operatorCommonNames`. Admin authorization is on
    by default since v0.11.0, and the chart refuses to render without an
    operator named ([chart README](../../helm/vtop/README.md#admin-authorization-on-by-default-732)).

4. **Under `replicated`, register the topic, range and nodes.** Every pod
   stays not ready until they exist, which is expected. The chart's
   post-install notes print the exact commands for your values:
   `helm get notes vtop -n vtop`.

## Verify it works

| Question | How |
|---|---|
| Is each pod live and ready? | `/healthz` and `/readyz` on port 9500. `/readyz` returns `503 not ready: <reason>`; read the reason. |
| Does the metadata group have a leader? | `vtopctl meta status --config admin.yaml`, or `vtop_meta_raft_state{state="leader"}`. |
| Who holds a replicated range? | `vtopctl --json meta range-lease --topic-uuid <uuid> --range-uuid <uuid> --config admin.yaml` |
| How far has each replica got? | `vtopctl node status --config node-client.yaml`, with a node client config naming the range, the replicas and PEM paths ([details](../NODE_OBSERVABILITY.md#vtopctl-node-status)). |

[`scripts/k8s-smoke.sh`](../../scripts/k8s-smoke.sh) installs the chart into
a live cluster and checks bootstrap, durability and, for `replicated`,
failover.

## What to monitor

- The endpoint on port 9500. It is unauthenticated: enable
  `networkPolicy.enabled` where your CNI enforces NetworkPolicy, or give it
  TLS with `observability.tls.secretName`.
- `metrics.serviceMonitor.enabled` for the Prometheus Operator.
- `metrics.prometheusRule.enabled` installs the alert rules as a
  `PrometheusRule` (it needs the Operator's CRDs, like the ServiceMonitor).
  They cover the metadata and data nodes this chart runs. The rules about the
  archive engine fire only if your Prometheus also scrapes one. `metrics.prometheusRule.labels` adds
  the labels your Prometheus's rule selector matches, and
  `metrics.prometheusRule.runbookBaseUrl` points the `runbook_url` links at
  your own copy of the [alert runbooks](../operate/runbooks.md).
- The cluster alert rules on [Metrics and alerts](../operate/monitoring.md#alerts),
  and the node metrics in [Node endpoints and metrics](../NODE_OBSERVABILITY.md).
- A pod that goes not ready because metadata fenced it is behaving correctly.

Operating notes: the PodDisruptionBudget allows one pod down at a time; the
default anti-affinity is only preferred, so set required anti-affinity or zone
spreading; on SIGTERM a leader releases its range lease so failover starts at
once (`terminationGracePeriodSeconds`, default 60).

## Secrets from an external manager

The chart mounts its own TLS Secrets with `defaultMode: 0440` and the pod's
`fsGroup: 10001`. To add a secret file from a manager (External Secrets
Operator, the Secrets Store CSI driver, Vault Agent) to the chart's pods, use
`extraVolumes` and `extraVolumeMounts`; mount the whole volume at a directory,
never with `subPath`, and use `defaultMode: 0400`, which the kubelet turns
into `0440` because of `fsGroup`.
[`ci/external-secret-values.yaml`](../../helm/vtop/ci/external-secret-values.yaml)
is a rendered example; the [chart README](../../helm/vtop/README.md#secrets-from-an-external-manager)
has the details.

The archive engine, which this chart does not run, checks the files that hold
its secrets and its ledger before reading them, and refuses ones other users
can reach. When you run it in Kubernetes yourself, mount its manifest keys
and its `engine.state_store` secret the same way: a Secret volume with
`defaultMode: 0400`, a pod `fsGroup` the engine's user belongs to, no
`subPath`, and the file paths in `config.yaml`. The resulting `0440` files
are accepted as a Kubernetes Secret mount. Keep its ledger and audit file on
a volume with `fsGroupChangePolicy: OnRootMismatch`: under the default
policy the kubelet makes every file on a writable volume group-writable at
each mount, which the engine refuses. The rule, the override and the
recipes for each manager are on
[Secret files and their permissions](../operate/secrets.md).

## Upgrade notes

**Do not let a plain `helm upgrade` replace the pods by itself.** The StatefulSet waits
only until a new pod is ready, and a metadata pod is ready once its listeners are
open, not once it has caught up. The next pod can then go down too early. So hold
the pods back and let them go one by one
([Production HA §18](../PRODUCTION_HA.md#18-operator-runbook--rollback-procedures)).
The same goes for a change of the config, which also replaces every pod.

**The partition does not hold the configuration back.** All pods read it from one
ConfigMap, and `helm upgrade` replaces that at once. A pod that is held back, and whose
container restarts for any reason, starts the old release on the new configuration. A
node refuses a key it does not know. If the new chart writes such a key, that pod stays
down until its turn, and with another pod being replaced that can be two voters at a
time. With a change of the values alone, such a pod takes the new values before its
turn. So look at the difference first (step 1), and do not pause between the pods for
longer than the checks need.

The commands are for `deployment.mode: colocated`, three replicas and a release named
`vtop`. In `separated` mode there are two sets, `<fullname>-meta` and
`<fullname>-data`: hold both back before the upgrade, then step the metadata set and
after it the data set.

1. **Compare the configuration** of the running release with the new one. Look for keys
   under `data:` that are new:

    ```bash
    helm get manifest vtop --namespace vtop > before.yaml
    helm template vtop helm/vtop --namespace vtop -f my-values.yaml > after.yaml
    diff before.yaml after.yaml
    ```

2. **Hold every pod back.** The partition is the number of replicas:

    ```bash
    kubectl -n vtop patch statefulset vtop \
      -p '{"spec":{"updateStrategy":{"rollingUpdate":{"partition":3}}}}'
    ```

3. **Upgrade the release**, with the new release's chart (or `image.tag`), and without
   `--force`, which can replace the set and the partition with it. No pod is replaced
   yet, but the configuration is. Check that the partition is still there:

    ```bash
    helm upgrade vtop helm/vtop --namespace vtop -f my-values.yaml
    kubectl -n vtop get statefulset vtop \
      -o jsonpath='{.spec.updateStrategy.rollingUpdate.partition}{"\n"}'
    ```

4. **Let one pod go**, the one with the highest number, by lowering the partition by
   one (`2` replaces `vtop-2`). Before you lower it again, check the replaced pod:
    - `/readyz` answers 200;
    - `vtopctl meta status`, asked of that pod, shows a `last_applied` that has reached
      the leader's. Use a client config without `peers`, or compare the `node_id`:
      another voter can answer for one that does not;
    - with `data.topology: replicated`, `vtopctl node status` shows that its replica
      has caught up.

    Go on until the partition is `0`.
5. **Raise the cluster feature level** once every pod runs the new release: `vtopctl
   meta enable-features`. Raising is permanent; see
   [Upgrades](../operate/upgrades.md#2-then-raise-the-cluster-feature-level).

Go from one release to the next, never back. Read the
[upgrade notes](../operate/upgrades.md) of the release first.

**If metadata pods end at every start** with a panic in `redact.rs`, follow
[Metadata nodes that do not start](../operate/upgrades.md#metadata-nodes-that-do-not-start).
When most of them are down there is no leader, and the checks of step 4 cannot pass.

**What the chart cannot do** is choose the order: a StatefulSet replaces the highest
number first, whoever leads. Where an upgrade note asks for the leader to be last, the
range can change its leader once more than needed. On a `segment_format: v1` range
that nobody writes to, readers can then wait at an older position until one new
record is written, or until the pod that is restarting is back.

[`scripts/k8s-smoke.sh`](../../scripts/k8s-smoke.sh) does not cover an upgrade, and
no CI job runs these steps.
