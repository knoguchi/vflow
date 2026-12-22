# Running vFlow on Kubernetes

The manifest in [kubernetes/deploy.yaml](/kubernetes/deploy.yaml) creates a Service, a Deployment, and a ConfigMap. It runs three vFlow pods, one per node, and mounts the ConfigMap at `/etc/vflow`.

```
kubectl apply -f https://raw.githubusercontent.com/knoguchi/vflow/master/kubernetes/deploy.yaml
```

## Ports

| Name | Protocol | Port | Purpose |
|---|---|---|---|
| ipfix | UDP | 4739 | IPFIX collector |
| sflow | UDP | 6343 | sFlow collector |
| netflowv5 | UDP | 9996 | NetFlow v5 collector |
| netflowv9 | UDP | 4729 | NetFlow v9 collector |
| stats | TCP | 8081 | `/metrics`, `/healthz`, `/readyz`, and optional JSON API |

The Service is `ClusterIP` by default, so exporters outside the cluster cannot reach it. Use a `LoadBalancer` or `NodePort` Service that accepts UDP, or host networking.

## Image

The manifest's `image:` is a placeholder, `YOUR_REGISTRY/vflow:TAG`. The project does not publish an image, so build this repository and push it to a registry your cluster can pull from:

```
docker build -t REGISTRY/vflow:TAG .
docker push REGISTRY/vflow:TAG
```

Then set `image:` in the Deployment to `REGISTRY/vflow:TAG`. `kubectl apply` fails until you do.

## Configuration

The vFlow binary reads `/etc/vflow/vflow.conf` by default, which the ConfigMap provides. Every key is listed in [config.md](config.md).

The example sets `mq-name: nsq`, but the manifest does not deploy NSQ. Until you add an NSQ service or change the producer, decoded flows have no destination.

To expose the JSON API (`/sys` and `/flow`), add `stats-json: true` to the ConfigMap. It is off by default.

## Probes

The manifest has no probes. To add them, put these under the `vflow` container. They need the image that includes `/healthz` and `/readyz` (PR #40):

```yaml
livenessProbe:
  httpGet:
    path: /healthz
    port: 8081
  periodSeconds: 10
readinessProbe:
  httpGet:
    path: /readyz
    port: 8081
  periodSeconds: 10
```

`/readyz` returns 503 until every enabled collector has opened its UDP port. It does not confirm that packets are arriving.

## Metrics

The Deployment has `prometheus.io/scrape: "true"` and `prometheus.io/port: "8081"` annotations, so Prometheus scrapes `/metrics` on each pod.

## Scheduling

The Deployment uses required pod anti-affinity by hostname. Each node runs at most one vFlow pod, so a cluster with fewer than three nodes leaves some pods Pending.
