"""Render the quota and suspended Job for one exclusive remote device."""
import argparse
import re
from pathlib import Path


def render(device, namespace="kube-hetero-ai"):
    if not re.fullmatch(r"(GPU|MX)-[a-fA-F0-9]{8}(-[a-fA-F0-9]{4}){3}-[a-fA-F0-9]{12}", device):
        raise ValueError("expected canonical GPU- or MX- device UUID")
    if not re.fullmatch(r"[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?", namespace):
        raise ValueError("expected valid Kubernetes namespace")
    name = device.lower()
    resource = "hetero.ai/" + name
    job = Path(__file__).with_name("job.yaml").read_text("utf8")
    job = (job.replace("namespace: kube-hetero-ai\n", f"namespace: {namespace}\n")
           .replace("hetero.ai/elastic-gpu", resource)
           .replace("hetero-local-queue", name)
           .replace("hetero.ai/workload: offline-batch", "hetero.ai/device: " + name)
           .replace("name: real-batch\n", "name: batch-" + name + "\n"))
    return f"""apiVersion: kueue.x-k8s.io/v1beta1
kind: ClusterQueue
metadata:
  name: {name}
spec:
  namespaceSelector:
    matchLabels:
      kubernetes.io/metadata.name: {namespace}
  preemption:
    withinClusterQueue: LowerPriority
  resourceGroups:
    - coveredResources: [cpu, memory, pods, {resource}]
      flavors:
        - name: flavor-elastic-gpu
          resources:
            - {{name: cpu, nominalQuota: "1"}}
            - {{name: memory, nominalQuota: "1Gi"}}
            - {{name: pods, nominalQuota: "4"}}
            - {{name: {resource}, nominalQuota: "1"}}
---
apiVersion: kueue.x-k8s.io/v1beta1
kind: LocalQueue
metadata:
  namespace: {namespace}
  name: {name}
spec:
  clusterQueue: {name}
---
{job}"""


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("uuid")
    parser.add_argument("--namespace", default="kube-hetero-ai")
    args = parser.parse_args()
    print(render(args.uuid, namespace=args.namespace))
