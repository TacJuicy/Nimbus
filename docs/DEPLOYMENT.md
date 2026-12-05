# Deployment

## Kubernetes with Minikube

Install Docker, Minikube, and kubectl. From the repository root, start a cluster with enough memory for the stateful services and build the seven images. The manifest requests a default StorageClass for each PVC.

```bash
minikube start --driver=docker --cpus=4 --memory=6144
minikube addons enable ingress
make images
for service in gateway scheduler registry worker autoscaler notification frontend; do
  minikube image load "nimbus/$service:local"
done
kubectl create namespace nimbus
```

On PowerShell, build the Go images and load the complete set:

```powershell
minikube start --driver=docker --cpus=4 --memory=6144
minikube addons enable ingress
$services = @('gateway','scheduler','registry','worker','autoscaler','notification')
foreach ($service in $services) {
  docker build -f deployments/docker/backend.Dockerfile --build-arg "SERVICE=$service" -t "nimbus/${service}:local" .
  if ($LASTEXITCODE -ne 0) { throw "Build failed for $service" }
  minikube image load "nimbus/${service}:local"
}
docker build -t nimbus/frontend:local frontend
minikube image load nimbus/frontend:local
kubectl create namespace nimbus
```

Copy `deployments/kubernetes/secrets.example.yml` to `deployments/kubernetes/secrets.local.yml`. Use random values, a URL-safe database password, and distinct 32-character or longer JWT and registry credentials. Apply the secrets and workloads.

```bash
kubectl apply -f deployments/kubernetes/secrets.local.yml
kubectl apply -k deployments/kubernetes
kubectl -n nimbus rollout status deployment/gateway --timeout=180s
kubectl -n nimbus rollout status deployment/worker --timeout=180s
kubectl -n nimbus get pods,pvc,ingress
```

Map `nimbus.local` to the reachable ingress address and browse to `http://nimbus.local`. For environments where the Minikube VM IP is unreachable, run `kubectl -n ingress-nginx port-forward service/ingress-nginx-controller 3000:80`, map `nimbus.local` to `127.0.0.1`, and set the browser origin before visiting `http://nimbus.local:3000`.

```bash
kubectl -n nimbus set env deployment/gateway WEB_ORIGIN=http://nimbus.local:3000
kubectl -n nimbus rollout status deployment/gateway
```

Run `kubectl -n nimbus port-forward service/grafana 3001:3000` for Grafana and `kubectl -n nimbus port-forward service/prometheus 9091:9090` for Prometheus. Submit multiple long-running simulations and observe `kubectl -n nimbus get deployment worker -w`. The controller can reconcile `deployments/scale` on the single worker Deployment. Avoid adding an HPA for it. Applying the base Deployment manifest again resets its initial replica count before the controller's next reconciliation.

Preview manifests with `kubectl kustomize deployments/kubernetes`. Against a live cluster with the namespace and prerequisites, validate against admission and schema using `kubectl apply --dry-run=server -k deployments/kubernetes`. Remove the demo and its in-namespace data with `kubectl delete namespace nimbus`. Remove the whole disposable cluster with `minikube delete`.

### kind alternative

Create a disposable cluster and load the locally built images.

```bash
kind create cluster --name nimbus
make images
kind load docker-image --name nimbus nimbus/gateway:local nimbus/scheduler:local nimbus/registry:local nimbus/worker:local nimbus/autoscaler:local nimbus/notification:local nimbus/frontend:local
```

If kind reports a missing digest during image import, export a single node platform with `docker save --platform linux/amd64` and try `kind load image-archive`. To import directly on a single-node Linux amd64 kind cluster, run `docker cp nimbus-images.tar nimbus-control-plane:/root/nimbus-images.tar` and then `docker exec nimbus-control-plane ctr --namespace=k8s.io images import --platform linux/amd64 /root/nimbus-images.tar`.

Apply the same namespace, secret and Kustomize resources, then use `kubectl -n nimbus port-forward service/gateway 8080:8080` for direct API testing. To serve the browser through an Ingress on kind, provide an ingress controller and align its class and reachable host with the manifest and gateway origin. Delete the disposable cluster with `kind delete cluster --name nimbus`.

## AWS infrastructure

Terraform provisions an encrypted gp3 root volume per AL2023 EC2 instance, a VPC with routed public subnets, optional private agent subnets with NAT egress, a scoped node security group, and EC2 roles for Systems Manager. The security group opens no inbound internet port. The demo uses Session Manager tunnels and avoids an ALB. A public installation can add a TLS ingress or existing ALB, restrictive ingress policy, and durable backing services.

Use a Terraform identity scoped to EC2 networking, instances and volumes in the selected region, the SSM public AMI lookup, and IAM instance profile and role management for the Nimbus role. Permit `iam:PassRole` only for the generated Nimbus node role. Interactive operators need Session Manager start/terminate permissions for the Nimbus instances and selected session documents. Put shared Terraform state in a protected backend if using a team account.

From `infrastructure/terraform`, review the example variables and plan:

```bash
cp terraform.tfvars.example terraform.tfvars
terraform init
terraform fmt -check
terraform validate
terraform plan -out=nimbus.tfplan
```

Provisioning is an explicit operator action. After reviewing the planned billable resources, apply with `terraform apply nimbus.tfplan`. Read IDs and addresses with `terraform output`.

### Single EC2 host with Compose

Leave `agent_count = 0`. Open an EC2 shell using `aws ssm start-session --target i-...`. On the host, install and start Docker, and install the official Docker Compose CLI plugin if `docker compose version` is unavailable.

```bash
sudo dnf install -y docker
sudo systemctl enable --now docker
if ! sudo docker compose version; then
  sudo mkdir -p /usr/local/lib/docker/cli-plugins
  sudo curl -fsSL https://github.com/docker/compose/releases/download/v5.3.1/docker-compose-linux-x86_64 -o /usr/local/lib/docker/cli-plugins/docker-compose
  sudo chmod 0755 /usr/local/lib/docker/cli-plugins/docker-compose
fi
sudo docker compose version
```

Copy the repository to the host over an existing private source channel, or package it locally and upload the archive to an existing private S3 bucket. A short-lived presigned download can transfer the archive without granting the instance S3 privileges.

```bash
# Operator computer, from the repo root
tar --exclude=.git --exclude=.toolchain --exclude=frontend/node_modules --exclude=frontend/.next --exclude=.env --exclude=.terraform --exclude=secrets.local.yml --exclude=terraform.tfvars --exclude=*.tfstate --exclude=*.tfplan -czf /tmp/nimbus-src.tar.gz .
aws s3 cp /tmp/nimbus-src.tar.gz s3://YOUR_PRIVATE_BUCKET/nimbus-src.tar.gz
aws s3 presign s3://YOUR_PRIVATE_BUCKET/nimbus-src.tar.gz --expires-in 600
```

In the SSM shell, use the presigned URL with `curl -fL "$NIMBUS_ARCHIVE_URL" -o /tmp/nimbus-src.tar.gz`, extract it to a fresh directory, copy `.env.example` to `.env`, and replace all demo secrets. Leave the ports bound to `127.0.0.1`.

```bash
sudo docker compose up --build -d
sudo docker compose ps
```

On your computer, start a tunnel for the dashboard. Use separate sessions for Grafana on port 3001 or the API on 8080 if needed.

```bash
aws ssm start-session --target i-... --document-name AWS-StartPortForwardingSession --parameters '{"portNumber":["3000"],"localPortNumber":["3000"]}'
```

### Multi-node EC2 k3s

Set `agent_count = 2` before planning. Leave `private_agents = false` for the low-cost node topology, with no public ingress rules. Enable `private_agents` if agents should have private IPs only and NAT egress is acceptable.

1. Connect to the control instance through SSM and install a supported k3s release. Use matching versions on control and agents. Set `K3S_VERSION` to the release you reviewed. Run the official install command with `INSTALL_K3S_VERSION="$K3S_VERSION"`. The default server installation supplies Traefik and local-path persistence. The installation is a single-control-plane demonstration.
2. Read the agent join token from `/var/lib/rancher/k3s/server/node-token` in the control session. On each agent, install k3s with `K3S_URL=https://CONTROL_PRIVATE_IP:6443`, `K3S_TOKEN` set to that token, and the same pinned release. Protect the token from logs and shell history.
3. Label the agents and confirm the cluster sees them with `sudo k3s kubectl get nodes -o wide`. Build amd64 images with `make images` on a Linux amd64 Docker machine. Export all seven with `docker save -o nimbus-images.tar nimbus/gateway:local nimbus/scheduler:local nimbus/registry:local nimbus/worker:local nimbus/autoscaler:local nimbus/notification:local nimbus/frontend:local`. Transfer the tar to each node using the same private transfer method, then run `sudo k3s ctr images import nimbus-images.tar` on each node.
4. Copy the Kubernetes manifests to the control node. Create the namespace and secrets as in the Minikube instructions. Change `ingressClassName` from `nginx` to `traefik` in the EC2 copy and apply with `sudo k3s kubectl apply -k deployments/kubernetes`.
5. Use SSM to forward remote port 80 to local port 3000, map `nimbus.local` to loopback, and set gateway `WEB_ORIGIN=http://nimbus.local:3000`. Inspect worker placement using `sudo k3s kubectl -n nimbus get pods -l app=worker -o wide`. To force worker-only placement on the two agents, label each agent `nimbus-worker=true` and add a `nodeSelector` for that label under the worker Deployment's `spec.template.spec` before applying.

The shared security group permits TCP 6443, UDP 8472, and TCP 10250 between its member nodes. Local-path PVCs stay on the node that provisions them. Use durable volume and backup architecture before depending on data across node loss.

### Estimated cost and cleanup

For 730 hours in us-east-1, budget roughly **$36/month** for one t3.medium with 24 GiB gp3 and one public IPv4 address, or **$108/month** for three comparable public-address nodes. Private agents add a NAT gateway, its public IPv4 address, and billed data processing. Estimates exclude taxes, transfer, snapshots, and temporary storage. The Terraform configuration uses standard T3 CPU credit mode. Check rates before applying. [EC2 T3 pricing](https://aws.amazon.com/ec2/instance-types/t3/) · [EBS pricing](https://aws.amazon.com/ebs/pricing/) · [VPC pricing](https://aws.amazon.com/vpc/pricing/)

To clean up, end SSM sessions, remove any temporary S3 objects uploaded for the demo, and run `terraform plan -destroy` followed by `terraform destroy` from the same state and configuration. Check for retained resources created outside Terraform, especially EBS snapshots or private transfer artifacts.
