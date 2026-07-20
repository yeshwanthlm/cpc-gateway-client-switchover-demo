# EKS Primary Cluster (cp-primary)

## Overview
This Terraform configuration provisions the Primary EKS cluster for running Confluent Platform with 3 Kafka brokers.

**Cluster Name:** cp-primary  
**Region:** us-west-2 (Oregon)  
**VPC CIDR:** 10.0.0.0/16

## Cluster Specifications

### Node Configuration
- **Node Count**: 3 nodes (min: 3, desired: 3, max: 6)
- **Instance Type**: m5.2xlarge
  - 8 vCPUs
  - 32 GB RAM
  - Up to 10 Gbps network performance
  - Optimized for Kafka workloads
- **Root Volume**: 100 GB gp3 EBS volume per node

### Storage for Kafka Brokers
- **Storage per Broker**: 1 TB (1024 GiB)
- **Total Storage**: 3 TB across 3 brokers
- **Volume Type**: gp3 EBS volumes with 3000 IOPS and 125 MiB/s throughput
- **Provisioning**: Dynamic provisioning via EBS CSI driver

## Deployment Steps

### 1. Deploy EKS Cluster
```bash
cd terraform/cluster-1
terraform init
terraform plan
terraform apply
```

### 2. Configure kubectl
```bash
aws eks update-kubeconfig --region us-west-2 --name cp-primary
```

### 3. Create Confluent Namespace
```bash
kubectl create namespace confluent
```

### 4. Deploy Storage Configuration
```bash
kubectl apply -f ../../kubernetes/storage/kafka-storageclass-hub.yaml
```

### 5. Verify Storage
```bash
# Check StorageClass
kubectl get storageclass kafka-storage

# Check PVCs (after Kafka deployment)
kubectl get pvc -n confluent
```

## Architecture

### Node Distribution
- 3 EKS nodes across 3 availability zones in us-west-2
- Each node can host one Kafka broker
- Node affinity ensures broker-to-node mapping

### Storage Architecture
- Each Kafka broker gets a dedicated 1 TB EBS volume
- Volumes are retained on broker deletion (reclaimPolicy: Retain)
- Encryption at rest enabled
- Volume expansion supported for future growth

### Network Configuration
- VPC: 10.0.0.0/16
- Private subnets: 10.0.1.0/24, 10.0.2.0/24, 10.0.3.0/24
- Public subnets: 10.0.101.0/24, 10.0.102.0/24, 10.0.103.0/24
- NAT Gateways: One per AZ (3 total)

## Multi-Cluster Setup

This is the **Primary cluster** in a 2-cluster Confluent Platform deployment:
- **cp-primary** (us-west-2): Primary cluster with 3 Kafka brokers
- **cp-dr** (us-east-1): DR cluster with 3 Kafka brokers

Configure Cluster Linking to replicate data between the two clusters.
