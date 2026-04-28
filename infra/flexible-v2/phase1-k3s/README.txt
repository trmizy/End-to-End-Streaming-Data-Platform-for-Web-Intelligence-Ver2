Bộ file cho mô hình 4 node:
- 1 control: control1
- 3 worker: worker1, worker2, worker3
- MinIO chỉ chạy trên 3 worker

Các file trong bộ này:
1. config.env
2. 03-label-nodes.sh
3. minio-3worker.yaml

Những file hiện tại có thể giữ nguyên:
- 00-pre-setup.sh
- 01-setup-control.sh
- 02-setup-worker.sh

Việc bạn cần làm:
1. Sửa config.env cho đúng IP Tailscale thật của 4 node
2. Copy config.env và 03-label-nodes.sh vào control
3. Chạy setup worker bằng file 02-setup-worker.sh hiện tại cho từng worker:
   sudo bash 02-setup-worker.sh <CONTROL_IP> <WORKER_NAME> <WORKER_IP> <K3S_TOKEN>
4. Trên control:
   sudo bash 03-label-nodes.sh
5. Deploy MinIO:
   kubectl apply -f minio-3worker.yaml
