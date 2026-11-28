# Terraform GCP Foundation

## Trạng thái

R2 Terraform source đã được triển khai và validate. Bootstrap apply đã
tạo private GCS bucket lưu Terraform state. Dev stack đã kết nối vào
remote backend. No-compute foundation đã apply và plan sau recovery báo `No
changes`: canonical/temp bucket, VPC, Artifact Registry, service accounts và
IAM nền đã tồn tại; GKE/Jenkins vẫn tắt.

> **Plan trên dev state hiện tại (cập nhật TF-1B, 2026-11-28).** State dùng chung đã chứa GKE
> cluster, `cpu-pool`, các binding Workload Identity và tài nguyên Vault KMS. Vì vậy
> `enable_gke`, `enable_vault_kms` và `enable_in_cluster_cd` **không còn giá trị mặc định**:
> phải đặt rõ trong `terraform.tfvars` local (`true`, `true`, `true`; các tài nguyên CI/CD đã được
> import vào state ở TF-3B, 2026-11-28, nên `false` sẽ plan xoá chúng; xem
> [`terraform.tfvars.example`](../../infra/terraform/gcp/environments/dev/terraform.tfvars.example)),
> nếu không Terraform dừng với lỗi thiếu biến. `gke_master_authorized_cidrs` phải chép đúng danh sách
> hiện có của cluster. Mọi plan được đọc bằng `terraform show -json` trước khi apply; plan có
> `delete` hoặc replace thì không apply khi chưa có phê duyệt của owner. Không bao giờ dùng
> `enable_gke = false` để cho cluster ngủ: sleep/wake là `ops/gcp/cloud_lab.py`; `false` sẽ plan xoá
> cluster, node pool và các binding Workload Identity. Kết quả audit:
> [TERRAFORM_TF1A_AUDIT.md](../workplans/edai2/TERRAFORM_TF1A_AUDIT.md).

Project và vị trí đã khóa:

```text
project: ewallet-data-ai-platform-hg26
region:  asia-southeast1
zone:    asia-southeast1-b
```

Terraform không quản lý budget/alert đã tạo trên GCP Console. Nó cũng không
chạy generator, Spark, Airflow, Feast, ML hoặc Kubernetes application.

## Terraform tạo những gì

```text
bootstrap
└── private versioned GCS state bucket

environments/dev
├── required APIs
├── custom VPC + regional subnet + Private Google Access
├── protected canonical data bucket
├── seven-day temporary/staging bucket
├── Docker Artifact Registry
├── workload service accounts + least-privilege IAM
├── Dataproc Serverless batch prerequisites
├── optional GKE cluster and CPU node pool
└── optional Jenkins VM with IAP-only SSH
```

GKE và Jenkins có source code đầy đủ nhưng bị cost gate mặc định:

```hcl
enable_gke        = false
enable_jenkins_vm = false
```

Vì vậy foundation apply đầu tiên không tạo VM, GKE cluster hay node pool.
Dataproc dùng serverless batch: khai báo R2 không giữ Spark cluster chạy idle;
chi phí compute chỉ xuất hiện khi một batch thực sự được submit ở bước sau.

## Identity: ADC khác service account thế nào

**Application Default Credentials (ADC)** là credential người dùng trên laptop
được Terraform/Google SDK tự tìm thấy sau lệnh:

```bash
gcloud auth application-default login
```

ADC chỉ dùng để người vận hành tạo và đọc hạ tầng trong lúc development. File
ADC nằm ngoài repository, không copy vào Git hoặc container.

Service account là identity của workload sau khi deploy. Generator, Spark,
training, serving, GKE nodes và CI có account riêng. Terraform không tạo JSON
service-account key; workload dùng identity gắn vào runtime và về sau dùng GKE
Workload Identity.

## Cổng kiểm tra không tạo resource

Từ repository root:

```bash
bash ops/validation/validate_terraform_foundation.sh
```

Lệnh này chỉ format-check, init provider/module với backend tắt, validate HCL và
chạy contract tests. Nó không chạy `terraform apply`.

## Bước 1: bootstrap remote state

Từ clean checkout:

```bash
cd infra/terraform/gcp/bootstrap
terraform init
terraform validate
terraform plan -out=bootstrap.tfplan
terraform show -no-color bootstrap.tfplan
```

Plan được chấp nhận khi kết thúc bằng:

```text
Plan: 1 to add, 0 to change, 0 to destroy.
```

Resource duy nhất phải là
`google_storage_bucket.terraform_state`. Bucket có versioning, public-access
prevention, `force_destroy = false`, deletion policy `PREVENT` và Terraform
`prevent_destroy`.

Đây là checkpoint tạo resource đầu tiên. Sau khi review đúng plan, người vận
hành chạy:

```bash
terraform apply bootstrap.tfplan
```

Không dùng `-auto-approve`. Plan binary và local state bị Git ignore.

## Bước 2: init dev stack bằng remote state

Chỉ chạy sau khi bootstrap apply thành công:

```bash
cd ../environments/dev
terraform init -reconfigure \
  -backend-config="bucket=ewallet-data-ai-platform-hg26-tfstate" \
  -backend-config="prefix=terraform/dev"
terraform validate
terraform plan -out=dev-no-compute.tfplan
terraform show -no-color dev-no-compute.tfplan
```

Trước apply, kiểm tra plan:

- project chỉ là `ewallet-data-ai-platform-hg26`;
- `0` resource `google_container_cluster`;
- `0` resource `google_container_node_pool`;
- `0` resource `google_compute_instance.jenkins`;
- không có action destroy;
- không có `google_billing_budget`;
- canonical bucket và state bucket không bị xóa.

Kết quả plan, apply và recovery được ghi tại
[R2 Terraform foundation evidence](../evidence/cloud/r2_terraform_plan.json).

Apply đầu tiên tạo 42 resource rồi dừng ở ba Workload Identity binding vì
GKE đang tắt nên pool `${project_id}.svc.id.goog` chưa tồn tại. Binding
đã được tách thành module có `enabled = var.enable_gke` và phụ thuộc
`module.gke`; vì vậy chúng chỉ được tạo sau khi GKE pool tồn tại. Recovery
apply chỉ thêm Dataproc runtime contract và không thay đổi/xóa cloud
resource.

## Runtime outputs

Sau foundation apply, lấy output bằng:

```bash
terraform output
terraform output -raw data_bucket_name
terraform output -raw artifact_registry_url
```

Runtime config nhận bucket/project/region qua environment, không chép giá trị
vào Python:

```bash
export GCP_PROJECT_ID="$(terraform output -raw project_id)"
export GCP_REGION="$(terraform output -raw region)"
export EWALLET_DATA_BUCKET="$(terraform output -raw data_bucket_name)"
```

`DATAHUB_GMS_URL` chỉ được set sau khi DataHub được deploy; R2 không dựng
DataHub.

## Khi nào mới bật GKE và Jenkins

GKE/Jenkins chỉ bật ở R3 sau khi foundation plan/apply và cost estimate được
review. Tạo file `terraform.tfvars` local (file này bị ignore):

```hcl
enable_gke        = true
enable_jenkins_vm = true
gke_master_authorized_cidrs = ["YOUR_PUBLIC_IP/32"]
```

Sau đó phải chạy một `terraform plan` mới. GKE mặc định là zonal, CPU-only,
`e2-standard-4`, node pool kích thước cố định (autoscaler tắt, `gke_autoscaling_enabled = false`;
`ops/gcp/cloud_lab.py` đặt số node khi wake/sleep); Jenkins mặc định `e2-standard-2`. Jenkins dùng
OS Login và SSH qua IAP range, không commit private key.

GKE từ chối `enable_gke=true` nếu chưa có ít nhất một CIDR quản trị và cấm
`0.0.0.0/0`. Sau khi cluster tạo Workload Identity pool, Terraform mới tạo
binding cho ba Kubernetes service account: `data-platform/generator`,
`ml-platform/training` và `serving/fraud-inference`; Helm R3 phải dùng đúng tên
này thay vì quyền node.

## Scale down và destroy

Budget alert chỉ cảnh báo; nó không tự dừng resource. Khi không demo:

1. scale application về 0 bằng Helm/Kubernetes runbook ở R3;
2. giữ resource enabled nhưng đặt `jenkins_deletion_protection = false`, review
   và apply plan chỉ thay protection;
3. đặt `enable_jenkins_vm = false`, tạo/review plan thứ hai rồi mới bỏ VM;
4. sau khi backup stateful workload, làm tương tự với
   `gke_deletion_protection = false` trong plan thứ nhất;
5. đặt `enable_gke = false` trong plan thứ hai để bỏ cluster/node pool.

Không chạy mù `terraform destroy`. Canonical/state buckets cố ý chặn destroy.
Muốn xóa hoàn toàn phải review dữ liệu, export evidence, bỏ
`deletion_policy = "PREVENT"` và `prevent_destroy`, tạo plan riêng rồi mới xóa.
Temporary bucket có lifecycle bảy ngày nhưng `terraform destroy` vẫn cần plan
review.

## Các lỗi thường gặp

| Lỗi | Nguyên nhân | Cách xử lý |
|---|---|---|
| `Backend initialization required` | Dev stack chưa trỏ vào state bucket | Apply bootstrap rồi chạy `terraform init -reconfigure` với bucket/prefix ở trên |
| `403` khi plan/apply | ADC user thiếu quyền trên project | Kiểm tra `gcloud auth list`, project active và IAM; không tạo JSON key để lách lỗi |
| bucket name already exists | Tên GCS là global | Chọn override duy nhất trong local `.tfvars`, không hardcode credential |
| deletion protection error | Terraform đang cố xóa resource bảo vệ | Dừng và review plan; đây là guardrail đúng |
| plan có GKE/Jenkins ngoài ý muốn | Cost flag local đang bật | Đặt lại hai `enable_* = false` và tạo plan mới |

## R2: định danh riêng cho serving (2026-11-07)

**Đã chạy thật trên dự án `ewallet-data-ai-platform-hg26`.** Evidence: `docs/evidence/edai2/iam/r2_apply_20261107T143853Z`.

**Vì sao không apply bình thường.** State dev đã lệch khỏi cluster thật: node pool trong state có autoscaling 0–3, còn live thì tắt; authorized networks và network policy cũng lệch. Plan đầy đủ sẽ **xóa và tạo lại node pool**. Kể cả `-target` vào binding Workload Identity cũng kéo theo node pool, vì `module.workload_identity` có `depends_on = [module.gke]`. **Không ai được chạy `terraform apply` không giới hạn cho tới khi drift được xử lý bằng một quyết định riêng.**

| Bước | Công cụ | Kết quả |
|---|---|---|
| Plan 4 target, có lock, serial 10 | Terraform | "4 to add, 0 to change, 0 to destroy"; guard `ops.gcp.r2_terraform` chấp nhận; sha256 của plan đã lưu nằm trong `saved-plan.sha256` |
| Apply đúng plan đã lưu | **Terraform tạo** | 2 GSA `ewallet-fraud-api`, `ewallet-feature-api`; 2 binding `roles/storage.objectViewer` có điều kiện `online-feast-registry-only` (chỉ prefix `features/registries/`) |
| 2 binding Workload Identity | **`gcloud add-iam-policy-binding`** | `ml-platform/fraud-api` → `ewallet-fraud-api`; `ml-platform/feature-api` → `ewallet-feature-api`; chỉ thêm member, không thay cả policy |
| Đưa vào state | **`terraform import`**, có lock | 2 địa chỉ `module.workload_identity…["fraud_api"/"feature_api"]` |
| Readback | Terraform, gcloud | State serial 10 → 13, chỉ thêm đúng 6 địa chỉ; plan 4 target sau đó báo "No changes" |

**Không đổi** (so sánh before/after):
- binding của `ewallet-training` (`ml-platform/training`, `kubeflow/pipeline-runner`), `ewallet-serving`, `ewallet-generator`;
- các binding khác của bucket;
- node pool `cpu-pool` và các trường cluster đã đọc.

**Chưa kiểm chứng:**
- Pod chạy bằng KSA mới có thật sự nhận được danh tính GSA hay không. Việc này kiểm tra ở Gói 4, khi cluster đã wake.
- Ảnh chụp Console: owner tự chụp, vì không có ảnh tổng hợp.

## Giới hạn hiện tại

- Bootstrap và dev foundation đã apply; remote state nằm trên GCS và plan hiện
  báo `No changes`.
- Canonical/temp bucket đã tồn tại nhưng canonical chưa có dữ liệu.
- Delta-on-GCS/Dataproc smoke đã PASS và chọn Dataproc Serverless cho bounded
  cloud pilot tiếp theo.
- GKE, Jenkins, Helm, Ansible và 100 GB pipeline chưa bắt đầu.
