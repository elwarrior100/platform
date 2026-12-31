# Local checks mirroring CI's validate.yml (run before pushing). Not used by CI.
# CI additionally pins tool installation and has a scheduled OCI-ranges job; this Makefile never applies cloud resources.
#   make validate      everything below
#   make kustomize     render both environments (apps and lake)
#   make kubeconform   the same paths and CRD catalog as CI
#   make terraform     fmt -check + init -backend=false + validate (no backend, no plan, no state access)
#   make shellcheck    every script (-x, like CI)
#   make secrets       gitleaks over the working tree AND the git history (like CI)
#   make ci-extra      bootstrap/GC/lake-name/Superset/Trivy checks from CI
#   make test-scripts  behavioral restore/rotate/prune tests (fake kubectl/OCI)
#   make monitoring-isolation  render and prove the S5 namespace/admission invariants
.PHONY: validate kustomize kubeconform terraform shellcheck secrets ci-extra test-scripts monitoring-isolation
TMP := $(shell mktemp -d)

validate: kustomize kubeconform terraform shellcheck secrets ci-extra test-scripts monitoring-isolation

kustomize:
	kubectl kustomize envs/local/apps > $(TMP)/local.yaml
	kubectl kustomize envs/oracle/apps > $(TMP)/oracle.yaml
	kubectl kustomize envs/local/lake > $(TMP)/local-lake.yaml     # the lake name ConfigMaps (modbus ADR-021)
	kubectl kustomize envs/oracle/lake > $(TMP)/oracle-lake.yaml
	kubectl kustomize platform/k8s/bootstrap-paused/local > $(TMP)/bootstrap-local.yaml
	kubectl kustomize platform/k8s/bootstrap-paused/oracle > $(TMP)/bootstrap-oracle.yaml
	! grep -n '^[[:space:]]*automated:' $(TMP)/bootstrap-local.yaml $(TMP)/bootstrap-oracle.yaml
	grep -c '^kind:' $(TMP)/local.yaml $(TMP)/oracle.yaml
	@echo "kustomize: both environments render (apps + lake); paused bootstrap has no automated sync"

kubeconform: kustomize
	kubeconform -strict -summary -ignore-missing-schemas -ignore-filename-pattern 'superset/assets/' \
		-schema-location default \
		-schema-location 'https://raw.githubusercontent.com/datreeio/CRDs-catalog/main/{{.Group}}/{{.ResourceKind}}_{{.ResourceAPIVersion}}.json' \
		platform/k8s projects platform/argocd/apps platform/argocd/projects \
		envs/local/secret-store envs/oracle/secret-store envs/oracle/backup envs/oracle/ops envs/oracle/lakefs-gc \
		envs/local/ingress envs/oracle/ingress $(TMP)/local.yaml $(TMP)/oracle.yaml $(TMP)/local-lake.yaml $(TMP)/oracle-lake.yaml \
		$(TMP)/bootstrap-local.yaml $(TMP)/bootstrap-oracle.yaml

terraform:
	cd terraform/oracle && terraform fmt -check -recursive \
		&& terraform init -backend=false -input=false >/dev/null \
		&& terraform validate   # init without backend: no state, no plan, no cloud account (same as CI)

shellcheck:
	shellcheck -x -S error scripts/*.sh scripts/tests/*.sh envs/oracle/*.sh

secrets:
	gitleaks dir . --no-banner --redact   # working tree, including uncommitted changes
	gitleaks git . --no-banner --redact   # full history, like CI (fetch-depth: 0)

ci-extra:
	@for env in local oracle; do \
		p=$$(awk '/^  project:/ {print $$2}' envs/$$env/root-app.yaml); \
		grep -q "projects/$$p.yaml" scripts/install-argocd.sh || { echo "root ($$env) project missing"; exit 1; }; \
	done
	@gc=$$(grep -o '"default_retention_days":[0-9]*' scripts/lakefs-repo.sh | head -1 | cut -d: -f2); \
	dumps=$$(awk '/resource "oci_objectstorage_object_lifecycle_policy" "backups"/,/^}/' terraform/oracle/backups.tf | awk '/action *= *"DELETE"/{d=1} d && /time_amount/{print $$NF; exit}'); \
	echo "GC retention: $$gc days, dump lifecycle: $$dumps days"; \
	[ -n "$$gc" ] && [ -n "$$dumps" ] && [ "$$gc" -ge "$$dumps" ]
	./scripts/check-lake-name.sh
	@bad=$$(grep -rhE '^sqlalchemy_uri:' platform/k8s/superset/assets | grep -v 'XXXXXXXXXX' || true); \
	if [ -n "$$bad" ]; then echo "unmasked database password in superset assets"; exit 1; fi; \
	grep -rlE '^sqlalchemy_uri:' platform/k8s/superset/assets | sed 's/^/masked: /'
	trivy config --quiet --exit-code 1 --severity CRITICAL --skip-dirs .github,docs,scripts .
	@for d in envs/oracle/backup envs/oracle/ops; do \
		trivy config --quiet --exit-code 1 --severity HIGH,CRITICAL "$$d"; \
	done
	trivy config --quiet --exit-code 0 --severity HIGH --skip-dirs .github,docs,scripts . | grep -E '^│ .* [1-9][0-9]* +│$$' || true

test-scripts:
	./scripts/tests/bootstrap-empty-cluster-paused-test.sh
	./scripts/tests/postgres-init-test.sh
	./scripts/tests/restore-mode-test.sh
	./scripts/tests/restore-databases-test.sh
	./scripts/tests/restore-databases-pg-test.sh
	python3 scripts/tests/bootstrap-tty-test.py
	./scripts/tests/lakefs-rotate-test.sh
	python3 scripts/tests/lakefs-rotate-security-test.py
	python3 scripts/tests/lakefs-repo-test.py
	python3 scripts/tests/lakefs-repo-portforward-test.py
	./scripts/tests/promote-oracle-test.sh
	./scripts/tests/spool-retention-test.sh
	python3 scripts/tests/lake-prune-test.py

monitoring-isolation:
	uv run --with pyyaml==6.0.3 python scripts/tests/monitoring_isolation.py
