.PHONY: up down status demo-crm demo-dapr demo-scale demo-deploy demo-reliability demo-osi demo-all

up:
	./scripts/00_setup_cluster.sh

status:
	kubectl --context kind-crm-cloudnative -n crm get pods,svc,hpa,resourcequota
	@echo ""
	kubectl --context kind-crm-cloudnative -n monitoring get pods,svc

demo-crm:
	./scripts/01_demo_crm_operations.sh

demo-dapr:
	./scripts/02_demo_sync_vs_async.sh

demo-scale:
	./scripts/03_demo_start_stop_scaling.sh

demo-deploy:
	./scripts/04_demo_deployments.sh

demo-reliability:
	./scripts/05_demo_reliability_metrics.sh

demo-osi:
	./scripts/06_demo_osi_security_supervision.sh

demo-all: demo-crm demo-dapr demo-scale demo-deploy demo-reliability demo-osi

down:
	./scripts/99_teardown.sh
