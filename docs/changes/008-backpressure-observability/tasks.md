---
spec: 008   # 메인 레포 docs/changes/008-backpressure-observability/spec.md
repo: infra
---

# 008 작업 목록 (infra)

| 작업 | 요구사항 | 통과해야 할 테스트 | 상태 |
| --- | --- | --- | --- |
| T1 | OBS-R1 | `tests/static/test_monitoring.py::test_obs_r1_collector_scrapes_every_15_seconds_and_reads_declared_targets`, `tests/cluster/test_monitoring.py::test_obs_r1_every_declared_target_is_up` | 선언 완료, 클러스터 검사 대기 |
| T2 | OBS-R2 | `test_obs_r2_every_streaming_job_exposes_its_metrics_to_the_collector`, 클러스터 `test_obs_r2_every_streaming_job_reports_throughput_backpressure_and_checkpoints` | 선언 완료, 클러스터 검사 대기 |
| T3 | OBS-R3 | `test_obs_r3_kafka_exporter_reports_the_streaming_groups_and_commerce_topics`, 클러스터 `test_obs_r3_consumer_lag_and_topic_inflow_are_reported` | 선언 완료, 클러스터 검사 대기 |
| T4 | OBS-R4 | `test_obs_r4_container_usage_and_restarts_are_collected`, 클러스터 `test_obs_r4_cpu_throttling_memory_and_restarts_are_reported_per_container` | 선언 완료, 클러스터 검사 대기 |
| T5 | OBS-R5 | `test_obs_r5_screen_is_reachable_from_the_host_over_tls_with_login_only`, 클러스터 `test_obs_r5_plain_http_and_missing_login_are_rejected` | 선언 완료, 클러스터 검사 대기 |
| T6 | OBS-R6 | `test_obs_r6_dashboards_come_from_git_and_cannot_be_saved_from_the_screen`, 클러스터 `test_obs_r6_two_dashboards_are_provisioned_and_cannot_be_saved` | 선언 완료, 클러스터 검사 대기 |
| T7 | OBS-R7 | `test_obs_r7_alert_rules_are_declared_with_their_thresholds`, 클러스터 `test_obs_r7_alert_rules_are_loaded_and_quiet_while_jobs_run`, `test_obs_r7_alert_fires_when_a_job_stays_down` | 선언 완료, 클러스터 검사 대기 |
| T8 | OBS-R8 | `test_obs_r8_metrics_are_kept_for_two_days_on_a_persistent_volume`, 클러스터 `test_obs_r8_metrics_survive_a_collector_restart` | 선언 완료, 클러스터 검사 대기 |
| T9 | INFRA-R8 | `tests/static/test_declarations.py::test_infra_r8_memory_limits_fit_the_local_budget`, `test_infra_r8_cpu_limits_fit_the_local_budget` | 완료 |
| T10 | INFRA-R28 | 재현 절차를 만든 뒤 정한다 | 대기 |

## 마무리

- [ ] 이 레포의 작업이 모두 끝났다
- [ ] 이 파일에 섞여 든 메모를 제자리로 옮겼다
- [ ] 이 변경 폴더를 삭제했다(마지막 PR에 포함)
