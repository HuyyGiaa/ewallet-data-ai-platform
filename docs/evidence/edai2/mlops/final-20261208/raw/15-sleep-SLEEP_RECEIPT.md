# Option C sleep receipt (2026-12-08)

- Awake: resize 0→5 started 08:51:08Z; sleep 09:56:16→10:00:32Z (≈ 69 min awake, ≈ $1.3 at the P5-observed ≈ $1.1/h).
- Before sleep: runner pod + ConfigMap ml-ab-traffic-code deleted (runner-down.log); 4 port-forwards stopped (forwards-stopped.txt).
- Final readback (final-status.json, final-runtime-readback.txt): PROMOTED; router == P5 production-config (fraud-production, hgb-champion 100 v5 / rf-standby 0 v4);
  aliases production=5 candidate=1 challenger=3; fraud-api rev 16 dbaf8b70; hgb/rf Ready, 0 restarts; Flink []; Redis DB0 182071.
- plan-sleep: SAFE_TO_SLEEP (no PDB blockers, no active work, no identity problems) → plain sleep (no guarded/KEDA flags).
- After: status pool_vms []; cost-status nodes 0 ($0.1143/h + cluster fee); gcloud compute instances list empty.
- Nothing deleted besides the campaign's temporary runner resources. Pre-existing real-load-* ConfigMaps (30 d) left untouched.
