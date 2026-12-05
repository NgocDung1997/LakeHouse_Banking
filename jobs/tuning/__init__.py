"""Tuning lab: fake big data + before / after benchmarks of the performance cases TC-1 … TC-6 (docs/known_issues.md
Part B, TU-003 … TU-008). Everything here writes ONLY to the perf area (Postgres schema `perf`, Iceberg namespaces
bronze.perf / silver.perf / gold.perf, SFTP folder /home/dungnn/perf); the real tables are never touched."""
