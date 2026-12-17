// Every test class starts real Kafka + Postgres containers (some even pause them), so run one class at a time.
[assembly: CollectionBehavior(DisableTestParallelization = true)]
