# Bài học Kafka

Mỗi giai đoạn của dự án có một bài học tiếng Việt, do `kafka-tutor` viết sau khi giai đoạn hoàn thành. Cấu trúc mỗi bài: Đã làm gì, Khái niệm Kafka, Vì sao làm như vậy, Tự kiểm chứng, Bài tập.

| Bài | Giai đoạn | Nội dung |
|---|---|---|
| [00 – Hạ tầng Kafka](00-ha-tang-kafka.md) | Phase 0 | Broker, KRaft, hai listener (host vs container), topic/partition/replication factor, vì sao tắt auto-create, tour Kafka UI |
| [01 – Hello Kafka](01-hello-kafka.md) | Phase 1 | Producer (key, partition, Acks=All, idempotence), consumer (group, offset, commit thủ công, rebalance), at-least-once, thứ tự trong partition, murmur2 vs CRC32, consumer sống sót khi thiếu topic |
| [02 – Happy path: saga choreography](02-happy-path-saga.md) | Phase 2 | Saga không nhạc trưởng, key từng event, consumer group theo service, vòng lặp `KafkaConsumerWorker` (commit sau DB, seek + backoff), state machine và event lệch thứ tự, `UPDATE` có điều kiện, dual-write (mồi cho outbox phase 3) |
| [03 – Outbox và idempotent consumer](03-outbox-idempotency.md) | Phase 3 | Dual-write và cách outbox đóng từng lỗ, relay (`SKIP LOCKED`, dừng batch khi lỗi, at-least-once), inbox `processed_messages` và exactly-once effect, vì sao idempotent producer không đủ, crash ở từng bước, các giới hạn (thứ tự id, dòng độc, đổi tên group), thí nghiệm tắt Kafka và replay |

Các bài sau sẽ được thêm vào bảng này khi từng giai đoạn kết thúc.
