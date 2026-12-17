# Bài học Kafka

Mỗi giai đoạn của dự án có một bài học tiếng Việt, do `kafka-tutor` viết sau khi giai đoạn hoàn thành. Cấu trúc mỗi bài: Đã làm gì, Khái niệm Kafka, Vì sao làm như vậy, Tự kiểm chứng, Bài tập.

| Bài | Giai đoạn | Nội dung |
|---|---|---|
| [00 – Hạ tầng Kafka](00-ha-tang-kafka.md) | Phase 0 | Broker, KRaft, hai listener (host vs container), topic/partition/replication factor, vì sao tắt auto-create, tour Kafka UI |
| [01 – Hello Kafka](01-hello-kafka.md) | Phase 1 | Producer (key, partition, Acks=All, idempotence), consumer (group, offset, commit thủ công, rebalance), at-least-once, thứ tự trong partition, murmur2 vs CRC32, consumer sống sót khi thiếu topic |

Các bài sau sẽ được thêm vào bảng này khi từng giai đoạn kết thúc.
