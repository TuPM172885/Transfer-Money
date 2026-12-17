.PHONY: up down reset topics logs

up:
	docker compose up -d --wait
	./scripts/create-topics.sh

down:
	docker compose down

reset:
	docker compose down -v

topics:
	docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe

logs:
	docker compose logs -f --tail=100
