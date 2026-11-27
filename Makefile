.PHONY: up down reset logs ps stats buckets

## Levanta todos los servicios en segundo plano
up:
	docker compose up -d

## Detiene los servicios sin borrar datos
down:
	docker compose down

## Detiene todo y BORRA los volúmenes (Kafka, Postgres, SeaweedFS): empiezas de cero
reset:
	docker compose down -v

## Sigue los logs de todos los servicios (Ctrl+C para salir)
logs:
	docker compose logs -f --tail=100

## Estado de cada servicio
ps:
	docker compose ps

## Memoria y CPU que usa cada contenedor
stats:
	docker stats --no-stream

## Lista los buckets del S3 local
buckets:
	docker compose exec seaweedfs sh -c 'echo "s3.bucket.list" | weed shell -master=localhost:9333'
