# ingenieria-datos-avanzada
Repositorio del TP final del curso de Educacion IT

docker network create red_infra

docker compose -f docker-compose-almacenamiento.yml -f docker-compose-gobierno.yml -f docker-compose-procesamiento.yml up -d --build