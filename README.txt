
Запустите инфраструктуру:
docker-compose up -d

Инициализируйте БД:
psql -h localhost -U order_user -d order_service -f create_tables.sql
psql -h localhost -U order_user -d order_service -f insert_test_data.sql
//pass:secure_password_123//
Собираем:
go build -o order-service.exe ./cmd/server

Запускаем:
./order-service

Запускаем продюсер кафка
go run producer.go