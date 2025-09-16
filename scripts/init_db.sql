CREATE DATABASE order_service;
CREATE USER order_user WITH PASSWORD 'secure_password_123';
GRANT ALL PRIVILEGES ON DATABASE order_service TO order_user;