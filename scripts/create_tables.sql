CREATE TABLE orders (
                        order_uid VARCHAR(255) PRIMARY KEY,
                        track_number VARCHAR(255),
                        entry VARCHAR(50),
                        locale VARCHAR(10),
                        internal_signature TEXT,
                        customer_id VARCHAR(255),
                        delivery_service VARCHAR(100),
                        shardkey VARCHAR(10),
                        sm_id INTEGER,
                        date_created TIMESTAMP,
                        oof_shard VARCHAR(10)
);

CREATE TABLE deliveries (
                            id SERIAL PRIMARY KEY,
                            order_uid VARCHAR(255) REFERENCES orders(order_uid) ON DELETE CASCADE,
                            name VARCHAR(255),
                            phone VARCHAR(50),
                            zip VARCHAR(20),
                            city VARCHAR(100),
                            address TEXT,
                            region VARCHAR(100),
                            email VARCHAR(255)
);

CREATE TABLE payments (
                          id SERIAL PRIMARY KEY,
                          order_uid VARCHAR(255) REFERENCES orders(order_uid) ON DELETE CASCADE,
                          transaction VARCHAR(255),
                          request_id VARCHAR(255),
                          currency VARCHAR(10),
                          provider VARCHAR(100),
                          amount INTEGER,
                          payment_dt BIGINT,
                          bank VARCHAR(100),
                          delivery_cost INTEGER,
                          goods_total INTEGER,
                          custom_fee INTEGER
);

CREATE TABLE items (
                       id SERIAL PRIMARY KEY,
                       order_uid VARCHAR(255) REFERENCES orders(order_uid) ON DELETE CASCADE,
                       chrt_id INTEGER,
                       track_number VARCHAR(255),
                       price INTEGER,
                       rid VARCHAR(255),
                       name VARCHAR(255),
                       sale INTEGER,
                       size VARCHAR(10),
                       total_price INTEGER,
                       nm_id INTEGER,
                       brand VARCHAR(255),
                       status INTEGER
);