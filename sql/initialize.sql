CREATE SCHEMA IF NOT EXISTS local_lake.iot WITH (location = 's3://warehouse/iot/');
USE local_lake.iot;

CREATE TABLE customers (customer_id VARCHAR,
                        customer_name VARCHAR,
                        energy_device_id VARCHAR,
                        water_device_id VARCHAR)
WITH (format = 'PARQUET', location = 's3://warehouse/iot/customers/');

INSERT INTO customers VALUES

('CUST-001', 'Customer # 1', 'DEV-001', 'DEV-001'),
('CUST-002', 'Customer # 2', 'DEV-002', 'DEV-002'),
('CUST-003', 'Customer # 3', 'DEV-003', 'DEV-003'),
('CUST-004', 'Customer # 4', 'DEV-004', 'DEV-004'),
('CUST-005', 'Customer # 5', 'DEV-005', 'DEV-005'),
('CUST-006', 'Customer # 6', 'DEV-006', 'DEV-006'),
('CUST-007', 'Customer # 7', 'DEV-007', 'DEV-007'),
('CUST-008', 'Customer # 8', 'DEV-008', 'DEV-008'),
('CUST-009', 'Customer # 9', 'DEV-009', 'DEV-009'),
('CUST-010', 'Customer # 10', 'DEV-010', 'DEV-010');

CREATE TABLE sensor_readings (device_id VARCHAR,
                              event_timestamp TIMESTAMP(3),
                              measurement DOUBLE,
                              quality VARCHAR) 
WITH (format = 'PARQUET', partitioning = ARRAY['day(event_timestamp)'], location = 's3://warehouse/iot/sensor_readings/');