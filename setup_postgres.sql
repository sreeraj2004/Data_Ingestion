-- PostgreSQL test database setup
CREATE DATABASE analytics;
\c analytics;

CREATE TABLE IF NOT EXISTS employees (
    employee_id SERIAL PRIMARY KEY,
    name VARCHAR(255),
    department VARCHAR(100),
    salary DECIMAL(10,2),
    hire_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS departments (
    dept_id SERIAL PRIMARY KEY,
    name VARCHAR(255),
    budget DECIMAL(12,2),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    modified_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Insert sample data
INSERT INTO departments (name, budget) VALUES 
('Engineering', 500000.00),
('Marketing', 200000.00);

INSERT INTO employees (name, department, salary) VALUES 
('Alice Johnson', 'Engineering', 75000.00),
('Bob Wilson', 'Marketing', 55000.00);