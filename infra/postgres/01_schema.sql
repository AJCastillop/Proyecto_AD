CREATE TABLE IF NOT EXISTS branches (
    branch_id   INTEGER PRIMARY KEY,
    name        VARCHAR(100) NOT NULL,
    country     VARCHAR(100) NOT NULL
);

CREATE TABLE IF NOT EXISTS owners (
    owner_id    INTEGER PRIMARY KEY,
    full_name   VARCHAR(100) NOT NULL,
    email       VARCHAR(100) UNIQUE NOT NULL
);

CREATE TABLE IF NOT EXISTS vehicles (
    vin         VARCHAR(17) PRIMARY KEY,
    model       VARCHAR(50) NOT NULL,
    year        INTEGER NOT NULL,
    owner_id    INTEGER NOT NULL REFERENCES owners(owner_id),
    branch_id   INTEGER NOT NULL REFERENCES branches(branch_id)
);

CREATE TABLE IF NOT EXISTS users (
    user_id     INTEGER PRIMARY KEY,
    username    VARCHAR(50) UNIQUE NOT NULL,
    password    VARCHAR(100) NOT NULL,
    role        VARCHAR(20) NOT NULL CHECK (role IN ('admin', 'owner', 'branch')),
    owner_id    INTEGER REFERENCES owners(owner_id),
    branch_id   INTEGER REFERENCES branches(branch_id)
);

INSERT INTO branches (branch_id, name, country) VALUES
    (1, 'Guatemala City', 'Guatemala'),
    (2, 'Mexico City', 'Mexico'),
    (3, 'San Jose', 'Costa Rica')
ON CONFLICT (branch_id) DO NOTHING;

INSERT INTO owners (owner_id, full_name, email) VALUES
    (1, 'Ana Lopez', 'ana@acme-ev.demo'),
    (2, 'Luis Perez', 'luis@acme-ev.demo'),
    (3, 'Maria Garcia', 'maria@acme-ev.demo'),
    (4, 'Carlos Demo', 'carlos.demo@acme-ev.demo')
ON CONFLICT (owner_id) DO NOTHING;

INSERT INTO vehicles (vin, model, year, owner_id, branch_id) VALUES
    ('VIN00001', 'ACME City', 2025, 1, 1),
    ('VIN00002', 'ACME City', 2025, 1, 1),
    ('VIN00003', 'ACME City', 2026, 1, 1),
    ('VIN00004', 'ACME City', 2026, 2, 1),
    ('VIN00005', 'ACME Range', 2025, 2, 2),
    ('VIN00006', 'ACME Range', 2025, 2, 2),
    ('VIN00007', 'ACME Range', 2026, 2, 2),
    ('VIN00008', 'ACME Urban', 2025, 3, 3),
    ('VIN00009', 'ACME Urban', 2026, 3, 3),
    ('VIN00010', 'ACME Urban', 2026, 3, 3),
    ('EV-ACME-10243', 'ACME Fleet', 2026, 1, 1)
ON CONFLICT (vin) DO NOTHING;

INSERT INTO users (user_id, username, password, role, owner_id, branch_id) VALUES
    (1, 'admin', 'admin123', 'admin', NULL, NULL),
    (2, 'owner_ana', 'owner123', 'owner', 1, NULL),
    (3, 'owner_luis', 'owner123', 'owner', 2, NULL),
    (4, 'owner_maria', 'owner123', 'owner', 3, NULL),
    (8, 'owner_demo_ev', 'demo123', 'owner', 4, NULL),
    (5, 'branch_gt', 'branch123', 'branch', NULL, 1),
    (6, 'branch_mx', 'branch123', 'branch', NULL, 2),
    (7, 'branch_cr', 'branch123', 'branch', NULL, 3)
ON CONFLICT (user_id) DO NOTHING;

UPDATE vehicles
SET owner_id = 4
WHERE vin = 'EV-ACME-10243';
