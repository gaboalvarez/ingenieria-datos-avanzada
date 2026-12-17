
-- =========================================================
-- 1. CREACION DE SCHEMAS
-- =========================================================

CREATE SCHEMA IF NOT EXISTS etl;
CREATE SCHEMA IF NOT EXISTS master;


-- =========================================================
-- 2. TABLA DE CONTROL DE EJECUCIONES
-- =========================================================

CREATE TABLE IF NOT EXISTS etl.ejecuciones (
    ingestion_id        VARCHAR(50) PRIMARY KEY,
    proceso             VARCHAR(100) NOT NULL,
    origen              VARCHAR(100) NOT NULL,
    estado              VARCHAR(30) NOT NULL,
    cantidad_registros  INTEGER DEFAULT 0,
    fecha_inicio        TIMESTAMPTZ,
    fecha_fin            TIMESTAMPTZ,
    fecha_carga          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    observaciones       TEXT
);


-- =========================================================
-- 3. TABLA MASTER DE RANDOM USERS
-- =========================================================

CREATE TABLE IF NOT EXISTS master.random_users (
    ingestion_id        VARCHAR(50) NOT NULL,

    gender              VARCHAR(20),
    first_name          VARCHAR(100),
    last_name           VARCHAR(100),
    full_name           VARCHAR(200),

    email               VARCHAR(255),

    country             VARCHAR(100),
    city                VARCHAR(100),
    postcode            VARCHAR(30),

    dob_date            DATE,
    dob_age             SMALLINT,

    phone               VARCHAR(50),
    nationality         VARCHAR(10),
    picture             TEXT,

    source_system       VARCHAR(100),

    ingestion_timestamp TIMESTAMPTZ,
    ingestion_date      DATE,

    fecha_carga         TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT pk_random_users
        PRIMARY KEY (ingestion_id),

    CONSTRAINT fk_random_users_ejecuciones
        FOREIGN KEY (ingestion_id)
        REFERENCES etl.ejecuciones (ingestion_id)
);


-- =========================================================
-- 4. INDICES
-- =========================================================

CREATE INDEX IF NOT EXISTS idx_random_users_email
    ON master.random_users (email);

CREATE INDEX IF NOT EXISTS idx_random_users_country
    ON master.random_users (country);

CREATE INDEX IF NOT EXISTS idx_random_users_ingestion_id
    ON master.random_users (ingestion_id);

CREATE INDEX IF NOT EXISTS idx_ejecuciones_fecha_carga
    ON etl.ejecuciones (fecha_carga);
