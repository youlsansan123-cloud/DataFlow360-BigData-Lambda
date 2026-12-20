-- ============================================================================
-- DataFlow 360 — Serving Layer Schema (PostgreSQL)
-- Tables alimentées par le job PySpark Batch (ventes_batch_analytics.py)
-- ============================================================================

CREATE TABLE IF NOT EXISTS kpi_produits (
    produit         TEXT PRIMARY KEY,
    nb_transactions BIGINT NOT NULL,
    quantite_totale BIGINT NOT NULL,
    ca_total        DOUBLE PRECISION NOT NULL,
    panier_moyen    DOUBLE PRECISION NOT NULL,
    prix_min        DOUBLE PRECISION NOT NULL,
    prix_max        DOUBLE PRECISION NOT NULL,
    derniere_vente  TIMESTAMP,
    calcule_le      TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS kpi_horaires (
    heure_bucket    TIMESTAMP NOT NULL,
    produit         TEXT NOT NULL,
    nb_transactions BIGINT NOT NULL,
    quantite_totale BIGINT NOT NULL,
    ca_total        DOUBLE PRECISION NOT NULL,
    calcule_le      TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (heure_bucket, produit)
);
