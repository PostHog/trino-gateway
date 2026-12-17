-- Keep the affinity tenant with the original submission for locality metrics.
ALTER TABLE transaction_admission ADD COLUMN affinity_tenant VARCHAR(256);
