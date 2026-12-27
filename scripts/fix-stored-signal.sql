-- One-off cleanup for a Postgres database that was loaded before the signal fix.
-- New ingest and a new ETL load already store these values corrected; this brings
-- the rows that are already there to the same values.
--
--   observations.rssi   a companion's wrapped RSSI byte (1 to 127) is dBm - 256;
--                       0 is no reading
--   observations.snr    the 0 reported beside an RSSI of 0 is no reading
--   observer noise floor  0 is the firmware's value before its first calibration
--
-- Run once, with psql, in a maintenance window: the observations update scans the
-- whole table. The SNR is cleared in the same statement that reads the RSSI, so
-- the order inside it does not matter.

BEGIN;

UPDATE observations
SET snr  = CASE WHEN rssi = 0 AND snr = 0 THEN NULL ELSE snr END,
    rssi = CASE WHEN rssi = 0 THEN NULL
                WHEN rssi > 0 AND rssi <= 127 THEN rssi - 256
                ELSE rssi END
WHERE rssi = 0 OR (rssi > 0 AND rssi <= 127);

UPDATE observers
SET noise_floor = NULL
WHERE noise_floor = 0;

UPDATE observer_metrics
SET noise_floor = NULL
WHERE noise_floor = 0;

COMMIT;