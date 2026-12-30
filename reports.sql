USE ROLE SYSADMIN;
USE WAREHOUSE PAYMENTS_WH;
USE SCHEMA FINTECH.PAYMENTS;

-- How did each day go?
CREATE OR REPLACE VIEW DAILY_SUMMARY AS
SELECT payment_date,
       COUNT(*) AS payments,
       COUNT_IF(status = 'success') AS successful,
       ROUND(100 * COUNT_IF(status = 'failed') / COUNT(*), 1) AS failed_pct,
       SUM(IFF(status = 'success', amount_ngn, 0)) AS processed_ngn
FROM PAYMENTS
GROUP BY payment_date;

SELECT * FROM DAILY_SUMMARY ORDER BY payment_date;