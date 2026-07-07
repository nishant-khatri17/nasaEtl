-- hive/q3_hourly_errors.hql
set hive.exec.submit.local.task.via.child=true;
set hive.exec.submitviachild=true;
set mapreduce.framework.name=local;
SELECT 
    log_date, 
    log_hour,
    SUM(CASE WHEN status_code BETWEEN 400 AND 599 THEN 1 ELSE 0 END) AS error_request_count,
    COUNT(1) AS total_request_count,
    CAST(SUM(CASE WHEN status_code BETWEEN 400 AND 599 THEN 1 ELSE 0 END) AS DOUBLE) / COUNT(1) AS error_rate,
    COUNT(DISTINCT CASE WHEN status_code BETWEEN 400 AND 599 THEN host ELSE NULL END) AS distinct_error_hosts
FROM nasa_logs_parsed
GROUP BY log_date, log_hour;
