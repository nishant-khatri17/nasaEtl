-- hive/q1_daily_traffic.hql
set hive.exec.submit.local.task.via.child=true;
set hive.exec.submitviachild=true;
set mapreduce.framework.name=local;
SELECT 
    log_date, 
    status_code, 
    COUNT(1) AS request_count, 
    SUM(bytes_transferred) AS total_bytes
FROM nasa_logs_parsed
GROUP BY log_date, status_code;
