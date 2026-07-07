-- hive/q2_top_resources.hql
set hive.exec.submit.local.task.via.child=true;
set hive.exec.submitviachild=true;
set mapreduce.framework.name=local;

SELECT 
    resource_path, 
    COUNT(1) AS request_count, 
    SUM(bytes_transferred) AS total_bytes, 
    COUNT(DISTINCT host) AS distinct_host_count
FROM nasa_logs_parsed
GROUP BY resource_path
ORDER BY request_count DESC
LIMIT 20;
