-- A clean idle poll leaves the last approved dataset untouched and succeeds.
SELECT CASE WHEN :action = 'NO_CHANGE' THEN 'No new Kafka records. Dashboard snapshot retained.'
       ELSE raise_error(concat('Live Kafka publication stopped. Gate reason: ', :reason)) END AS result;
