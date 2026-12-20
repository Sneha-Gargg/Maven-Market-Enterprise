-- One-time DEV setup for the Kafka drain. The existing landing and checkpoint volumes keep their ACLs.
CREATE VOLUME IF NOT EXISTS maven_dev.landing.live_kafka
COMMENT 'Dedicated Kafka landing files and consumer checkpoints for the DEV live workflow';

GRANT READ VOLUME, WRITE VOLUME ON VOLUME maven_dev.landing.live_kafka
TO `e231da3c-411f-4e1a-81e7-21eb07daddf2`;
