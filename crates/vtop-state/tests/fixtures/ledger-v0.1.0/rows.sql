-- A committed batch of each source as v0.1.0 wrote it: the columns and the
-- fields of a position that later releases added are not there.
INSERT INTO batches
    (batch_id, tenant, source_type, source_name, format, state,
     progress_start_json, progress_end_json, record_count, created_at, updated_at)
VALUES
    ('v010-kafka', 'default', 'kafka', 'app_events', 'cef', 'batching',
     '{"source_type":"kafka","topic":"app_events","partition":0,"start_offset":0,"end_offset":0,"consumer_group":"vtop-engine"}',
     '{"source_type":"kafka","topic":"app_events","partition":0,"start_offset":0,"end_offset":9,"consumer_group":"vtop-engine"}',
     10, '2026-07-01T10:00:00.000000+00:00', '2026-07-01T10:00:01.000000+00:00'),
    ('v010-file', 'default', 'file', '/var/log/app.log', 'raw', 'batching',
     '{"source_type":"file","path":"/var/log/app.log","inode":7,"start_byte":0,"end_byte":0,"file_size":120,"mtime":"2026-07-01T09:59:59+00:00"}',
     '{"source_type":"file","path":"/var/log/app.log","inode":7,"start_byte":0,"end_byte":120,"file_size":120,"mtime":"2026-07-01T09:59:59+00:00"}',
     10, '2026-07-01T10:00:00.000000+00:00', '2026-07-01T10:00:01.000000+00:00'),
    ('v010-spool', 'default', 'syslog_spool', '/var/spool/syslog.log', 'syslog', 'batching',
     '{"source_type":"syslog_spool","spool_id":"/var/spool/syslog.log","path":"/var/spool/syslog.log","inode":null,"start_byte":0,"end_byte":0,"received_time_start":null,"received_time_end":null}',
     '{"source_type":"syslog_spool","spool_id":"/var/spool/syslog.log","path":"/var/spool/syslog.log","inode":null,"start_byte":0,"end_byte":80,"received_time_start":null,"received_time_end":null}',
     10, '2026-07-01T10:00:00.000000+00:00', '2026-07-01T10:00:01.000000+00:00');
UPDATE batches SET state = 'verified';
UPDATE batches SET state = 'source_committed';
