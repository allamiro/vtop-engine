"""Lets the first epoch of a librdkafka producer begin at START_SEQ, and nothing else."""
import sys

path = sys.argv[1] + "/src/rdkafka_partition.c"
text = open(path).read()
old = """        rktp->rktp_eos.pid = pid;
        rd_kafka_toppar_reset_base_msgid(rktp, base_msgid);
"""
new = """        if (!rd_kafka_pid_valid(rktp->rktp_eos.pid)) {
                int32_t start = (int32_t)atol(getenv("START_SEQ"));
                rd_kafka_toppar_reset_base_msgid(rktp, base_msgid - (uint64_t)start);
                rktp->rktp_eos.next_ack_seq = start;
                rktp->rktp_eos.next_err_seq = start;
        } else {
                rd_kafka_toppar_reset_base_msgid(rktp, base_msgid);
        }
        rktp->rktp_eos.pid = pid;
"""
assert text.count(old) == 1
open(path, "w").write(text.replace(old, new))
