O=a_candidate_whose_disk_hangs_as_it_opens_the_range_to_lead_goes_on_and_stops
B=a_candidate_whose_disk_hangs_as_it_builds_the_leader_goes_on_and_stops
M=a_demoted_leader_whose_disk_hangs_goes_on_and_stops
judge 1:lead vtop-node $O "never: two more renewals|did nothing until the read returned"
judge 1:build vtop-node $B "never: two more renewals|did nothing until the read returned"
judge 1:follow vtop-node $M "the port answers|did nothing until the read returned|role transition"
judge 1:race vtop-node $B "the node ends"
judge 1:race vtop-node $M "the node ends"
judge 3:zero vtop-node only_work_that_still_gets_time_goes_on_after_a_stop "left: \(None, Some\(\(\)\)\)"
judge 1:race vtop-node work_that_hangs_does_not_keep_a_candidate_that_has_to_stop "it waits for the work"
judge 1:agentview vtop-node an_agent_that_waits_for_its_own_replica_leaves_the_threads_to_other_work "the view of the agent held the only worker thread"
L=a_leader_whose_lease_agent_ended_hands_the_range_back_and_stops
C=a_leading_candidate_whose_lease_agent_ended_hands_the_range_back_and_stops
F=a_following_candidate_whose_lease_agent_ended_stops
W=a_follower_whose_lease_watcher_ended_stops
judge 2:candidate vtop-node $C "the node ends"
judge 2:candidate vtop-node $F "the node ends"
judge 2:leader vtop-node $L "the node ends"
judge 2:follower vtop-node $W "the node ends"
judge 2:standin vtop-node $L "left: Some"
judge 2:standin vtop-node $C "left: Some"
judge 2:sweep vtop-kafka a_sweep_that_panics_does_not_end_the_next_ones "nobody sweeps any more"
