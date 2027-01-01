
/// Review: a retry that begins below the retry window and reaches past the
/// mark. The mark covers every record that is too old to compare, so the first
/// record may be called delivered. The rest of the request is on the leader's
/// disk alone, and the one answer is for all of it.
#[test]
fn review2_a_retry_across_the_window_floor_is_not_called_persisted_past_the_mark() {
    const A_REQUEST: u64 = 4_096;
    let staged = staged_leader(one_request_groups(), SegmentConfig::default(), usize::MAX);
    let many = |first: u64, count: u64| {
        let mut frame = one_producers(first);
        if let Message::ProduceRequest(request) = &mut frame.message {
            request.records = (0..count)
                .map(|at| vtop_protocol::ProduceRecord {
                    value: (first + at).to_be_bytes().to_vec(),
                    ..request.records[0].clone()
                })
                .collect();
        }
        frame
    };
    expect_ok(staged.leader.handle(Role::Producer, many(0, A_REQUEST)));
    let requests = vtop_log::PRODUCER_SEQUENCE_WINDOW / A_REQUEST;
    for request in 1..=requests {
        staged.rounds.miss(request as usize);
        let answer = staged
            .leader
            .handle(Role::Producer, many(request * A_REQUEST, A_REQUEST));
        assert_eq!(error_code(&answer), ErrorCode::Overloaded);
    }
    assert_eq!(staged.cluster_committed.get(), A_REQUEST);
    // No quorum for the retry either.
    staged.rounds.miss(1 + requests as usize);
    staged.rounds.miss(2 + requests as usize);
    let retry = staged
        .leader
        .handle(Role::Producer, many(A_REQUEST - 1, 10));
    println!("the retry of {}..{} at mark {A_REQUEST}: {:?}", A_REQUEST - 1, A_REQUEST + 9, retry.message);
    assert_eq!(staged.cluster_committed.get(), A_REQUEST);
    assert_eq!(error_code(&retry), ErrorCode::Overloaded);
}
