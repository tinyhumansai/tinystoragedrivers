use super::*;

#[test]
fn fault_plan_fails_the_nth_matching_call_once() {
    let plan = FaultPlan::new();
    plan.fail_nth(2, tinystoragedrivers_types::ErrorKind::Unavailable);
    assert!(plan.check("get").is_ok());
    let error = plan
        .check("put")
        .expect_err("second call is scheduled to fail");
    assert_eq!(
        error.kind(),
        tinystoragedrivers_types::ErrorKind::Unavailable
    );
    assert!(plan.check("get").is_ok());
}

#[test]
fn fault_plan_can_target_an_operation_and_reset() {
    let plan = FaultPlan::new();
    plan.fail_operation_nth("delete", 1, tinystoragedrivers_types::ErrorKind::NotFound);
    assert!(plan.check("get").is_ok());
    assert_eq!(
        plan.check("delete").expect_err("delete is targeted").kind(),
        tinystoragedrivers_types::ErrorKind::NotFound
    );
    plan.clear();
    assert!(plan.check("delete").is_ok());
}

#[test]
fn failing_shares_its_plan_across_clones() {
    let wrapper = Failing::new(std::sync::Arc::new("store"));
    let clone = wrapper.clone();
    wrapper
        .faults
        .fail_nth(1, tinystoragedrivers_types::ErrorKind::Backend);
    assert_eq!(
        clone.faults.check("read").expect_err("shared plan").kind(),
        tinystoragedrivers_types::ErrorKind::Backend
    );
}

#[test]
fn a_default_plan_is_inactive_until_a_wrapper_arms_the_shared_schedule() {
    let plan = FaultPlan::default();
    for _ in 0..3 {
        assert!(plan.check("get").is_ok());
    }
    let wrapper = Failing::with_plan(std::sync::Arc::new(()), plan.clone());
    plan.fail_nth(1, tinystoragedrivers_types::ErrorKind::Conflict);
    assert_eq!(
        wrapper
            .faults
            .check("get")
            .expect_err("caller armed the plan")
            .kind(),
        tinystoragedrivers_types::ErrorKind::Conflict
    );
}

#[tokio::test]
async fn failing_call_injects_before_delegating_and_then_passes_through() {
    let wrapper = Failing::new(std::sync::Arc::new(()));
    wrapper
        .faults
        .fail_operation_nth("write", 1, tinystoragedrivers_types::ErrorKind::Unavailable);
    let injected = wrapper.call("write", async { Ok(7) }).await.unwrap_err();
    assert_eq!(
        injected.kind(),
        tinystoragedrivers_types::ErrorKind::Unavailable
    );
    assert_eq!(wrapper.call("write", async { Ok(8) }).await.unwrap(), 8);
}

#[test]
fn test_clock_is_cloneable_and_manual() {
    let clock = TestClock::new(50);
    let clone = clock.clone();
    assert_eq!(clone.advance(20), 70);
    assert_eq!(clock.now_ms(), 70);
    clock.set(4);
    assert_eq!(clone.now_ms(), 4);
}

#[test]
fn test_clock_saturates_at_the_timestamp_limit() {
    let clock = TestClock::new(u64::MAX - 1);
    assert_eq!(clock.advance(5), u64::MAX);
    assert_eq!(clock.advance(1), u64::MAX);
}
