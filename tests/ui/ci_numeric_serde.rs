#![expect(dead_code, reason = "the actual domain module includes unrelated CI types")]
#[path = "../../src/ci/model.rs"]
mod model;

fn main() {
    let pull: model::PullNumber = serde_json::from_str("1").unwrap();
    let run: model::RunId = serde_json::from_str("2").unwrap();
    let job: model::JobId = serde_json::from_str("3").unwrap();
    let task: model::TaskId = serde_json::from_str("4").unwrap();
    assert_eq!((pull.get(), run.get(), job.get(), task.get()), (1, 2, 3, 4));
}
