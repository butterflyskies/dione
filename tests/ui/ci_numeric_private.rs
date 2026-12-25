#[path = "../../src/ci/model.rs"]
mod model;

fn main() {
    let value = std::num::NonZeroU64::new(1).unwrap();
    let _ = model::PullNumber(value);
    let _ = model::RunId(value);
    let _ = model::JobId(value);
    let _ = model::TaskId(value);
}
