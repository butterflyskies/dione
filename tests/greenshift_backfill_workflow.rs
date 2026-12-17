//! Runs the checked-in "Restore, backfill and publish" step of
//! `.forgejo/workflows/greenshift-backfill.yml` against a stub `greenshift`,
//! so a change to its retry loop or its published-commit-id check is tested
//! here rather than only on the next push to main.
#[cfg(unix)]
mod unix {
    use std::{fs, os::unix::fs::PermissionsExt, path::Path, process::Command};

    const WORKFLOW: &str = include_str!("../.forgejo/workflows/greenshift-backfill.yml");
    const STEP: &str = "Restore, backfill and publish";
    // Invented forge and repository: the stub never contacts either.
    const SERVER_URL: &str = "https://forge.example.invalid";
    const REPOSITORY: &str = "fixture-org/fixture-repo";
    const OID_40: &str = "0123456789abcdef0123456789abcdef01234567";
    const OID_64: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

    // Each call is logged as one line of arguments. `history publish` reads its
    // attempt's behaviour from STUB_PUBLISH (one space-separated word per
    // attempt): `silent` prints nothing and exits 0, `fail` exits 1, anything
    // else is printed as the commit id and exits 0.
    const STUB: &str = r#"#!/bin/sh
printf '%s\n' "$*" >> "$STUB_LOG"
case "$1 $2" in
  "history restore") exit 0 ;;
  "backfill --ci") exit "${STUB_BACKFILL_RC:-0}" ;;
  "history publish")
    attempt=$(grep -c '^history publish' "$STUB_LOG")
    set -- $STUB_PUBLISH
    shift $((attempt - 1))
    case "$1" in
      silent) exit 0 ;;
      fail) exit 1 ;;
      *) printf '%s\n' "$1"; exit 0 ;;
    esac ;;
esac
echo "stub greenshift: unexpected call: $*" >&2
exit 99
"#;

    fn step_script() -> String {
        let workflow: serde_yaml_ng::Value =
            serde_yaml_ng::from_str(WORKFLOW).expect("workflow must be valid YAML");
        let steps = workflow["jobs"]["backfill"]["steps"]
            .as_sequence()
            .expect("backfill job must have steps");
        let run = steps
            .iter()
            .find(|step| step["name"].as_str() == Some(STEP))
            .and_then(|step| step["run"].as_str())
            .unwrap_or_else(|| panic!("step {STEP:?} must have a run block"));
        let script = run
            .replace("${{ github.server_url }}", SERVER_URL)
            .replace("${{ github.repository }}", REPOSITORY);
        assert!(
            !script.contains("${{"),
            "every expression in the step must be substituted:\n{script}"
        );
        script
    }

    struct Outcome {
        code: Option<i32>,
        calls: Vec<String>,
        stdout: String,
    }

    impl Outcome {
        fn count(&self, prefix: &str) -> usize {
            self.calls
                .iter()
                .filter(|call| call.starts_with(prefix))
                .count()
        }
    }

    fn run_step(publish: &str, backfill_rc: i32) -> Outcome {
        let temp = tempfile::tempdir().expect("runner temp must be created");
        let stub = temp.path().join("greenshift");
        fs::write(&stub, STUB).expect("stub must be written");
        fs::set_permissions(&stub, fs::Permissions::from_mode(0o755))
            .expect("stub must be executable");
        let script = temp.path().join("step.sh");
        fs::write(&script, step_script()).expect("step script must be written");
        let log = temp.path().join("calls.log");
        fs::write(&log, "").expect("call log must be created");
        // The shell Forgejo Actions uses for `shell: bash`.
        let output = Command::new("bash")
            .args(["--noprofile", "--norc", "-eo", "pipefail"])
            .arg(&script)
            .env("RUNNER_TEMP", temp.path())
            .env("HISTORY_REMOTE", format!("{SERVER_URL}/{REPOSITORY}.git"))
            .env("DEFAULT_BRANCH", "main")
            .env("STUB_LOG", &log)
            .env("STUB_PUBLISH", publish)
            .env("STUB_BACKFILL_RC", backfill_rc.to_string())
            .output()
            .expect("bash must execute");
        let calls = read_lines(&log);
        assert!(
            calls.iter().all(|call| !call.is_empty()),
            "stub must log every call: {calls:?}"
        );
        Outcome {
            code: output.status.code(),
            calls,
            stdout: String::from_utf8_lossy(&output.stdout).into_owned(),
        }
    }

    fn read_lines(path: &Path) -> Vec<String> {
        fs::read_to_string(path)
            .expect("call log must be readable")
            .lines()
            .map(str::to_owned)
            .collect()
    }

    #[test]
    fn publish_that_prints_no_commit_id_is_retried_three_times_then_fails() {
        let outcome = run_step("silent silent silent", 0);
        assert_eq!(outcome.code, Some(1), "{}", outcome.stdout);
        assert_eq!(outcome.count("history publish"), 3, "{:?}", outcome.calls);
        assert_eq!(outcome.count("history restore"), 3, "{:?}", outcome.calls);
        assert!(
            outcome
                .stdout
                .contains("::error::history publish failed on all three attempts"),
            "{}",
            outcome.stdout
        );
    }

    #[test]
    fn publish_that_prints_a_commit_id_on_the_second_attempt_succeeds() {
        let outcome = run_step(&format!("silent {OID_40}"), 0);
        assert_eq!(outcome.code, Some(0), "{}", outcome.stdout);
        assert_eq!(outcome.count("history publish"), 2, "{:?}", outcome.calls);
        assert!(
            outcome
                .stdout
                .contains("::warning::history was not published on attempt 1"),
            "{}",
            outcome.stdout
        );
    }

    #[test]
    fn partial_backfill_is_published_and_then_fails_with_its_exit_code() {
        let outcome = run_step(OID_64, 3);
        assert_eq!(outcome.code, Some(3), "{}", outcome.stdout);
        assert_eq!(outcome.count("history publish"), 1, "{:?}", outcome.calls);
        assert!(
            outcome.calls.contains(&format!(
                "backfill --ci forgejo --api-url {SERVER_URL}/api/v1 --repo {REPOSITORY} --db {}",
                outcome.calls[0]
                    .rsplit_once(' ')
                    .map(|(_, db)| db)
                    .unwrap_or_default()
            )),
            "{:?}",
            outcome.calls
        );
    }

    #[test]
    fn publish_that_exits_nonzero_three_times_fails() {
        let outcome = run_step("fail fail fail", 0);
        assert_eq!(outcome.code, Some(1), "{}", outcome.stdout);
        assert_eq!(outcome.count("history publish"), 3, "{:?}", outcome.calls);
    }
}
