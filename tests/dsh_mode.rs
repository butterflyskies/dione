use std::process::Command;

#[test]
fn dsh_mode_refuses_the_default_full_authority_profile() {
    let output = Command::new(env!("CARGO_BIN_EXE_dione"))
        .args(["--mode", "dsh"])
        .output()
        .expect("run dione binary");
    assert!(!output.status.success());
    let stderr = String::from_utf8(output.stderr).expect("stderr is utf-8");
    assert!(
        stderr.contains("--mode dsh requires --mcp-authority-profile dsh-plugin"),
        "unexpected stderr: {stderr}"
    );
}
